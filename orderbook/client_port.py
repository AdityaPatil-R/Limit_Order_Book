"""Client-facing port that sequences messages onto the bus."""

import queue
import threading
import time
from dataclasses import replace
from typing import Any, Dict, Optional

from .bus import MulticastBus
from .messages import (
    Cancel,
    CancelAck,
    CancelReject,
    CancelReplace,
    Execution,
    NewOrder,
    OrderAck,
    OrderReject,
    is_engine_originated,
)
from .prices import PriceInput, normalize_price
from .types import Side


class TokenReused(Exception):
    """Raised when a client_order_id is reused on the same port."""


class ClientPort:
    """Port process for one topic on the exchange bus."""

    def __init__(self, port_id: str, bus: MulticastBus) -> None:
        self.port_id = port_id
        self._bus = bus
        self._sink = bus.subscribe()

        self._next_proposed_seq = 1
        self._seq_lock = threading.Lock()

        self._used_tokens: set = set()

        self._locates: Dict[str, int] = {}
        self._locate_to_client: Dict[int, str] = {}
        self._state_lock = threading.Lock()

        self._send_lock = threading.Lock()

        self._inflight_seq: Optional[int] = None
        self._inflight_msg: Optional[Any] = None
        self._inflight_done = threading.Event()
        self._inflight_done.set()

        self._firm_inboxes: Dict[str, "queue.Queue[Any]"] = {}
        self._inbox_lock = threading.Lock()

        self._cond = threading.Condition()
        self._acked: Dict[str, int] = {}
        self._rejected: Dict[str, str] = {}

        self._running = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if self._thread is not None:
            return

        self._running.set()
        self._thread = threading.Thread(
            target=self._read_loop,
            name=f"ClientPort[{self.port_id}]",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        if self._thread is None:
            return

        self._running.clear()
        self._sink.put(None)
        self._thread.join(timeout=2.0)
        self._thread = None

    def register_firm(self, firm_id: str) -> "queue.Queue[Any]":
        with self._inbox_lock:
            inbox = self._firm_inboxes.get(firm_id)
            if inbox is None:
                inbox = queue.Queue()
                self._firm_inboxes[firm_id] = inbox
            return inbox

    def send_new(
        self,
        firm_id: str,
        client_order_id: str,
        symbol: str,
        side: Side,
        price: PriceInput,
        quantity: int,
        expires_at_ns: Optional[int] = None,
        timeout: float = 5.0,
    ) -> int:
        with self._send_lock:
            self._claim_token(client_order_id)
            self._wait_inflight(timeout)
            proposed_seq = self._reserve_seq()
            msg = NewOrder(
                publisher_id=self.port_id,
                topic=self.port_id,
                topic_sequence=proposed_seq,
                timestamp_ns=time.time_ns(),
                client_order_id=client_order_id,
                firm_id=firm_id,
                symbol=symbol,
                side=side,
                price=normalize_price(price),
                quantity=quantity,
                expires_at_ns=expires_at_ns,
            )
            with self._state_lock:
                self._locates[client_order_id] = -1

            self._mark_inflight(proposed_seq, msg)
            self._bus.publish(msg)
            return proposed_seq

    def send_cancel(
        self,
        firm_id: str,
        client_order_id: str,
        order_locate: int,
        timeout: float = 5.0,
    ) -> int:
        with self._send_lock:
            self._claim_token(client_order_id)
            self._wait_inflight(timeout)
            proposed_seq = self._reserve_seq()
            msg = Cancel(
                publisher_id=self.port_id,
                topic=self.port_id,
                topic_sequence=proposed_seq,
                timestamp_ns=time.time_ns(),
                client_order_id=client_order_id,
                firm_id=firm_id,
                order_locate=order_locate,
            )
            self._mark_inflight(proposed_seq, msg)
            self._bus.publish(msg)
            return proposed_seq

    def send_cancel_replace(
        self,
        firm_id: str,
        client_order_id: str,
        cancel_locate: int,
        symbol: str,
        side: Side,
        price: PriceInput,
        quantity: int,
        timeout: float = 5.0,
    ) -> int:
        with self._send_lock:
            self._claim_token(client_order_id)
            self._wait_inflight(timeout)
            proposed_seq = self._reserve_seq()
            msg = CancelReplace(
                publisher_id=self.port_id,
                topic=self.port_id,
                topic_sequence=proposed_seq,
                timestamp_ns=time.time_ns(),
                client_order_id=client_order_id,
                firm_id=firm_id,
                cancel_locate=cancel_locate,
                symbol=symbol,
                side=side,
                price=normalize_price(price),
                quantity=quantity,
            )
            with self._state_lock:
                self._locates[client_order_id] = -1
            self._mark_inflight(proposed_seq, msg)
            self._bus.publish(msg)
            return proposed_seq

    # ------------------------------------------------------ blocking helpers

    def await_ack(self, client_order_id: str, timeout: float = 2.0) -> int:
        """Block until the given client_order_id is acked or rejected.

        Returns the assigned order_locate on success, raises on reject.
        """
        deadline = time.monotonic() + timeout
        with self._cond:
            while True:
                if client_order_id in self._acked:
                    return self._acked[client_order_id]
                if client_order_id in self._rejected:
                    raise RuntimeError(
                        f"{client_order_id} rejected: {self._rejected[client_order_id]}"
                    )
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(f"no ack for {client_order_id} in {timeout}s")
                self._cond.wait(timeout=remaining)

    # ---------------------------------------------------------- multicast in

    def _read_loop(self) -> None:
        while self._running.is_set():
            msg = self._sink.get()
            try:
                if msg is None:
                    return
                if getattr(msg, "topic", None) != self.port_id:
                    continue
                if not is_engine_originated(msg):
                    continue
                self._handle(msg)
            finally:
                self._sink.task_done()

    def _handle(self, msg: Any) -> None:
        self._observe_topic_sequence(getattr(msg, "topic_sequence", 0))

        if isinstance(msg, OrderAck):
            with self._state_lock:
                self._locates[msg.client_order_id] = msg.order_locate
                self._locate_to_client[msg.order_locate] = msg.client_order_id
            with self._cond:
                self._acked[msg.client_order_id] = msg.order_locate
                self._cond.notify_all()
            self._fanout_to_firm(msg.firm_id, msg)
        elif isinstance(msg, CancelAck):
            with self._state_lock:
                cid = self._locate_to_client.pop(msg.order_locate, None)
                if cid is not None:
                    self._locates.pop(cid, None)
            self._fanout_to_firm(msg.firm_id, msg)
        elif isinstance(msg, CancelReject):
            with self._cond:
                self._rejected[msg.client_order_id] = msg.reason
                self._cond.notify_all()
            self._fanout_to_firm(msg.firm_id, msg)
        elif isinstance(msg, OrderReject):
            with self._cond:
                self._rejected[msg.client_order_id] = msg.reason
                self._cond.notify_all()
            self._fanout_to_firm(msg.firm_id, msg)
        elif isinstance(msg, Execution):
            self._fanout_to_firm(msg.firm_id, msg)

        # An execution can consume the sequence number we were about to use.
        # In that case, re-send the in-flight request at the next sequence.
        self._resolve_or_retry(msg)

    # ----------------------------------------------------- one-in-flight ops

    def _reserve_seq(self) -> int:
        with self._seq_lock:
            s = self._next_proposed_seq
            self._next_proposed_seq += 1
            return s

    def _observe_topic_sequence(self, seq: int) -> None:
        with self._seq_lock:
            if seq >= self._next_proposed_seq:
                self._next_proposed_seq = seq + 1

    def _mark_inflight(self, seq: int, msg: Any) -> None:
        self._inflight_seq = seq
        self._inflight_msg = msg
        self._inflight_done.clear()

    def _clear_inflight(self, seq: int) -> None:
        # Only the response to the current in-flight message opens the gate.
        if self._inflight_seq == seq:
            self._inflight_seq = None
            self._inflight_msg = None
            self._inflight_done.set()

    def _resolve_or_retry(self, msg: Any) -> None:
        seq = getattr(msg, "topic_sequence", -1)
        inflight_seq = self._inflight_seq
        if inflight_seq is None or seq < inflight_seq:
            return
        if self._is_direct_response_to_inflight(msg):
            self._clear_inflight(inflight_seq)
            return
        if seq >= inflight_seq:
            self._retry_inflight()

    def _is_direct_response_to_inflight(self, msg: Any) -> bool:
        inflight = self._inflight_msg
        if inflight is None:
            return False
        if not isinstance(msg, (OrderAck, OrderReject, CancelAck, CancelReject)):
            return False
        return getattr(msg, "client_order_id", None) == getattr(
            inflight, "client_order_id", None
        )

    def _retry_inflight(self) -> None:
        inflight = self._inflight_msg
        if inflight is None:
            return
        proposed_seq = self._reserve_seq()
        retry = replace(
            inflight,
            topic_sequence=proposed_seq,
            timestamp_ns=time.time_ns(),
            global_sequence=None,
        )
        self._mark_inflight(proposed_seq, retry)
        self._bus.publish(retry)

    def _wait_inflight(self, timeout: float) -> None:
        if not self._inflight_done.wait(timeout=timeout):
            raise TimeoutError(f"port {self.port_id} still has in-flight transaction")

    # ----------------------------------------------------------- token check

    def _claim_token(self, token: str) -> None:
        with self._state_lock:
            if token in self._used_tokens:
                raise TokenReused(f"{token} already used on port {self.port_id}")
            self._used_tokens.add(token)

    # --------------------------------------------------------- firm fan-out

    def _fanout_to_firm(self, firm_id: str, msg: Any) -> None:
        with self._inbox_lock:
            inbox = self._firm_inboxes.get(firm_id)
        if inbox is not None:
            inbox.put(msg)

    # ----------------------------------------------------------- introspect

    def locate_for(self, client_order_id: str) -> int:
        with self._state_lock:
            return self._locates.get(client_order_id, -1)
