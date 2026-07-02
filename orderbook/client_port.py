"""Client Port.

In the talk the port is a separate process/box, not just "a TCP port
on the matching engine machine." Each port:

* presents a connection (FIX-like in real life; a Python API here)
  to one or more firm clients;
* owns a **topic** on the multicast bus — its port id;
* maintains the next sequence number it will propose on that topic;
* enforces token (client_order_id) uniqueness for the trading day;
* keeps a ``client_order_id -> order_locate`` table so cancels can be
  sent with the engine's "cheat code" (the locate);
* enforces flow control: **one in-flight transaction at a time**.
  The talk: *"Those ports can only do a single transaction at a
  time, one unacknowledged transaction in flight."* New calls from
  the firm block (or are queued up) until the current transaction
  is resolved.

The port subscribes to the multicast bus to see the engine's echoes.
When it sees an Ack/Exec/CancelAck/CancelReject on its topic, it
considers the in-flight transaction resolved and unblocks the next
one. Sequence-number collisions (the talk's "rollback" scenario) are
handled here too: if the port proposed seq N for one thing but the
engine published a different transaction at seq N (e.g. an execution
arrived on the port's topic first), the port detects the mismatch,
applies the engine's transaction, and re-proposes with seq N+1.
"""

import queue
import threading
import time
from dataclasses import replace
from typing import Any, Callable, Dict, List, Optional, Tuple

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
from .types import PUBLISHER_ENGINE, Side


class TokenReused(Exception):
    pass


class ClientPort:
    def __init__(self, port_id: str, bus: MulticastBus) -> None:
        self.port_id = port_id
        self._bus = bus
        self._sink = bus.subscribe()

        # Topic state. The port proposes the NEXT seq when it sends.
        self._next_proposed_seq = 1
        self._seq_lock = threading.Lock()

        # Token uniqueness for the trading day.
        self._used_tokens: set = set()

        # Locate cache. client_order_id -> order_locate (or -1 if open
        # but unacked yet).
        self._locates: Dict[str, int] = {}
        # Reverse: locate -> client_order_id (so we can route fills /
        # cancel-acks back even when only the locate is known).
        self._locate_to_client: Dict[int, str] = {}
        self._state_lock = threading.Lock()

        # Serializes senders so the "one unacknowledged transaction in
        # flight" rule holds even when multiple firm threads share a
        # port: the wait-for-idle / reserve-seq / mark-inflight sequence
        # must be atomic, otherwise two senders can both slip through.
        self._send_lock = threading.Lock()

        # One in-flight transaction at a time.
        self._inflight_seq: Optional[int] = None
        self._inflight_msg: Optional[Any] = None
        self._inflight_done = threading.Event()
        self._inflight_done.set()  # initially nothing in flight

        # Firm-side delivery: one inbox per registered firm so the
        # QuantFirm thread can drain at its own pace.
        self._firm_inboxes: Dict[str, "queue.Queue[Any]"] = {}
        self._inbox_lock = threading.Lock()

        # The port also lets the user wait for a specific
        # client_order_id to land an ack — see :meth:`await_ack`.
        self._cond = threading.Condition()
        self._acked: Dict[str, int] = {}  # client_order_id -> locate
        self._rejected: Dict[str, str] = {}  # client_order_id -> reason

        self._running = threading.Event()
        self._thread: Optional[threading.Thread] = None

    # ---------------------------------------------------------- lifecycle

    def start(self) -> None:
        if self._thread is not None:
            return
        self._running.set()
        self._thread = threading.Thread(
            target=self._read_loop, name=f"ClientPort[{self.port_id}]", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        if self._thread is None:
            return
        self._running.clear()
        self._sink.put(None)
        self._thread.join(timeout=2.0)
        self._thread = None

    # ----------------------------------------------------- firm registration

    def register_firm(self, firm_id: str) -> "queue.Queue[Any]":
        with self._inbox_lock:
            inbox = self._firm_inboxes.get(firm_id)
            if inbox is None:
                inbox = queue.Queue()
                self._firm_inboxes[firm_id] = inbox
            return inbox

    # ----------------------------------------------------------- public send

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
        """Submit a NEW. Blocks until the previous transaction is
        resolved (one-in-flight). Returns the proposed topic seq.

        Token uniqueness is enforced here, before anything is put on
        the bus — exactly the role the talk gives to the port.
        """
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

        # Bookkeeping for engine-published events on our topic.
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

        # Flow control and rollback. If the message at our proposed
        # topic sequence is the ack/reject for our transaction, we are
        # done. If it is some other engine event (usually an execution
        # against one of our resting orders), then our proposal lost the
        # race; re-propose it at the next topic sequence.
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
        # Only clear if THIS is the in-flight we tracked. Engine echoes
        # may arrive on our topic for other reasons (e.g. asynchronous
        # executions hitting our resting orders) — we shouldn't unblock
        # the next send for those.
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
