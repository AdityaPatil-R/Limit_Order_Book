"""Quant firm participant.

The talk's matching engine never talks directly to an arbitrary client.
Clients connect to a *port* process, the port owns sequencing and flow
control, and the firm receives private messages back on its topic.

``QuantFirm`` is the ergonomic Python wrapper around that setup. It can
send bids/offers and cancels, submit small batches, and maintain a local
view of its acks/fills/rejects from the port inbox.
"""

import itertools
import threading
import time
from contextlib import contextmanager
from typing import Any, Dict, Iterator, List, Optional, Tuple

from .exchange import Exchange
from .messages import CancelAck, CancelReject, Execution, OrderAck, OrderReject
from .prices import PriceInput
from .types import OrderType, Side


class QuantFirm:
    def __init__(self, firm_id: str, exchange: Exchange, port_id: Optional[str] = None):
        self.firm_id = firm_id
        self.port_id = port_id or firm_id
        self._exchange = exchange
        self._port = exchange.connect(self.port_id)
        self._inbox = self._port.register_firm(firm_id)
        self._client_seq = itertools.count(1)

        self._state_lock = threading.Lock()
        self._pending: Dict[str, Optional[int]] = {}
        self._open_orders: Dict[int, int] = {}

        self.acks: List[OrderAck] = []
        self.fills: List[Execution] = []
        self.cancels: List[CancelAck] = []
        self.rejects: List[Any] = []

        self._inbox_event = threading.Event()
        self._running = threading.Event()
        self._reader: Optional[threading.Thread] = None

    # ------------------------------------------------------------- lifecycle

    def start(self) -> None:
        if self._reader is not None:
            return
        self._running.set()
        self._reader = threading.Thread(
            target=self._read_inbox,
            name=f"QuantFirm[{self.firm_id}]",
            daemon=True,
        )
        self._reader.start()

    def stop(self) -> None:
        if self._reader is None:
            return
        self._running.clear()
        self._inbox.put(None)
        self._reader.join(timeout=2.0)
        self._reader = None

    def __enter__(self) -> "QuantFirm":
        self.start()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()

    # --------------------------------------------------------------- sending

    def buy(
        self,
        symbol: str,
        price: PriceInput,
        quantity: int,
        order_type: OrderType = OrderType.LIMIT,
        expires_at_ns: Optional[int] = None,
    ) -> str:
        return self._send_new(symbol, Side.BID, price, quantity, order_type, expires_at_ns)

    def sell(
        self,
        symbol: str,
        price: PriceInput,
        quantity: int,
        order_type: OrderType = OrderType.LIMIT,
        expires_at_ns: Optional[int] = None,
    ) -> str:
        return self._send_new(symbol, Side.ASK, price, quantity, order_type, expires_at_ns)

    def cancel(self, order_locate: int) -> str:
        cid = self._client_id()
        with self._state_lock:
            self._pending[cid] = order_locate
        try:
            self._port.send_cancel(
                firm_id=self.firm_id,
                client_order_id=cid,
                order_locate=order_locate,
            )
        except Exception:
            with self._state_lock:
                self._pending.pop(cid, None)
            raise
        return cid

    def cancel_client_order(self, client_order_id: str) -> str:
        return self.cancel(self.order_id_for(client_order_id))

    def _send_new(
        self,
        symbol: str,
        side: Side,
        price: PriceInput,
        quantity: int,
        order_type: OrderType,
        expires_at_ns: Optional[int],
    ) -> str:
        cid = self._client_id()
        with self._state_lock:
            self._pending[cid] = None
        try:
            self._send_prepared_new(
                cid, symbol, side, price, quantity, order_type, expires_at_ns
            )
        except Exception:
            with self._state_lock:
                self._pending.pop(cid, None)
            raise
        return cid

    def _send_prepared_new(
        self,
        client_order_id: str,
        symbol: str,
        side: Side,
        price: PriceInput,
        quantity: int,
        order_type: OrderType,
        expires_at_ns: Optional[int],
    ) -> None:
        expiry = expires_at_ns if order_type is OrderType.GTT else None
        if order_type is OrderType.GTT and expiry is None:
            expiry = 0
        self._port.send_new(
            firm_id=self.firm_id,
            client_order_id=client_order_id,
            symbol=symbol,
            side=side,
            price=price,
            quantity=quantity,
            expires_at_ns=expiry,
        )

    def _client_id(self) -> str:
        return f"{self.firm_id}-{next(self._client_seq)}"

    # --------------------------------------------------------------- batches

    @contextmanager
    def batch(self) -> Iterator["_BatchBuilder"]:
        builder = _BatchBuilder(self)
        yield builder
        builder.submit()

    def submit_batch(self, operations: List[Tuple[str, Tuple[Any, ...]]]) -> None:
        """Submit prepared operations sequentially through the port.

        This models the user's batching requirement: the firm can hand a
        batch to the port at once, but the exchange still observes an
        ordered stream of normal new/cancel transactions.
        """

        for kind, args in operations:
            if kind == "new":
                self._send_prepared_new(*args)
            elif kind == "cancel":
                client_order_id, order_locate = args
                self._port.send_cancel(
                    firm_id=self.firm_id,
                    client_order_id=client_order_id,
                    order_locate=order_locate,
                )
            else:
                raise ValueError(f"unknown batch operation {kind!r}")

    # ------------------------------------------------------- state inspection

    def open_orders(self) -> Dict[int, int]:
        with self._state_lock:
            return dict(self._open_orders)

    def order_id_for(self, client_order_id: str, timeout: float = 2.0) -> int:
        deadline = time.monotonic() + timeout
        while True:
            with self._state_lock:
                value = self._pending.get(client_order_id)
            if isinstance(value, int) and value >= 0:
                return value
            if value == -1:
                raise RuntimeError(f"{client_order_id} was rejected")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(
                    f"no ack/reject for {client_order_id} within {timeout}s"
                )
            self._inbox_event.wait(timeout=remaining)
            self._inbox_event.clear()

    def wait_for(self, predicate, timeout: float = 2.0) -> bool:
        deadline = time.monotonic() + timeout
        while True:
            if predicate(self):
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            self._inbox_event.wait(timeout=remaining)
            self._inbox_event.clear()

    def wait_drained(self, timeout: float = 5.0) -> None:
        deadline = time.monotonic() + timeout
        while self._inbox.unfinished_tasks > 0:
            if time.monotonic() > deadline:
                raise TimeoutError(f"{self.firm_id} inbox did not drain")
            time.sleep(0.001)

    # ----------------------------------------------------------- inbox reader

    def _read_inbox(self) -> None:
        while self._running.is_set():
            msg = self._inbox.get()
            try:
                if msg is None:
                    return
                self._handle(msg)
            finally:
                self._inbox.task_done()

    def _handle(self, msg: Any) -> None:
        with self._state_lock:
            if isinstance(msg, OrderAck):
                self._pending[msg.client_order_id] = msg.order_locate
                self._open_orders[msg.order_locate] = msg.quantity
                self.acks.append(msg)
            elif isinstance(msg, OrderReject):
                self._pending[msg.client_order_id] = -1
                self.rejects.append(msg)
            elif isinstance(msg, Execution):
                self.fills.append(msg)
                if msg.remaining_quantity == 0:
                    self._open_orders.pop(msg.order_locate, None)
                else:
                    self._open_orders[msg.order_locate] = msg.remaining_quantity
            elif isinstance(msg, CancelAck):
                self.cancels.append(msg)
                self._pending[msg.client_order_id] = msg.order_locate
                self._open_orders.pop(msg.order_locate, None)
            elif isinstance(msg, CancelReject):
                self._pending[msg.client_order_id] = -1
                self.rejects.append(msg)
        self._inbox_event.set()


class _BatchBuilder:
    def __init__(self, firm: QuantFirm) -> None:
        self._firm = firm
        self._operations: List[Tuple[str, Tuple[Any, ...]]] = []

    def buy(
        self,
        symbol: str,
        price: PriceInput,
        quantity: int,
        order_type: OrderType = OrderType.LIMIT,
        expires_at_ns: Optional[int] = None,
    ) -> str:
        cid = self._firm._client_id()  # noqa: SLF001
        with self._firm._state_lock:  # noqa: SLF001
            self._firm._pending[cid] = None  # noqa: SLF001
        self._operations.append(
            (
                "new",
                (cid, symbol, Side.BID, price, quantity, order_type, expires_at_ns),
            )
        )
        return cid

    def sell(
        self,
        symbol: str,
        price: PriceInput,
        quantity: int,
        order_type: OrderType = OrderType.LIMIT,
        expires_at_ns: Optional[int] = None,
    ) -> str:
        cid = self._firm._client_id()  # noqa: SLF001
        with self._firm._state_lock:  # noqa: SLF001
            self._firm._pending[cid] = None  # noqa: SLF001
        self._operations.append(
            (
                "new",
                (cid, symbol, Side.ASK, price, quantity, order_type, expires_at_ns),
            )
        )
        return cid

    def cancel(self, order_locate: int) -> str:
        cid = self._firm._client_id()  # noqa: SLF001
        with self._firm._state_lock:  # noqa: SLF001
            self._firm._pending[cid] = order_locate  # noqa: SLF001
        self._operations.append(("cancel", (cid, order_locate)))
        return cid

    def submit(self) -> None:
        if not self._operations:
            return
        self._firm.submit_batch(self._operations)
        self._operations = []
