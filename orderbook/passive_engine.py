"""Passive matching engine.

The JX talk is very explicit about this box: the passive engine should
not listen to client ports directly, because UDP arrival order at the
passive is not authoritative. It listens to the primary matching
engine's output and replays the accepted client transactions in that
total order.

In this implementation, ``OrderAck`` is the canonical "accepted new
order" event and ``CancelAck`` is the canonical "accepted cancel" event.
The passive ignores primary executions and trade prints; if promoted, it
can derive those from the same deterministic matching rules.
"""

import itertools
import threading
from typing import Dict, List, Optional

from .book import OrderBook
from .messages import CancelAck, OrderAck
from .order import Order
from .types import PUBLISHER_ENGINE, PUBLISHER_PASSIVE, OrderType


class PassiveMatchingEngine:
    def __init__(self, bus, identity: str = PUBLISHER_PASSIVE) -> None:
        self._bus = bus
        self._identity = identity
        self._sink = bus.subscribe()
        self._books: Dict[str, OrderBook] = {}
        self._slab: List[Optional[Order]] = [None] * 1024
        self._free = set(range(1024))
        self._locate_to_symbol: Dict[int, str] = {}
        self._trade_ids = itertools.count(1)
        # Serializes replica book mutations against snapshot reads.
        self._book_lock = threading.Lock()
        self._running = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self.processed = 0
        self.last_seen_global_seq = 0
        self._is_primary = False

    # ----------------------------------------------------------- lifecycle

    def start(self) -> None:
        if self._thread is not None:
            return
        self._running.set()
        self._thread = threading.Thread(
            target=self._run,
            name=f"PassiveME[{self._identity}]",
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

    def promote_to_primary(self) -> None:
        self._is_primary = True

    # ------------------------------------------------------------ reads

    def snapshot(self, symbol: str, depth: int = 5):
        with self._book_lock:
            book = self._books.get(symbol)
            if book is None:
                return [], []
            return book.snapshot(depth)

    def books_match(self, other) -> bool:
        """True if this replica's books equal ``other``'s (the primary).

        Reads both sides through their locked snapshot accessors so the
        comparison is safe even if either engine is still processing.
        """
        other_symbols = set(other.symbols())
        with self._book_lock:
            my_symbols = set(self._books.keys())
            if other_symbols != my_symbols:
                return False
            my_snaps = {sym: self._books[sym].snapshot(10) for sym in my_symbols}
        for sym in other_symbols:
            if other.snapshot(sym, 10) != my_snaps[sym]:
                return False
        return True

    def replay(self, messages) -> None:
        for msg in sorted(messages, key=lambda m: m.global_sequence or 0):
            self._apply_canonical(msg)

    # --------------------------------------------------------------- main loop

    def _run(self) -> None:
        while self._running.is_set():
            msg = self._sink.get()
            try:
                if msg is None:
                    return
                self._apply_canonical(msg)
            finally:
                self._sink.task_done()

    def _apply_canonical(self, msg) -> None:
        if getattr(msg, "publisher_id", None) != PUBLISHER_ENGINE:
            return
        global_sequence = getattr(msg, "global_sequence", None)
        if global_sequence is not None:
            if global_sequence <= self.last_seen_global_seq:
                return
            self.last_seen_global_seq = global_sequence

        if isinstance(msg, OrderAck):
            with self._book_lock:
                self._on_order_ack(msg)
            self.processed += 1
        elif isinstance(msg, CancelAck):
            with self._book_lock:
                self._on_cancel_ack(msg)
            self.processed += 1

    def _on_order_ack(self, msg: OrderAck) -> None:
        book = self._books.get(msg.symbol)
        if book is None:
            book = OrderBook(msg.symbol)
            self._books[msg.symbol] = book

        self._reserve_specific_locate(msg.order_locate)
        order = Order(
            order_locate=msg.order_locate,
            port_id=msg.topic,
            firm_id=msg.firm_id,
            client_order_id=msg.client_order_id,
            side=msg.side,
            price=msg.price,
            quantity=msg.quantity,
            symbol=msg.symbol,
            timestamp_ns=msg.timestamp_ns,
            order_type=(
                OrderType.GTT if msg.expires_at_ns is not None else OrderType.LIMIT
            ),
            expires_at_ns=msg.expires_at_ns,
        )
        self._slab[msg.order_locate] = order
        self._locate_to_symbol[msg.order_locate] = msg.symbol

        trades = book.match(order, lambda: next(self._trade_ids), msg.timestamp_ns)
        for trade in trades:
            resting = self._slab[trade.resting_locate]
            if resting is not None and resting.is_filled:
                self._free_locate(trade.resting_locate)
        if not order.is_filled:
            book.rest(order)
        else:
            self._free_locate(order.order_locate)

    def _on_cancel_ack(self, msg: CancelAck) -> None:
        symbol = self._locate_to_symbol.get(msg.order_locate)
        if symbol is None:
            return
        book = self._books.get(symbol)
        if book is None:
            return
        removed = book.cancel(msg.order_locate)
        if removed is not None:
            self._free_locate(msg.order_locate)

    # --------------------------------------------------------------- locates

    def _reserve_specific_locate(self, locate: int) -> None:
        if locate >= len(self._slab):
            self._slab.extend([None] * (locate + 1 - len(self._slab)))
        self._free.discard(locate)

    def _free_locate(self, locate: int) -> None:
        if 0 <= locate < len(self._slab):
            self._slab[locate] = None
            self._free.add(locate)
        self._locate_to_symbol.pop(locate, None)
