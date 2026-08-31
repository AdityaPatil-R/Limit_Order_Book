"""External market-data subscriber.

The feed rebuilds its own book from the engine's accepted order/cancel
stream and keeps a short public tape of anonymized trade prints.
"""

import itertools
import threading
from typing import Dict, List, Optional, Tuple

from .book import OrderBook
from .exchange import Exchange
from .messages import BookUpdate, CancelAck, OrderAck, TradePrint
from .order import Order
from .prices import Price
from .types import PUBLISHER_ENGINE, OrderType


class MarketDataFeed:
    def __init__(self, exchange: Exchange) -> None:
        self._sink = exchange.subscribe()
        self._books: Dict[str, OrderBook] = {}
        self._locate_symbol: Dict[int, str] = {}
        self._trade_ids = itertools.count(1)
        self._last_seq = 0
        # Keep recent prints bounded; session volume is tracked separately.
        self._tape: Dict[str, List[TradePrint]] = {}
        self._lock = threading.Lock()
        self._running = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._tape_cap = 1024
        self._session_volume: Dict[str, int] = {}

    def start(self) -> None:
        if self._thread is not None:
            return
        self._running.set()
        self._thread = threading.Thread(
            target=self._run, name="MarketDataFeed", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        if self._thread is None:
            return
        self._running.clear()
        self._sink.put(None)
        self._thread.join(timeout=2.0)
        self._thread = None

    def __enter__(self) -> "MarketDataFeed":
        self.start()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()

    # ----------------------------------------------------------------- views

    def top_of_book(
        self, symbol: str
    ) -> Tuple[Optional[Tuple[Price, int]], Optional[Tuple[Price, int]]]:
        """Return ``(best_bid, best_ask)`` from the reconstructed view."""
        with self._lock:
            book = self._books.get(symbol)
            if book is None:
                return None, None
            bids, asks = book.snapshot(1)
            return (bids[0] if bids else None), (asks[0] if asks else None)

    def book(self, symbol: str, depth: int = 5) -> Optional[BookUpdate]:
        """Return a depth snapshot from the reconstructed book."""
        with self._lock:
            book = self._books.get(symbol)
            if book is None:
                return None
            bids, asks = book.snapshot(depth)
            return BookUpdate(
                publisher_id="MDFEED",
                topic="MDFEED",
                topic_sequence=0,
                timestamp_ns=0,
                global_sequence=self._last_seq,
                symbol=symbol,
                bids=bids,
                asks=asks,
            )

    def tape(self, symbol: str) -> List[TradePrint]:
        with self._lock:
            return list(self._tape.get(symbol, []))

    def session_volume(self, symbol: str) -> int:
        with self._lock:
            return self._session_volume.get(symbol, 0)

    # ------------------------------------------------------------ background

    def _run(self) -> None:
        while self._running.is_set():
            msg = self._sink.get()
            try:
                if msg is None:
                    return
                self._handle(msg)
            finally:
                self._sink.task_done()

    def _handle(self, msg) -> None:
        if getattr(msg, "publisher_id", None) != PUBLISHER_ENGINE:
            return
        # Ignore older replay traffic if this subscriber is already caught up.
        seq = getattr(msg, "global_sequence", None)
        if seq is not None:
            if seq <= self._last_seq:
                return
            self._last_seq = seq

        with self._lock:
            if isinstance(msg, OrderAck):
                self._apply_order_ack(msg)
            elif isinstance(msg, CancelAck):
                self._apply_cancel_ack(msg)
            elif isinstance(msg, TradePrint):
                tape = self._tape.setdefault(msg.symbol, [])
                tape.append(msg)
                if len(tape) > self._tape_cap:
                    del tape[: len(tape) - self._tape_cap]
                self._session_volume[msg.symbol] = (
                    self._session_volume.get(msg.symbol, 0) + msg.quantity
                )

    def _apply_order_ack(self, msg: OrderAck) -> None:
        book = self._books.get(msg.symbol)
        if book is None:
            book = OrderBook(msg.symbol)
            self._books[msg.symbol] = book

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
        trades = book.match(order, lambda: next(self._trade_ids), msg.timestamp_ns)
        for trade in trades:
            if trade.resting_remaining == 0:
                self._locate_symbol.pop(trade.resting_locate, None)
        if not order.is_filled:
            book.rest(order)
            self._locate_symbol[order.order_locate] = msg.symbol

    def _apply_cancel_ack(self, msg: CancelAck) -> None:
        symbol = self._locate_symbol.pop(msg.order_locate, None)
        if symbol is None:
            return
        book = self._books.get(symbol)
        if book is not None:
            book.cancel(msg.order_locate)

    def wait_drained(self, timeout: float = 5.0) -> None:
        import time as _time

        deadline = _time.monotonic() + timeout
        while self._sink.unfinished_tasks > 0:
            if _time.monotonic() > deadline:
                raise TimeoutError("market data feed did not drain")
            _time.sleep(0.001)
