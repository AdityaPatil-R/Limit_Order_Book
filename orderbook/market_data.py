"""External market data feed.

In the JX architecture this is one of the subscribers hanging off the
multicast bus. The talk frames market data as "an anonymized, and
slightly filtered version of the raw transactions ... he's just showing
you the transaction log as it happens, so that you can build your own
copy of the market and follow along."

So that is exactly what this feed does: it does **not** depend on the
engine pushing it a pre-computed book. It consumes the engine's
canonical output stream (``OrderAck`` / ``CancelAck`` for the book,
``TradePrint`` for the tape) and *reconstructs* its own order book by
replaying those transactions through the same deterministic matching
rules — the state-machine-replication idea applied to a downstream
consumer. The engine neither knows nor cares how many feeds exist.

Trade prints are anonymized (no firm ids), matching the talk's note
that market data "hide[s] some of the names."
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
        # Our own reconstruction of each symbol's book, built purely from
        # the engine's transaction stream.
        self._books: Dict[str, OrderBook] = {}
        self._locate_symbol: Dict[int, str] = {}
        self._trade_ids = itertools.count(1)
        self._last_seq = 0
        # Symbol -> list of recent prints (cap to avoid unbounded growth
        # in long-running demos).
        self._tape: Dict[str, List[TradePrint]] = {}
        self._lock = threading.Lock()
        self._running = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._tape_cap = 1024
        # Per-symbol session volume — survives the tape buffer cap so
        # callers can still ask "how many ABC shares traded today?"
        # even after the recent-prints buffer has rolled.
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
        """Return ``(best_bid, best_ask)`` from our reconstructed view."""
        with self._lock:
            book = self._books.get(symbol)
            if book is None:
                return None, None
            bids, asks = book.snapshot(1)
            return (bids[0] if bids else None), (asks[0] if asks else None)

    def book(self, symbol: str, depth: int = 5) -> Optional[BookUpdate]:
        """Synthesize a depth snapshot of our reconstructed book."""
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
        # De-dup / ordering guard against any replayed traffic.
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
        # Replay the same matching the engine performed; any resting
        # counterparties that fully fill drop out of our book here.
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
