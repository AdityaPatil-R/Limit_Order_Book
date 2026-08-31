"""Primary matching engine.

This is the one writer for exchange state. Client ports publish new
orders and cancels to the bus; the engine validates topic sequence
numbers, mutates the right book, and publishes the resulting acks,
fills, rejects, trade prints, and book updates.
"""

import heapq
import itertools
import threading
import time
from typing import Dict, List, Optional, Tuple

from .book import OrderBook
from .bus import MulticastBus
from .messages import (
    BookUpdate,
    Cancel,
    CancelAck,
    CancelReject,
    CancelReplace,
    Execution,
    NewOrder,
    OrderAck,
    OrderReject,
    TradePrint,
    is_port_originated,
)
from .order import Order, Trade
from .types import PUBLISHER_ENGINE, OrderType, Side


class MatchingEngine:
    """Active matching engine driven by one worker thread."""

    def __init__(
        self,
        bus: MulticastBus,
        identity: str = PUBLISHER_ENGINE,
        book_depth: int = 5,
        slab_capacity: int = 1024,
    ) -> None:
        self._bus = bus
        self._identity = identity
        self._sink = bus.subscribe()
        self._books: Dict[str, OrderBook] = {}

        # Per-port sequencing. Only the engine thread writes here.
        self._expected_topic_seq: Dict[str, int] = {}

        # Order locates are slab indexes; the public id doubles as an
        # O(1) lookup key for cancels.
        self._slab: List[Optional[Order]] = [None] * slab_capacity
        self._free: List[int] = list(range(slab_capacity - 1, -1, -1))
        self._locate_to_symbol: Dict[int, str] = {}

        self._global_seq = itertools.count(1)
        self._trade_ids = itertools.count(1)

        # GTT heap entries are (deadline_ns, locate, gtt_id, port_id, firm_id).
        # The generation id prevents a recycled locate from being canceled.
        self._gtt_heap: List[Tuple[int, int, int, str, str]] = []
        self._gtt_live: Dict[int, int] = {}
        self._gtt_seq = itertools.count(1)
        self._gtt_lock = threading.Lock()

        # Snapshots can be read from other threads, so guard book access.
        self._book_lock = threading.Lock()

        self._book_depth = book_depth
        self._thread: Optional[threading.Thread] = None
        self._running = threading.Event()
        self.processed = 0
        self.dropped = 0  # topic-seq mismatches

    # ----------------------------------------------------------- lifecycle

    def start(self) -> None:
        if self._thread is not None:
            raise RuntimeError("engine already started")
        self._running.set()
        self._thread = threading.Thread(
            target=self._run, name=f"MatchingEngine[{self._identity}]", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        if self._thread is None:
            return
        self._running.clear()
        self._sink.put(None)
        self._thread.join(timeout=5.0)
        self._thread = None

    # ----------------------------------------------------------- public reads

    def snapshot(self, symbol: str, depth: Optional[int] = None):
        with self._book_lock:
            book = self._books.get(symbol)
            if book is None:
                return [], []
            return book.snapshot(depth or self._book_depth)

    def symbols(self) -> List[str]:
        with self._book_lock:
            return list(self._books.keys())

    def expected_topic_seq(self, topic: str) -> int:
        return self._expected_topic_seq.get(topic, 1)

    def gtt_pending(self) -> int:
        with self._gtt_lock:
            return len(self._gtt_live)

    def pop_due_gtts(self, now_ns: int) -> List[Tuple[int, int, int, str, str]]:
        """Return live GTT orders whose deadline has passed."""
        due: List[Tuple[int, int, int, str, str]] = []
        with self._gtt_lock:
            while self._gtt_heap and self._gtt_heap[0][0] <= now_ns:
                entry = heapq.heappop(self._gtt_heap)
                _deadline, locate, gtt_id, _port, _firm = entry
                if self._gtt_live.get(locate) == gtt_id:
                    # Claim it: drop from the live set so it is reaped once.
                    del self._gtt_live[locate]
                    due.append(entry)
        return due

    # -------------------------------------------------------------- main loop

    def _run(self) -> None:
        while self._running.is_set():
            msg = self._sink.get()
            try:
                if msg is None:
                    return
                # Our own outbound messages come back through the bus.
                if not is_port_originated(msg):
                    continue
                with self._book_lock:
                    self._dispatch(msg)
                self.processed += 1
            finally:
                self._sink.task_done()

    def _dispatch(self, msg) -> None:
        topic = msg.topic
        expected = self._expected_topic_seq.get(topic, 1)
        if msg.topic_sequence != expected:
            self.dropped += 1
            return
        self._expected_topic_seq[topic] = expected + 1

        if isinstance(msg, NewOrder):
            self._on_new(msg)
        elif isinstance(msg, Cancel):
            self._on_cancel(msg)
        elif isinstance(msg, CancelReplace):
            self._on_cancel_replace(msg)

    # ----------------------------------------------------------- transactions

    def _on_new(self, msg: NewOrder) -> None:
        now = time.time_ns()
        if msg.quantity <= 0 or msg.price <= 0:
            self._emit_order_reject(msg, now, "price and quantity must be positive")
            return
        if msg.expires_at_ns is not None and msg.expires_at_ns <= now:
            self._emit_order_reject(msg, now, "GTT expiration is not in the future")
            return

        book = self._books.get(msg.symbol)
        if book is None:
            book = OrderBook(msg.symbol)
            self._books[msg.symbol] = book

        order_locate = self._alloc_locate()
        order = Order(
            order_locate=order_locate,
            port_id=msg.publisher_id,
            firm_id=msg.firm_id,
            client_order_id=msg.client_order_id,
            side=msg.side,
            price=msg.price,
            quantity=msg.quantity,
            symbol=msg.symbol,
            timestamp_ns=now,
            order_type=(
                OrderType.GTT if msg.expires_at_ns is not None else OrderType.LIMIT
            ),
            expires_at_ns=msg.expires_at_ns,
        )
        self._slab[order_locate] = order
        self._locate_to_symbol[order_locate] = msg.symbol

        # Acknowledge before matching so the client learns its locate.
        self._emit(
            OrderAck(
                publisher_id=self._identity,
                topic=msg.publisher_id,
                topic_sequence=msg.topic_sequence,
                timestamp_ns=now,
                client_order_id=msg.client_order_id,
                firm_id=msg.firm_id,
                order_locate=order_locate,
                symbol=msg.symbol,
                side=msg.side,
                price=msg.price,
                quantity=msg.quantity,
                expires_at_ns=msg.expires_at_ns,
            )
        )

        # Then match against resting liquidity. Each trade creates one
        # fill for the aggressor and one for the resting order.
        trades = book.match(order, self._next_trade_id, now)
        for trade in trades:
            self._emit_executions(trade, now)
            resting = self._slab[trade.resting_locate]
            if resting is not None and resting.is_filled:
                self._free_locate(trade.resting_locate)
            self._emit(
                TradePrint(
                    publisher_id=self._identity,
                    topic=self._identity,
                    topic_sequence=0,  # public tape has no per-port topic
                    timestamp_ns=now,
                    symbol=trade.symbol,
                    price=trade.price,
                    quantity=trade.quantity,
                    aggressor_side=trade.aggressor_side,
                    trade_id=trade.trade_id,
                )
            )

        if not order.is_filled:
            book.rest(order)
            if order.order_type is OrderType.GTT and order.expires_at_ns is not None:
                with self._gtt_lock:
                    gtt_id = next(self._gtt_seq)
                    self._gtt_live[order.order_locate] = gtt_id
                    heapq.heappush(
                        self._gtt_heap,
                        (
                            order.expires_at_ns,
                            order.order_locate,
                            gtt_id,
                            msg.publisher_id,
                            msg.firm_id,
                        ),
                    )
        else:
            self._free_locate(order.order_locate)

        self._publish_book(book, now)

    def _on_cancel(self, msg: Cancel) -> None:
        now = time.time_ns()
        order = self._lookup(msg.order_locate)
        if order is None:
            self._emit(
                CancelReject(
                    publisher_id=self._identity,
                    topic=msg.publisher_id,
                    topic_sequence=msg.topic_sequence,
                    timestamp_ns=now,
                    client_order_id=msg.client_order_id,
                    firm_id=msg.firm_id,
                    order_locate=msg.order_locate,
                    reason="unknown order",
                )
            )
            return
        if order.port_id != msg.publisher_id:
            self._emit(
                CancelReject(
                    publisher_id=self._identity,
                    topic=msg.publisher_id,
                    topic_sequence=msg.topic_sequence,
                    timestamp_ns=now,
                    client_order_id=msg.client_order_id,
                    firm_id=msg.firm_id,
                    order_locate=msg.order_locate,
                    reason="not your order",
                )
            )
            return
        symbol = self._locate_to_symbol.get(msg.order_locate)
        if symbol is None:
            self._emit(
                CancelReject(
                    publisher_id=self._identity,
                    topic=msg.publisher_id,
                    topic_sequence=msg.topic_sequence,
                    timestamp_ns=now,
                    client_order_id=msg.client_order_id,
                    firm_id=msg.firm_id,
                    order_locate=msg.order_locate,
                    reason="symbol unknown",
                )
            )
            return
        book = self._books[symbol]
        removed = book.cancel(msg.order_locate)
        if removed is None:
            self._emit(
                CancelReject(
                    publisher_id=self._identity,
                    topic=msg.publisher_id,
                    topic_sequence=msg.topic_sequence,
                    timestamp_ns=now,
                    client_order_id=msg.client_order_id,
                    firm_id=msg.firm_id,
                    order_locate=msg.order_locate,
                    reason="already gone",
                )
            )
            return
        self._free_locate(msg.order_locate)
        self._emit(
            CancelAck(
                publisher_id=self._identity,
                topic=msg.publisher_id,
                topic_sequence=msg.topic_sequence,
                timestamp_ns=now,
                client_order_id=msg.client_order_id,
                firm_id=msg.firm_id,
                order_locate=msg.order_locate,
            )
        )
        self._publish_book(book, now)

    def _on_cancel_replace(self, msg: CancelReplace) -> None:
        """Apply cancel and replacement legs as one accepted request."""
        now = time.time_ns()
        order = self._lookup(msg.cancel_locate)
        if order is None:
            self._emit(
                CancelReject(
                    publisher_id=self._identity,
                    topic=msg.publisher_id,
                    topic_sequence=msg.topic_sequence,
                    timestamp_ns=now,
                    client_order_id=msg.client_order_id,
                    firm_id=msg.firm_id,
                    order_locate=msg.cancel_locate,
                    reason="unknown order",
                )
            )
            return
        if order.port_id != msg.publisher_id:
            self._emit(
                CancelReject(
                    publisher_id=self._identity,
                    topic=msg.publisher_id,
                    topic_sequence=msg.topic_sequence,
                    timestamp_ns=now,
                    client_order_id=msg.client_order_id,
                    firm_id=msg.firm_id,
                    order_locate=msg.cancel_locate,
                    reason="not your order",
                )
            )
            return
        symbol = self._locate_to_symbol.get(msg.cancel_locate)
        if symbol is None:
            self._emit(
                CancelReject(
                    publisher_id=self._identity,
                    topic=msg.publisher_id,
                    topic_sequence=msg.topic_sequence,
                    timestamp_ns=now,
                    client_order_id=msg.client_order_id,
                    firm_id=msg.firm_id,
                    order_locate=msg.cancel_locate,
                    reason="symbol unknown",
                )
            )
            return

        book = self._books[symbol]
        removed = book.cancel(msg.cancel_locate)
        if removed is None:
            self._emit(
                CancelReject(
                    publisher_id=self._identity,
                    topic=msg.publisher_id,
                    topic_sequence=msg.topic_sequence,
                    timestamp_ns=now,
                    client_order_id=msg.client_order_id,
                    firm_id=msg.firm_id,
                    order_locate=msg.cancel_locate,
                    reason="already gone",
                )
            )
            return

        self._free_locate(msg.cancel_locate)
        self._emit(
            CancelAck(
                publisher_id=self._identity,
                topic=msg.publisher_id,
                topic_sequence=msg.topic_sequence,
                timestamp_ns=now,
                client_order_id=msg.client_order_id,
                firm_id=msg.firm_id,
                order_locate=msg.cancel_locate,
            )
        )
        self._publish_book(book, now)

        # The replacement leg consumes the next sequence on the same topic.
        synth_new = NewOrder(
            publisher_id=msg.publisher_id,
            topic=msg.topic,
            topic_sequence=self._next_topic_seq(msg.publisher_id),
            timestamp_ns=msg.timestamp_ns,
            client_order_id=msg.client_order_id,
            firm_id=msg.firm_id,
            symbol=msg.symbol,
            side=msg.side,
            price=msg.price,
            quantity=msg.quantity,
        )
        self._on_new(synth_new)

    # --------------------------------------------------------------- helpers

    def _alloc_locate(self) -> int:
        if not self._free:
            # Grow for demos/tests rather than rejecting once capacity is hit.
            n = len(self._slab)
            self._slab.extend([None] * n)
            self._free.extend(range(2 * n - 1, n - 1, -1))
        return self._free.pop()

    def _free_locate(self, locate: int) -> None:
        self._slab[locate] = None
        self._locate_to_symbol.pop(locate, None)
        self._free.append(locate)
        # Heap entries are removed lazily, so mark this locate stale.
        with self._gtt_lock:
            self._gtt_live.pop(locate, None)

    def _lookup(self, locate: int) -> Optional[Order]:
        if 0 <= locate < len(self._slab):
            return self._slab[locate]
        return None

    def _next_topic_seq(self, topic: str) -> int:
        """Reserve the next engine-authored sequence for a topic."""
        s = self._expected_topic_seq.get(topic, 1)
        self._expected_topic_seq[topic] = s + 1
        return s

    def _emit_order_reject(self, msg: NewOrder, now_ns: int, reason: str) -> None:
        self._emit(
            OrderReject(
                publisher_id=self._identity,
                topic=msg.publisher_id,
                topic_sequence=msg.topic_sequence,
                timestamp_ns=now_ns,
                client_order_id=msg.client_order_id,
                firm_id=msg.firm_id,
                symbol=msg.symbol,
                reason=reason,
            )
        )

    def _next_trade_id(self) -> int:
        return next(self._trade_ids)

    def _emit_executions(self, trade: Trade, now_ns: int) -> None:
        self._emit(
            Execution(
                publisher_id=self._identity,
                topic=trade.aggressor_port,
                topic_sequence=self._next_topic_seq(trade.aggressor_port),
                timestamp_ns=now_ns,
                firm_id=trade.aggressor_firm,
                order_locate=trade.aggressor_locate,
                symbol=trade.symbol,
                side=trade.aggressor_side,
                price=trade.price,
                quantity=trade.quantity,
                remaining_quantity=trade.aggressor_remaining,
                is_aggressor=True,
                trade_id=trade.trade_id,
            )
        )
        self._emit(
            Execution(
                publisher_id=self._identity,
                topic=trade.resting_port,
                topic_sequence=self._next_topic_seq(trade.resting_port),
                timestamp_ns=now_ns,
                firm_id=trade.resting_firm,
                order_locate=trade.resting_locate,
                symbol=trade.symbol,
                side=trade.aggressor_side.opposite,
                price=trade.price,
                quantity=trade.quantity,
                remaining_quantity=trade.resting_remaining,
                is_aggressor=False,
                trade_id=trade.trade_id,
            )
        )

    def _emit(self, msg) -> None:
        msg.global_sequence = next(self._global_seq)
        self._bus.publish(msg)

    def _publish_book(self, book: OrderBook, now_ns: int) -> None:
        bids, asks = book.snapshot(self._book_depth)
        self._emit(
            BookUpdate(
                publisher_id=self._identity,
                topic=self._identity,
                topic_sequence=0,
                timestamp_ns=now_ns,
                symbol=book.symbol,
                bids=bids,
                asks=asks,
            )
        )
