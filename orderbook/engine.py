"""Primary Matching Engine.

Same shape as the JX talk's matching engine: one process, one thread,
the sole authority for all state changes. The engine subscribes to
the multicast bus; ports publish inbound transactions, and the
engine echoes acks/executions/rejects back on the same bus.

Protocol pieces this engine implements:

* **Per-topic sequence numbers.** Each port owns a topic identified
  by its port_id. The port maintains a running ``topic_sequence``
  and proposes the next number on every transaction it sends. The
  engine keeps its own ``expected_topic_seq[topic]``; mismatches are
  dropped on the floor silently (no NACK), exactly as the talk
  describes: *"is four the next sequence number for P1? No, it's
  not. So what does the Matching Engine do? Nothing."*

* **Global sequence numbers.** A monotonically increasing total
  order assigned by the engine to every outbound message. This is
  what retransmitters key off of.

* **Locate numbers.** Orders live in a pre-allocated slab. The slab
  index is the public order id and is what the port stores after
  the ack — *"It's like a cheat code to find it really quick."*

* **Cancel/Replace** as a single atomic transaction.

* **Per-topic Execution echoes.** A trade between two ports
  produces two Execution messages on the wire, one per topic, each
  carrying that topic's next sequence number. The talk's slide
  shows this: ``ME | P2 | 9 | sold 100@43.49`` and
  ``ME | P1 | 4 | bought 100@43.49``.

What is NOT here:
* No state mutation outside the engine thread.
* No matching logic in client_port.py — the engine is the only writer.
"""

import heapq
import itertools
import queue
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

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
    """Active (primary) matching engine.

    Constructed against a shared :class:`MulticastBus`. Calls
    :meth:`start` to subscribe and spawn the worker thread. The
    engine processes one inbound transaction at a time off its
    multicast sink — there's no separate inbox queue, just the bus,
    which keeps the system's data flow uniform (the talk emphasizes
    that the matching engine "listens to the matching engine's
    output" via the same multicast group).
    """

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

        # Per-topic next-expected sequence number. We never write into
        # this dict from anything but the engine thread.
        self._expected_topic_seq: Dict[str, int] = {}

        # Pre-allocated order slab. ``_slab[i]`` is the live order at
        # locate i, or None if free. ``_free`` holds reusable locates.
        # Like the talk's pointer model — the locate is just an array
        # index, and "de-referencing that and finding the order
        # generally is a cache miss" is exactly the array indexing.
        self._slab: List[Optional[Order]] = [None] * slab_capacity
        self._free: List[int] = list(range(slab_capacity - 1, -1, -1))
        # locate -> the symbol whose book it lives on (for O(1) cancel).
        self._locate_to_symbol: Dict[int, str] = {}

        # Global sequence and trade ids.
        self._global_seq = itertools.count(1)
        self._trade_ids = itertools.count(1)

        # Cancel Fairy heap — kept in the engine for replay safety, but
        # the actual fairy threads live outside in cancel_fairy.py.
        # Each entry is (deadline_ns, locate, gtt_id, port_id, firm_id).
        # ``_gtt_live`` maps a locate to the gtt_id of the order that
        # currently occupies it; an entry is only honored if it still
        # matches. This defeats the ABA problem where a locate is freed
        # and reused before the fairy reaps the original GTT order.
        self._gtt_heap: List[Tuple[int, int, int, str, str]] = []
        self._gtt_live: Dict[int, int] = {}
        self._gtt_seq = itertools.count(1)
        self._gtt_lock = threading.Lock()

        # Serializes book mutations (engine thread) against snapshot
        # reads from other threads (Exchange.snapshot, LiveBookView).
        # Uncontended on the hot path; the engine is the only writer.
        self._book_lock = threading.Lock()

        self._book_depth = book_depth
        self._thread: Optional[threading.Thread] = None
        self._running = threading.Event()
        # Telemetry.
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
        """Pop and return all *live* GTT entries whose deadline passed.

        Called by the external Cancel Fairy(ies). The first fairy to
        pop an entry "wins"; the others move on. This races correctly
        because the heap pop is under the lock.

        Stale entries — for orders that already left the book (filled or
        cancelled), possibly with their locate reused — are discarded
        here instead of being handed out, so a fairy never cancels the
        wrong order via a recycled locate.
        """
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
                # The engine only acts on port-originated transactions.
                # Its own echoes show up on the bus too (we subscribed)
                # but we ignore them — they don't change our state.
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
            # Talk: "Nothing. He doesn't reject it, he doesn't knack it,
            # he just drops it on the ground."
            self.dropped += 1
            return
        # The port's proposal is now the canonical transaction at this
        # topic sequence. Any fills generated by the engine will consume
        # later sequence numbers on the affected topics.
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

        # 1) Ack on the port's topic with that topic's next seq.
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

        # 2) Match. Each Trade fans out to two Execution messages — one
        # per affected topic, each carrying that topic's next seq.
        trades = book.match(order, self._next_trade_id, now)
        for trade in trades:
            self._emit_executions(trade, now)
            # Resting order may have been fully filled and popped from
            # the book during matching; reclaim its slab slot.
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

        # 3) Rest unfilled portion (LIMIT or GTT). The talk's order
        # types are limit-flavored — anything left over goes on the book.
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
            # Order fully filled by the match — free its slab slot.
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
        """Atomic cancel+new.

        The talk: "There're some cancel/replaces, which are a
        combination of those two." We treat it exactly as that: try
        the cancel; if it succeeds, fall through to the new-order
        flow. The new order gets the same topic_sequence we already
        advanced for this CancelReplace.
        """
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

        # The replacement leg is a second canonical topic event caused
        # by the exchange, so it consumes the next sequence number.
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
            # Grow the slab. A real exchange would refuse — they
            # pre-size for the day. We grow for convenience.
            n = len(self._slab)
            self._slab.extend([None] * n)
            self._free.extend(range(2 * n - 1, n - 1, -1))
        return self._free.pop()

    def _free_locate(self, locate: int) -> None:
        self._slab[locate] = None
        self._locate_to_symbol.pop(locate, None)
        self._free.append(locate)
        # Invalidate any pending GTT entry for this locate. The heap
        # entry stays (lazy), but it will be discarded when due because
        # the gtt_id no longer matches.
        with self._gtt_lock:
            self._gtt_live.pop(locate, None)

    def _lookup(self, locate: int) -> Optional[Order]:
        if 0 <= locate < len(self._slab):
            return self._slab[locate]
        return None

    def _next_topic_seq(self, topic: str) -> int:
        """Reserve and return the next seq for ``topic`` on the bus."""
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
        # Remaining quantities are captured per-fill in the Trade, so a
        # multi-level sweep reports the correct running remainder on each
        # Execution rather than the final value on all of them.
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
        # Resting side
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
