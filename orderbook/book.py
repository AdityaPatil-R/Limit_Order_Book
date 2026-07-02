"""Per-symbol limit order book with price-time priority.

Same matching semantics as the JST primer (bids descending, asks
ascending, trades at the resting price, time priority via per-level
deque). Orders are keyed by their engine-assigned ``order_locate``
(slab index) rather than a generic id — that's the "cheat code to
find it really quick" from the JX talk.

Two implementation choices worth calling out:

* **Decimal prices and integer tick keys.** Real venues quote on an
  integer tick grid, and float equality is a trap
  (``0.1 + 0.2 != 0.3``). Input prices are normalized to ``Decimal`` on
  the one-cent grid, while levels are keyed by integer cents. Price
  identity, ordering, display, and reporting therefore never depend on
  binary floating-point arithmetic.

* **Lazy-deletion heaps for the touch.** The matching hot path only
  ever needs the *best* price on each side, repeatedly, while sweeping.
  A sorted ``list`` makes that O(n) per level removed (``pop(0)`` shifts
  the whole list). Instead we keep a dict of levels plus a max-heap of
  bid ticks and a min-heap of ask ticks; emptied levels are left in the
  heap and skipped lazily when they surface at the top. Depth snapshots
  (used by market data, not the matcher) sort keys on demand.

The book is NOT thread-safe; it expects to be driven from the single
matching-engine thread. Readers on other threads must serialize against
that thread (see ``MatchingEngine._book_lock``).
"""

import heapq
from collections import deque
from typing import Deque, Dict, List, Optional, Tuple

from .order import Order, Trade
from .prices import Price, TICK_SIZE, price_to_ticks
from .types import Side


class OrderBook:
    def __init__(self, symbol: str) -> None:
        self.symbol = symbol
        self._bids: Dict[int, Deque[Order]] = {}
        self._asks: Dict[int, Deque[Order]] = {}
        # Lazy-deletion heaps over tick keys. Bids negate the tick so the
        # min-heap behaves as a max-heap. Stale entries (levels that have
        # since emptied) are skipped when they reach the top.
        self._bid_heap: List[int] = []
        self._ask_heap: List[int] = []
        # locate -> (order, its level deque, tick, side) for O(1) cancel.
        self._orders: Dict[int, Tuple[Order, Deque[Order], int, Side]] = {}

    # ------------------------------------------------------------------ views

    def _best_bid_tick(self) -> Optional[int]:
        heap = self._bid_heap
        while heap and -heap[0] not in self._bids:
            heapq.heappop(heap)
        return -heap[0] if heap else None

    def _best_ask_tick(self) -> Optional[int]:
        heap = self._ask_heap
        while heap and heap[0] not in self._asks:
            heapq.heappop(heap)
        return heap[0] if heap else None

    def best_bid(self) -> Optional[Price]:
        tick = self._best_bid_tick()
        return self._bids[tick][0].price if tick is not None else None

    def best_ask(self) -> Optional[Price]:
        tick = self._best_ask_tick()
        return self._asks[tick][0].price if tick is not None else None

    def __len__(self) -> int:
        return len(self._orders)

    def contains(self, order_locate: int) -> bool:
        return order_locate in self._orders

    def order(self, order_locate: int) -> Optional[Order]:
        entry = self._orders.get(order_locate)
        return entry[0] if entry else None

    def snapshot(self, depth: int = 5
    ) -> Tuple[List[Tuple[Price, int]], List[Tuple[Price, int]]]:
        bids: List[Tuple[Price, int]] = []
        for tick in heapq.nlargest(depth, self._bids):
            bucket = self._bids[tick]
            q = sum(o.remaining_quantity for o in bucket)
            bids.append((bucket[0].price, q))
        asks: List[Tuple[Price, int]] = []
        for tick in heapq.nsmallest(depth, self._asks):
            bucket = self._asks[tick]
            q = sum(o.remaining_quantity for o in bucket)
            asks.append((bucket[0].price, q))
        return bids, asks

    # ----------------------------------------------------------------- mutate

    def rest(self, order: Order) -> None:
        if order.is_filled:
            return
        tick = price_to_ticks(order.price)
        if order.side is Side.BID:
            levels, heap, heap_key = self._bids, self._bid_heap, -tick
        else:
            levels, heap, heap_key = self._asks, self._ask_heap, tick

        bucket = levels.get(tick)
        if bucket is None:
            bucket = deque()
            levels[tick] = bucket
            heapq.heappush(heap, heap_key)
        bucket.append(order)
        self._orders[order.order_locate] = (order, bucket, tick, order.side)

    def cancel(self, order_locate: int) -> Optional[Order]:
        entry = self._orders.pop(order_locate, None)
        if entry is None:
            return None
        order, bucket, tick, side = entry
        bucket.remove(order)
        if not bucket:
            # Drop the empty level; its heap entry is now stale and will
            # be skipped the next time it surfaces at the top.
            if side is Side.BID:
                del self._bids[tick]
            else:
                del self._asks[tick]
        return order

    def match(self, incoming: Order, trade_id_iter, now_ns: int) -> List[Trade]:
        """Match an aggressor against the book.

        ``trade_id_iter`` is a callable returning a fresh trade id per
        execution; the engine threads it in so trade ids are
        contiguous across symbols.
        """
        if incoming.side is Side.BID:
            return self._match_against_asks(incoming, trade_id_iter, now_ns)
        return self._match_against_bids(incoming, trade_id_iter, now_ns)

    # --------------------------------------------------------------- internal

    def _match_against_asks(
        self, bid: Order, trade_id_iter, now_ns: int
    ) -> List[Trade]:
        trades: List[Trade] = []
        bid_tick = price_to_ticks(bid.price)
        while bid.remaining_quantity > 0:
            best_tick = self._best_ask_tick()
            if best_tick is None or bid_tick < best_tick:
                break
            level = self._asks[best_tick]
            while level and bid.remaining_quantity > 0:
                resting = level[0]
                qty = min(bid.remaining_quantity, resting.remaining_quantity)
                bid.fill(qty)
                resting.fill(qty)
                trades.append(
                    Trade(
                        trade_id=trade_id_iter(),
                        symbol=self.symbol,
                        price=resting.price,
                        quantity=qty,
                        timestamp_ns=now_ns,
                        aggressor_locate=bid.order_locate,
                        resting_locate=resting.order_locate,
                        aggressor_port=bid.port_id,
                        resting_port=resting.port_id,
                        aggressor_firm=bid.firm_id,
                        resting_firm=resting.firm_id,
                        aggressor_side=Side.BID,
                        aggressor_remaining=bid.remaining_quantity,
                        resting_remaining=resting.remaining_quantity,
                    )
                )
                if resting.is_filled:
                    level.popleft()
                    del self._orders[resting.order_locate]
            if not level:
                del self._asks[best_tick]
        return trades

    def _match_against_bids(
        self, ask: Order, trade_id_iter, now_ns: int
    ) -> List[Trade]:
        trades: List[Trade] = []
        ask_tick = price_to_ticks(ask.price)
        while ask.remaining_quantity > 0:
            best_tick = self._best_bid_tick()
            if best_tick is None or ask_tick > best_tick:
                break
            level = self._bids[best_tick]
            while level and ask.remaining_quantity > 0:
                resting = level[0]
                qty = min(ask.remaining_quantity, resting.remaining_quantity)
                ask.fill(qty)
                resting.fill(qty)
                trades.append(
                    Trade(
                        trade_id=trade_id_iter(),
                        symbol=self.symbol,
                        price=resting.price,
                        quantity=qty,
                        timestamp_ns=now_ns,
                        aggressor_locate=ask.order_locate,
                        resting_locate=resting.order_locate,
                        aggressor_port=ask.port_id,
                        resting_port=resting.port_id,
                        aggressor_firm=ask.firm_id,
                        resting_firm=resting.firm_id,
                        aggressor_side=Side.ASK,
                        aggressor_remaining=ask.remaining_quantity,
                        resting_remaining=resting.remaining_quantity,
                    )
                )
                if resting.is_filled:
                    level.popleft()
                    del self._orders[resting.order_locate]
            if not level:
                del self._bids[best_tick]
        return trades
