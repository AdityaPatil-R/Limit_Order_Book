"""Unit tests for the per-symbol order book."""

import itertools
import unittest
from decimal import Decimal

try:
    from ._bootstrap import ensure_project_root
except ImportError:
    from _bootstrap import ensure_project_root

ensure_project_root()

from orderbook.book import OrderBook, price_to_ticks
from orderbook.order import Order
from orderbook.types import OrderType, Side


def _order(locate, side, price, qty, firm="F1", port="P1", ts=0):
    return Order(
        order_locate=locate,
        port_id=port,
        firm_id=firm,
        client_order_id=f"c{locate}",
        side=side,
        price=price,
        quantity=qty,
        symbol="ABC",
        timestamp_ns=ts,
        order_type=OrderType.LIMIT,
    )


class PrimerBookTest(unittest.TestCase):
    def setUp(self) -> None:
        self.trade_ids = itertools.count(1)

    def _match(self, book: OrderBook, order: Order, now: int = 1):
        return book.match(order, lambda: next(self.trade_ids), now)

    def test_prices_use_exact_decimal_tick_rounding(self) -> None:
        self.assertEqual(price_to_ticks("10.005"), 1001)
        self.assertEqual(price_to_ticks(Decimal("10.004")), 1000)
        self.assertEqual(price_to_ticks(0.1 + 0.2), 30)
        self.assertEqual(_order(1, Side.BID, 10.005,
                         1).price, Decimal("10.01"))

    def test_unmatched_bid_and_offer_rest(self) -> None:
        book = OrderBook("ABC")
        book.rest(_order(1, Side.BID, 15.00, 100))
        ask = _order(2, Side.ASK, 16.00, 100, firm="ANNE", port="P2")
        self.assertEqual(self._match(book, ask), [])
        book.rest(ask)
        self.assertEqual(book.snapshot(), ([(15.00, 100)], [(16.00, 100)]))

    def test_crossing_offer_executes_at_resting_price(self) -> None:
        book = OrderBook("ABC")
        bid = _order(1, Side.BID, 15.00, 100, firm="YOU", port="P1")
        book.rest(bid)
        bob = _order(2, Side.ASK, 15.00, 100, firm="BOB", port="P2")
        trades = self._match(book, bob)
        self.assertEqual(len(trades), 1)
        self.assertEqual((trades[0].price, trades[0].quantity), (15.00, 100))
        self.assertEqual(trades[0].resting_firm, "YOU")
        self.assertEqual(trades[0].aggressor_firm, "BOB")
        self.assertEqual(book.snapshot(), ([], []))

    def test_price_priority_selects_best_resting_offer(self) -> None:
        book = OrderBook("ABC")
        book.rest(_order(1, Side.ASK, 16.00, 100, firm="A", port="P1"))
        book.rest(_order(2, Side.ASK, 17.00, 100, firm="B", port="P2"))
        anne = _order(3, Side.BID, 17.00, 100, firm="ANNE", port="P3")
        trades = self._match(book, anne)
        self.assertEqual(len(trades), 1)
        self.assertEqual(trades[0].price, 16.00)
        self.assertEqual(trades[0].resting_firm, "A")
        self.assertEqual(book.snapshot()[1], [(17.00, 100)])

    def test_multiple_and_partial_execution_rests_remainder(self) -> None:
        book = OrderBook("ABC")
        book.rest(_order(1, Side.BID, 15.00, 100, firm="X", port="P1"))
        book.rest(_order(2, Side.BID, 14.00, 50, firm="Y", port="P2"))
        bob = _order(3, Side.ASK, 14.00, 200, firm="BOB", port="P3")
        trades = self._match(book, bob)
        self.assertEqual([(t.price, t.quantity)
                         for t in trades], [(15.00, 100), (14.00, 50)])
        self.assertEqual(bob.remaining_quantity, 50)
        book.rest(bob)
        self.assertEqual(book.snapshot(), ([], [(14.00, 50)]))

    def test_time_priority_selects_oldest_at_same_price(self) -> None:
        book = OrderBook("ABC")
        anne = _order(1, Side.ASK, 16.00, 150,
                      firm="ANNE", port="P1", ts=13_30)
        bob = _order(2, Side.ASK, 16.00, 200, firm="BOB", port="P2", ts=14_30)
        book.rest(anne)
        book.rest(bob)
        buyer = _order(3, Side.BID, 16.00, 100, firm="YOU", port="P3")
        trades = self._match(book, buyer)
        self.assertEqual(len(trades), 1)
        self.assertEqual(trades[0].resting_firm, "ANNE")
        self.assertEqual(book.snapshot()[1], [(16.00, 250)])

    def test_cancel_removes_order_from_level(self) -> None:
        book = OrderBook("ABC")
        first = _order(1, Side.BID, 15.00, 100)
        second = _order(2, Side.BID, 15.00, 50)
        book.rest(first)
        book.rest(second)
        self.assertIs(book.cancel(1), first)
        self.assertEqual(book.snapshot()[0], [(15.00, 50)])
        self.assertIsNone(book.cancel(999))


if __name__ == "__main__":
    unittest.main()
