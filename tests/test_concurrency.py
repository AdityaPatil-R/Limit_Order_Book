"""Concurrency stress: many firms hammer the exchange in parallel.

The point of these tests is to demonstrate that:

* the engine serializes correctly under contention (no lost orders,
  no double fills),
* fills delivered to firms always balance (every share bought has a
  share sold at the same price), and
* the public tape's total volume agrees with the firms' private
  fills.

Conservation laws are nice because they catch a wide class of races
without having to predict the exact interleaving.
"""

import random
import threading
import unittest

from orderbook import Exchange, MarketDataFeed, QuantFirm


class ConcurrencyTest(unittest.TestCase):
    def test_many_firms_in_parallel_conserve_volume(self) -> None:
        random.seed(42)
        exchange = Exchange()
        exchange.start()
        feed = MarketDataFeed(exchange)
        feed.start()
        try:
            firms = [QuantFirm(f"F{i}", exchange) for i in range(8)]
            for f in firms:
                f.start()

            def trader(firm: QuantFirm, n: int) -> None:
                # Mix bids and asks around a $100 mid so plenty of
                # them will cross. Quantities are small enough that
                # most orders fill cleanly.
                for _ in range(n):
                    side = random.choice(["buy", "sell"])
                    price = 100.00 + random.choice([-1, 0, 1])
                    qty = random.randint(1, 5)
                    if side == "buy":
                        firm.buy("ABC", price, qty)
                    else:
                        firm.sell("ABC", price, qty)

            threads = [
                threading.Thread(target=trader, args=(f, 200), daemon=True)
                for f in firms
            ]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

            exchange.wait_idle(timeout=10.0)
            for f in firms:
                f.wait_drained()
            feed.wait_drained()

            total_aggressor_qty = 0
            total_resting_qty = 0
            for f in firms:
                for fill in f.fills:
                    if fill.is_aggressor:
                        total_aggressor_qty += fill.quantity
                    else:
                        total_resting_qty += fill.quantity

            # Every aggressor share has a matching resting share.
            self.assertEqual(total_aggressor_qty, total_resting_qty)

            # The public tape's session volume equals one side
            # (each trade prints exactly once on the multicast bus).
            self.assertEqual(feed.session_volume("ABC"), total_aggressor_qty)

            for f in firms:
                f.stop()
        finally:
            feed.stop()
            exchange.stop()


if __name__ == "__main__":
    unittest.main()
