"""Tests for sidecar subscribers and rendering helpers."""

import time
import unittest

try:
    from ._bootstrap import ensure_project_root
except ImportError:
    from _bootstrap import ensure_project_root

ensure_project_root()

from orderbook import DropPort, Exchange, OrderType, QuantFirm
from orderbook.viz import render_ladder, render_tape, render_two_column


class CancelFairyTest(unittest.TestCase):
    def setUp(self) -> None:
        self.exchange = Exchange()
        self.exchange.start()

    def tearDown(self) -> None:
        self.exchange.stop()

    def test_gtt_order_is_cancelled_after_deadline(self) -> None:
        with QuantFirm("M", self.exchange) as firm:
            deadline = time.time_ns() + 150_000_000
            cid = firm.buy(
                "ABC",
                15.00,
                100,
                order_type=OrderType.GTT,
                expires_at_ns=deadline,
            )
            locate = firm.order_id_for(cid)
            self.exchange.wait_idle()
            self.assertEqual(self.exchange.snapshot("ABC")[0], [(15.00, 100)])
            self.assertTrue(
                firm.wait_for(
                    lambda f: any(c.order_locate == locate for c in f.cancels),
                    timeout=3.0,
                )
            )
            self.exchange.wait_idle()
            self.assertEqual(self.exchange.snapshot("ABC")[0], [])

    def test_gtt_without_future_deadline_is_rejected(self) -> None:
        with QuantFirm("M", self.exchange) as firm:
            firm.buy("ABC", 15.00, 100, order_type=OrderType.GTT)
            self.exchange.wait_idle()
            self.assertTrue(firm.wait_for(lambda f: len(f.rejects) == 1))
            self.assertIn("GTT", firm.rejects[0].reason)


class DropPortTest(unittest.TestCase):
    def setUp(self) -> None:
        self.exchange = Exchange()
        self.exchange.start()

    def tearDown(self) -> None:
        self.exchange.stop()

    def test_drop_port_observes_private_fills_for_watched_firms(self) -> None:
        with DropPort(self.exchange, ["M", "T"]) as drop, QuantFirm(
            "M", self.exchange
        ) as maker, QuantFirm("T", self.exchange) as taker:
            maker.sell("ABC", 10.00, 25)
            self.exchange.wait_idle()
            taker.buy("ABC", 10.00, 10)
            self.exchange.wait_idle()
            self.assertTrue(
                drop.wait_for(
                    lambda d: len(d.fills["M"]) == 1
                    and len(d.fills["T"]) == 1
                    and len(d.tape) == 1
                )
            )
            positions = drop.positions()
            self.assertEqual(positions["T"]["ABC"], 10)
            self.assertEqual(positions["M"]["ABC"], -10)


class VizSmokeTest(unittest.TestCase):
    def test_two_column_renders_without_error(self) -> None:
        out = render_two_column(
            "ABC",
            bids=[(15.00, 100), (14.00, 50)],
            asks=[(16.00, 100), (17.00, 50)],
            color=False,
        )
        self.assertIn("ABC", out)
        self.assertIn("$15.00", out)
        self.assertIn("$16.00", out)

    def test_ladder_renders_without_error(self) -> None:
        out = render_ladder(
            "ABC",
            bids=[(15.00, 100), (14.00, 50)],
            asks=[(16.00, 100), (17.00, 50)],
            color=False,
        )
        self.assertIn("ABC", out)
        self.assertIn("ladder", out.lower())
        self.assertIn("16.00", out)

    def test_tape_renders_when_empty(self) -> None:
        out = render_tape([], color=False)
        self.assertIn("no trades", out)


if __name__ == "__main__":
    unittest.main()
