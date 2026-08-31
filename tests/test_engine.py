"""End-to-end tests for the exchange wiring."""

import time
import unittest

try:
    from ._bootstrap import ensure_project_root
except ImportError:
    from _bootstrap import ensure_project_root

ensure_project_root()

from orderbook import Exchange, MarketDataFeed, QuantFirm, Side
from orderbook.messages import BookUpdate, Cancel, TradePrint


class EndToEndExchangeTest(unittest.TestCase):
    def setUp(self) -> None:
        self.exchange = Exchange()
        self.exchange.start()

    def tearDown(self) -> None:
        self.exchange.stop()

    def test_crossing_orders_generate_private_fills_at_resting_price(self) -> None:
        with QuantFirm("MAKER", self.exchange) as maker, QuantFirm(
            "TAKER", self.exchange
        ) as taker:
            maker.sell("ABC", 100.00, 10)
            self.exchange.wait_idle()
            taker.buy("ABC", 101.00, 10)
            self.exchange.wait_idle()

            self.assertTrue(maker.wait_for(lambda f: len(f.fills) == 1))
            self.assertTrue(taker.wait_for(lambda f: len(f.fills) == 1))
            self.assertEqual(maker.fills[0].price, 100.00)
            self.assertEqual(taker.fills[0].price, 100.00)
            self.assertFalse(maker.fills[0].is_aggressor)
            self.assertTrue(taker.fills[0].is_aggressor)
            self.assertEqual(self.exchange.snapshot("ABC"), ([], []))

    def test_partial_fill_leaves_resting_remainder(self) -> None:
        with QuantFirm("M", self.exchange) as maker, QuantFirm("T", self.exchange) as taker:
            maker.sell("XYZ", 50.00, 100)
            self.exchange.wait_idle()
            taker.buy("XYZ", 50.00, 40)
            self.exchange.wait_idle()
            self.assertTrue(maker.wait_for(lambda f: len(f.fills) == 1))
            self.assertEqual(maker.fills[0].remaining_quantity, 60)
            self.assertEqual(self.exchange.snapshot("XYZ")[1], [(50.00, 60)])

    def test_cancel_ack_and_cancel_reject_are_sequenced(self) -> None:
        with QuantFirm("M", self.exchange) as firm:
            cid = firm.buy("ABC", 15.00, 100)
            locate = firm.order_id_for(cid)
            self.exchange.wait_idle()
            firm.cancel(locate)
            firm.cancel(999_999)
            self.exchange.wait_idle()
            self.assertTrue(firm.wait_for(lambda f: len(f.cancels) == 1))
            self.assertTrue(firm.wait_for(lambda f: len(f.rejects) == 1))
            self.assertEqual(self.exchange.snapshot("ABC")[0], [])
            self.assertIn("unknown", firm.rejects[0].reason)

    def test_batch_messages_arrive_as_ordered_normal_transactions(self) -> None:
        with QuantFirm("M", self.exchange) as maker, QuantFirm("T", self.exchange) as taker:
            with maker.batch() as batch:
                batch.sell("ABC", 10.00, 10)
                batch.sell("ABC", 11.00, 20)
                batch.sell("ABC", 12.00, 30)
            self.exchange.wait_idle()
            taker.buy("ABC", 11.50, 25)
            self.exchange.wait_idle()
            self.assertTrue(taker.wait_for(lambda f: len(f.fills) == 2))
            self.assertEqual(
                [(fill.price, fill.quantity) for fill in taker.fills],
                [(10.00, 10), (11.00, 15)],
            )

    def test_market_data_is_external_replay_of_book_updates_and_prints(self) -> None:
        with MarketDataFeed(self.exchange) as feed, QuantFirm(
            "M", self.exchange
        ) as maker, QuantFirm("T", self.exchange) as taker:
            maker.sell("ABC", 100.00, 10)
            maker.buy("ABC", 99.00, 5)
            self.exchange.wait_idle()
            self.assertTrue(
                _wait(lambda: feed.top_of_book("ABC") == ((99.00, 5), (100.00, 10)))
            )
            taker.buy("ABC", 100.00, 10)
            self.exchange.wait_idle()
            self.assertTrue(_wait(lambda: len(feed.tape("ABC")) == 1))
            self.assertEqual(feed.tape("ABC")[0].quantity, 10)

    def test_retransmitter_records_engine_global_sequence(self) -> None:
        with QuantFirm("M", self.exchange) as maker:
            maker.buy("ABC", 10.00, 5)
            self.exchange.wait_idle()
            replay = self.exchange.retransmitters[0].replay()
            self.assertTrue(any(isinstance(msg, BookUpdate) for msg in replay))
            sequences = [msg.global_sequence for msg in replay]
            self.assertEqual(sequences, sorted(sequences))

    def test_passive_engine_rebuilds_from_primary_output(self) -> None:
        with QuantFirm("A", self.exchange) as a, QuantFirm("B", self.exchange) as b:
            a.sell("ABC", 10.00, 30)
            a.sell("ABC", 11.00, 30)
            b.buy("ABC", 10.50, 40)
            self.exchange.wait_idle()
            passive = self.exchange.passive_engine
            self.assertIsNotNone(passive)
            self.assertTrue(_wait(lambda: passive.books_match(self.exchange.engine)))

    def test_stale_topic_proposal_is_silently_dropped(self) -> None:
        port = self.exchange.connect("P1")
        port.send_new("F1", "c1", "ABC", side=Side.BID, price=10.00, quantity=1)
        port.await_ack("c1")
        stale = Cancel(
            publisher_id="P1",
            topic="P1",
            topic_sequence=1,
            timestamp_ns=time.time_ns(),
            client_order_id="stale-cancel",
            firm_id="F1",
            order_locate=0,
        )
        self.exchange.bus.publish(stale)
        self.exchange.wait_idle()
        self.assertGreaterEqual(self.exchange.engine.dropped, 1)


def _wait(predicate, timeout: float = 2.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.005)
    return False


if __name__ == "__main__":
    unittest.main()
