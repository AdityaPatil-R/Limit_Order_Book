"""Regression tests for the bugs fixed in the fidelity pass.

Each test pins one previously-broken behavior:

* per-fill ``remaining_quantity`` on a multi-level sweep,
* the Cancel Fairy's stale-locate (ABA) guard,
* thread-safe snapshot reads during live matching,
* one-transaction-in-flight under concurrent senders sharing a port,
* the passive engine / market-data feed reconstructing GTT orders.
"""

import heapq
import threading
import time
import unittest

from orderbook import Exchange, MarketDataFeed, OrderType, QuantFirm, Side
from orderbook.bus import MulticastBus
from orderbook.engine import MatchingEngine


class MultiFillRemainingTest(unittest.TestCase):
    def test_sweep_reports_running_remainder_per_fill(self) -> None:
        with Exchange() as ex:
            with QuantFirm("M", ex) as maker, QuantFirm("T", ex) as taker:
                maker.sell("ABC", 10.00, 10)
                maker.sell("ABC", 11.00, 20)
                ex.wait_idle()
                taker.buy("ABC", 11.00, 25)  # sweeps 10 @10 then 15 @11
                ex.wait_idle()
                self.assertTrue(taker.wait_for(lambda f: len(f.fills) == 2))
                fills = sorted(taker.fills, key=lambda e: e.price)
                # 25 - 10 = 15 left after the first fill, then 0.
                self.assertEqual(
                    [(f.price, f.quantity, f.remaining_quantity) for f in fills],
                    [(10.00, 10, 15), (11.00, 15, 0)],
                )


class CancelFairyAbaTest(unittest.TestCase):
    def test_stale_gtt_entry_for_reused_locate_is_discarded(self) -> None:
        engine = MatchingEngine(MulticastBus())
        # A GTT registered at locate 5, then the order leaves the book
        # (filled/cancelled) and its locate is freed.
        with engine._gtt_lock:  # noqa: SLF001
            gid1 = next(engine._gtt_seq)  # noqa: SLF001
            engine._gtt_live[5] = gid1  # noqa: SLF001
            heapq.heappush(engine._gtt_heap, (0, 5, gid1, "P1", "F1"))  # noqa: SLF001
        engine._free_locate(5)  # noqa: SLF001

        # Locate 5 gets reused by a brand new GTT order (different owner).
        with engine._gtt_lock:  # noqa: SLF001
            gid2 = next(engine._gtt_seq)  # noqa: SLF001
            engine._gtt_live[5] = gid2  # noqa: SLF001
            heapq.heappush(engine._gtt_heap, (0, 5, gid2, "P2", "F2"))  # noqa: SLF001

        due = engine.pop_due_gtts(time.time_ns())
        # Only the live (reused) entry is handed out; the stale one for
        # the original order is dropped instead of cancelling locate 5.
        self.assertEqual([(loc, port) for _, loc, _, port, _ in due], [(5, "P2")])


class SnapshotThreadSafetyTest(unittest.TestCase):
    def test_concurrent_snapshot_reads_never_raise(self) -> None:
        errors: list = []
        with Exchange() as ex:
            stop = threading.Event()

            def reader() -> None:
                while not stop.is_set():
                    try:
                        ex.snapshot("ABC")
                    except Exception as exc:  # pragma: no cover - failure path
                        errors.append(exc)
                        return

            r = threading.Thread(target=reader, daemon=True)
            r.start()
            with QuantFirm("M", ex) as maker, QuantFirm("T", ex) as taker:
                for i in range(150):
                    maker.sell("ABC", 100.0 + (i % 5), 3)
                    taker.buy("ABC", 100.0 + (i % 5), 2)
                ex.wait_idle(timeout=10.0)
            stop.set()
            r.join(timeout=2.0)
        self.assertEqual(errors, [])


class OneInFlightSharedPortTest(unittest.TestCase):
    def test_concurrent_senders_on_one_port_all_ack(self) -> None:
        # Two firms share a single port id, so their sends contend on the
        # same one-in-flight gate. Every order must still be accepted and
        # come to rest exactly once.
        with Exchange() as ex:
            a = QuantFirm("A", ex, port_id="SHARED")
            b = QuantFirm("B", ex, port_id="SHARED")
            with a, b:
                def trade(firm: QuantFirm, base: float) -> None:
                    for i in range(40):
                        firm.sell("ZZZ", base + i, 1)

                t1 = threading.Thread(target=trade, args=(a, 1000.0), daemon=True)
                t2 = threading.Thread(target=trade, args=(b, 2000.0), daemon=True)
                t1.start(); t2.start()
                t1.join(); t2.join()
                ex.wait_idle(timeout=10.0)

                # 80 distinct, non-crossing asks -> 80 resting levels.
                _, asks = ex.snapshot("ZZZ", depth=200)
                self.assertEqual(sum(q for _, q in asks), 80)


class PassiveAndFeedGttTest(unittest.TestCase):
    def test_gtt_order_reconstructed_by_passive_and_feed(self) -> None:
        with Exchange() as ex, MarketDataFeed(ex) as feed:
            with QuantFirm("M", ex) as firm:
                deadline = time.time_ns() + 60_000_000_000  # far future
                firm.buy("ABC", 15.00, 100, order_type=OrderType.GTT,
                         expires_at_ns=deadline)
                ex.wait_idle()
                feed.wait_drained()
                self.assertTrue(_wait(lambda: ex.passive_engine.books_match(ex.engine)))
                self.assertEqual(
                    feed.top_of_book("ABC")[0], (15.00, 100)
                )


def _wait(predicate, timeout: float = 2.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.005)
    return False


if __name__ == "__main__":
    unittest.main()
