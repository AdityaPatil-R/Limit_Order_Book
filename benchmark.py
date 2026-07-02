"""Throughput benchmark for the matching engine.

Runs a synthetic order flow through the engine and reports orders/sec
end to end (from client thread through port forwarding into the
engine, through the matcher, out as ack/fill messages).

The Python overhead means we're not going to hit the millions-of-msgs/sec
numbers a C++ engine gets, but the benchmark is useful to compare
configurations and to confirm we don't have a pathological hotspot.

Run with::

    python3 benchmark.py
"""

import random
import threading
import time

from orderbook import Exchange, OrderType, QuantFirm


def run(n_firms: int = 4, 
        orders_per_firm: int = 20_000) -> None:
    random.seed(0)
    print(f"running benchmark: {n_firms} firms x {orders_per_firm} orders")

    with Exchange() as ex:
        firms = [QuantFirm(f"F{i}", ex) for i in range(n_firms)]
        for f in firms:
            f.start()

        def trader(firm: QuantFirm, n: int, seed: int) -> None:
            rng = random.Random(seed)
            for _ in range(n):
                price = 100.0 + rng.choice([-1.0, -0.5, 0, 0.5, 1.0])
                qty = rng.randint(1, 5)
                if rng.random() < 0.5:
                    firm.buy("ABC", price, qty)
                else:
                    firm.sell("ABC", price, qty)

        threads = [
            threading.Thread(
                target=trader, args=(f, orders_per_firm, i + 1), daemon=True
            )
            for i, f in enumerate(firms)
        ]
        start = time.perf_counter()
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        ex.wait_idle(timeout=60.0)
        elapsed = time.perf_counter() - start

        total = n_firms * orders_per_firm
        print(
            f"  {total} orders matched in {elapsed:.2f}s "
            f"({total / elapsed:,.0f} orders/sec)"
        )
        print(f"  engine.processed = {ex.engine.processed}")
        for f in firms:
            f.stop()


if __name__ == "__main__":
    run()
