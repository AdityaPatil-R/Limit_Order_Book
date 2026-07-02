"""Live CLI visualization of the order book.

Runs the JXPY exchange with a handful of firms producing synthetic
order flow, and repaints two symbols' books in the terminal a few
times per second. Pass ``--layout ladder`` for the TechTalk-style
ladder view; default is the Jane Street primer two-column view.

Usage::

    python3 live.py                  # two-column view
    python3 live.py --layout ladder  # ladder view

Ctrl-C exits.
"""

import argparse
import random
import sys
import threading
import time

from orderbook import Exchange, MarketDataFeed, OrderType, QuantFirm
from orderbook.viz import LiveBookView


def trader_loop(firm: QuantFirm, symbols, stop_event: threading.Event, seed: int) -> None:
    rng = random.Random(seed)
    mids = {"ABC": 100.0, "XYZ": 50.0}
    while not stop_event.is_set():
        symbol = rng.choice(symbols)
        mid = mids[symbol]
        action = rng.random()
        qty = rng.randint(1, 8)
        if action < 0.15:
            # A GTT order that the Cancel Fairy will reap in ~5s.
            price = round(mid + rng.uniform(-2, 2), 2)
            firm.buy(
                symbol,
                price,
                qty,
                order_type=OrderType.GTT,
                expires_at_ns=time.time_ns() + 5_000_000_000,
            )
        else:
            price = round(mid + rng.uniform(-2.0, 2.0), 2)
            if rng.random() < 0.5:
                firm.buy(symbol, price, qty)
            else:
                firm.sell(symbol, price, qty)
        time.sleep(rng.uniform(0.005, 0.05))


def main() -> int:
    parser = argparse.ArgumentParser(description="Live order book visualization")
    parser.add_argument("--layout", choices=("two-column", "ladder"), default="two-column")
    parser.add_argument("--symbols", nargs="+", default=["ABC", "XYZ"])
    parser.add_argument("--firms", type=int, default=4)
    parser.add_argument("--frame", type=float, default=0.15)
    parser.add_argument("--no-color", action="store_true")
    args = parser.parse_args()

    with Exchange(name="JXPY") as ex, MarketDataFeed(ex) as _feed:
        firms = [QuantFirm(f"F{i}", ex) for i in range(args.firms)]
        for f in firms:
            f.start()
        stop_event = threading.Event()
        trader_threads = [
            threading.Thread(
                target=trader_loop,
                args=(f, args.symbols, stop_event, i + 1),
                daemon=True,
            )
            for i, f in enumerate(firms)
        ]
        for t in trader_threads:
            t.start()
        view = LiveBookView(
            ex,
            symbols=args.symbols,
            layout=args.layout,
            frame_interval=args.frame,
            color=not args.no_color,
        )
        view.start()
        try:
            while True:
                time.sleep(0.5)
        except KeyboardInterrupt:
            sys.stderr.write("\nshutting down...\n")
        finally:
            view.stop()
            stop_event.set()
            for t in trader_threads:
                t.join(timeout=1.0)
            for f in firms:
                f.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
