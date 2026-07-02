"""End-to-end demo: three firms trade ABC and XYZ concurrently.

Walks through the lifecycle described in JaneStreetTDOE.txt and
TechTalk.txt:

* the venue starts up with a single matching engine and a multicast
  market-data feed,
* three quant firms connect on their own ports and submit a mix of
  single orders, batches, and cancels from independent threads,
* the engine routes acks/fills back to each firm and prints the
  public tape to the feed,
* we print the resulting book and per-firm activity at the end.
"""

import random
import threading
import time

from orderbook import Exchange, MarketDataFeed, QuantFirm


def trader_loop(firm: QuantFirm, symbols, iters: int, seed: int) -> None:
    rng = random.Random(seed)
    for _ in range(iters):
        symbol = rng.choice(symbols)
        mid = {"ABC": 100.0, "XYZ": 50.0}[symbol]
        price = round(mid + rng.choice([-1.0, -0.5, 0, 0.5, 1.0]), 2)
        qty = rng.randint(1, 10)
        action = rng.choice(["batch_buy", "batch_sell", "buy", "sell"])
        if action == "batch_buy":
            with firm.batch() as b:
                for _ in range(rng.randint(1, 3)):
                    b.buy(symbol, price, qty)
        elif action == "batch_sell":
            with firm.batch() as b:
                for _ in range(rng.randint(1, 3)):
                    b.sell(symbol, price, qty)
        elif action == "buy":
            firm.buy(symbol, price, qty)
        elif action == "sell":
            firm.sell(symbol, price, qty)
        time.sleep(0.0005)


def main() -> None:
    print("== starting JXPY exchange ==")
    with Exchange(name="JXPY") as ex, MarketDataFeed(ex) as feed:
        firms = [QuantFirm(name, ex) for name in ("ALPHA", "BETA", "GAMMA")]
        for f in firms:
            f.start()
        try:
            threads = [
                threading.Thread(
                    target=trader_loop,
                    args=(f, ["ABC", "XYZ"], 80, i + 1),
                    daemon=True,
                )
                for i, f in enumerate(firms)
            ]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            ex.wait_idle()
            # Give the feed thread a beat to catch up.
            time.sleep(0.05)

            print("\n== final books ==")
            for sym in ("ABC", "XYZ"):
                bids, asks = ex.snapshot(sym)
                print(f"  {sym}:")
                print(f"    bids: {bids}")
                print(f"    asks: {asks}")
                tape = feed.tape(sym)
                vol = sum(p.quantity for p in tape)
                print(f"    tape: {len(tape)} prints, {vol} shares")

            print("\n== firm activity ==")
            for f in firms:
                print(
                    f"  {f.firm_id}: "
                    f"{len(f.acks)} acks, "
                    f"{len(f.fills)} fills "
                    f"({sum(x.quantity for x in f.fills)} shares), "
                    f"{len(f.cancels)} cancels, "
                    f"{len(f.rejects)} rejects"
                )
        finally:
            for f in firms:
                f.stop()


if __name__ == "__main__":
    main()
