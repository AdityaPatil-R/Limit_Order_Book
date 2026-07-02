"""Trade Reporter.

From the talk:

    We need a trade reporter so that when transactions happen, we
    go to a trade reporting facility, and we tell them that these
    happened. And we want those to happen, again, on parity with all
    the rest of these.

A simple subscriber that watches the public tape (TradePrint) and
logs every print, ready to be forwarded to a regulatory trade-
reporting facility (TRF) in a real deployment. We expose it as a
distinct named consumer rather than rolling it into MarketDataFeed
because the talk's diagram lists it as its own box.
"""

import threading
import time
from typing import List, Optional

from .messages import TradePrint


class TradeReporter:
    def __init__(self, bus) -> None:
        self._sink = bus.subscribe()
        self._lock = threading.Lock()
        self._prints: List[TradePrint] = []
        self._running = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if self._thread is not None:
            return
        self._running.set()
        self._thread = threading.Thread(
            target=self._run, name="TradeReporter", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        if self._thread is None:
            return
        self._running.clear()
        self._sink.put(None)
        self._thread.join(timeout=2.0)
        self._thread = None

    def _run(self) -> None:
        while self._running.is_set():
            msg = self._sink.get()
            try:
                if msg is None:
                    return
                if isinstance(msg, TradePrint):
                    with self._lock:
                        self._prints.append(msg)
            finally:
                self._sink.task_done()

    # ----------------------------------------------------------- introspect

    def prints(self) -> List[TradePrint]:
        with self._lock:
            return list(self._prints)

    def session_volume(self, symbol: Optional[str] = None) -> int:
        with self._lock:
            return sum(
                p.quantity for p in self._prints if symbol is None or p.symbol == symbol
            )
