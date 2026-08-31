"""Subscriber that keeps a simple log of trade prints."""

import threading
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
