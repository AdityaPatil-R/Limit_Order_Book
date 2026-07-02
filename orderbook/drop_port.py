"""Drop port / clearing-firm subscriber.

Drop ports in the TechTalk are separate consumers that need an arbitrary
combination of participants' private activity, on parity with market
data and trade reporting. Here that is a pure bus subscriber: it sees
the same engine-originated stream as everyone else and filters the
private messages for firms it clears.
"""

import threading
import time
from typing import Dict, Iterable, List, Optional

from .exchange import Exchange
from .messages import (
    CancelAck,
    CancelReject,
    Execution,
    OrderAck,
    OrderReject,
    TradePrint,
)
from .types import Side


class DropPort:
    def __init__(self, exchange: Exchange, firm_ids: Iterable[str]) -> None:
        self._sink = exchange.subscribe()
        self._firm_ids = set(firm_ids)
        self._lock = threading.Lock()

        self.acks: Dict[str, List[OrderAck]] = {f: [] for f in self._firm_ids}
        self.fills: Dict[str, List[Execution]] = {f: [] for f in self._firm_ids}
        self.cancels: Dict[str, List[CancelAck]] = {f: [] for f in self._firm_ids}
        self.rejects: Dict[str, List[object]] = {f: [] for f in self._firm_ids}
        self.tape: List[TradePrint] = []

        self._running = threading.Event()
        self._thread: Optional[threading.Thread] = None

    # ----------------------------------------------------------- lifecycle

    def start(self) -> None:
        if self._thread is not None:
            return
        self._running.set()
        self._thread = threading.Thread(
            target=self._run,
            name="DropPort",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        if self._thread is None:
            return
        self._running.clear()
        self._sink.put(None)
        self._thread.join(timeout=2.0)
        self._thread = None

    def __enter__(self) -> "DropPort":
        self.start()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()

    # ----------------------------------------------------------- background

    def _run(self) -> None:
        while self._running.is_set():
            msg = self._sink.get()
            try:
                if msg is None:
                    return
                self._handle(msg)
            finally:
                self._sink.task_done()

    def _handle(self, msg) -> None:
        with self._lock:
            if isinstance(msg, TradePrint):
                self.tape.append(msg)
                return
            firm_id = getattr(msg, "firm_id", None)
            if firm_id not in self._firm_ids:
                return
            if isinstance(msg, OrderAck):
                self.acks.setdefault(firm_id, []).append(msg)
            elif isinstance(msg, Execution):
                self.fills.setdefault(firm_id, []).append(msg)
            elif isinstance(msg, CancelAck):
                self.cancels.setdefault(firm_id, []).append(msg)
            elif isinstance(msg, (CancelReject, OrderReject)):
                self.rejects.setdefault(firm_id, []).append(msg)

    # ---------------------------------------------------------------- views

    def wait_for(self, predicate, timeout: float = 2.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self._lock:
                if predicate(self):
                    return True
            time.sleep(0.005)
        return False

    def positions(self) -> Dict[str, Dict[str, int]]:
        out: Dict[str, Dict[str, int]] = {f: {} for f in self._firm_ids}
        with self._lock:
            for firm_id, fills in self.fills.items():
                book = out.setdefault(firm_id, {})
                for fill in fills:
                    delta = fill.quantity if fill.side is Side.BID else -fill.quantity
                    book[fill.symbol] = book.get(fill.symbol, 0) + delta
        return out
