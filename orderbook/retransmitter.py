"""Subscriber that records engine messages for replay."""

import threading
from typing import Any, Dict, List, Optional

from .messages import is_engine_originated


class Retransmitter:
    def __init__(self, bus, identity: str = "RX") -> None:
        self.identity = identity
        self._sink = bus.subscribe()
        self._log: List[Any] = []
        self._by_seq: Dict[int, Any] = {}
        self._lock = threading.Lock()
        self._running = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if self._thread is not None:
            return
        self._running.set()
        self._thread = threading.Thread(
            target=self._run, name=f"Retransmitter[{self.identity}]", daemon=True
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
                if not is_engine_originated(msg):
                    continue
                with self._lock:
                    self._log.append(msg)
                    if msg.global_sequence is not None:
                        self._by_seq[msg.global_sequence] = msg
            finally:
                self._sink.task_done()

    def replay(self, from_seq: int = 1) -> List[Any]:
        """Return a snapshot of recorded messages from ``from_seq`` onward."""
        with self._lock:
            return [m for m in self._log if (m.global_sequence or 0) >= from_seq]

    def lookup(self, seq: int) -> Optional[Any]:
        with self._lock:
            return self._by_seq.get(seq)

    def __len__(self) -> int:
        with self._lock:
            return len(self._log)
