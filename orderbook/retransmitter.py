"""Retransmitter.

From the talk:

    we add to that a series of retransmitters. And these are just
    servers whose sole job is to record the messages that have been
    seen. And if they missed the message identified by some sequence
    number on the message, they ask each other. And if neither of
    them has it, they can ask the Matching Engine, who does keep an
    in memory copy of the messages that he's generated.

The retransmitter subscribes to the multicast bus and keeps every
engine-published message indexed by global_sequence. Any application
can then ask :meth:`replay` to be brought back to current state from
a known sequence number — which is what makes the
*"shoot the application in the head and rebuild it"* property of
state-machine replication work in practice.

We run multiple instances by default. Subscribers picking which one
to ask is left to them; here we just expose each as an independent
recorder.
"""

import queue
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
                # We record everything the engine put on the wire so
                # late-joining subscribers (or a recovering passive
                # engine) can replay it. We could record port-published
                # transactions too — the talk's retransmitter does —
                # but the engine's outbound stream is the canonical
                # state-machine input for downstream applications.
                if not is_engine_originated(msg):
                    continue
                with self._lock:
                    self._log.append(msg)
                    if msg.global_sequence is not None:
                        self._by_seq[msg.global_sequence] = msg
            finally:
                self._sink.task_done()

    # ---------------------------------------------------------------- query

    def replay(self, from_seq: int = 1) -> List[Any]:
        """Return every recorded message with global_sequence >= from_seq.

        The list is a snapshot at the moment of the call; messages
        recorded after that won't appear.
        """
        with self._lock:
            return [m for m in self._log if (m.global_sequence or 0) >= from_seq]

    def lookup(self, seq: int) -> Optional[Any]:
        with self._lock:
            return self._by_seq.get(seq)

    def __len__(self) -> int:
        with self._lock:
            return len(self._log)
