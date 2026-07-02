"""In-process emulation of the multicast bus.

The TechTalk's design has every component on one logical multicast
group: ports publish transactions, the matching engine subscribes
and re-publishes echoes/acks/executions, and a fleet of downstream
applications (market data feed, trade reporter, drop ports,
retransmitters, passive matching engine) all subscribe in parallel.

We model that with a fan-out registry of ``queue.Queue`` sinks. Each
``publish(msg)`` deposits the SAME object reference on every
registered sink. Because the engine is single-threaded and never
mutates an outbound message after publishing, sharing the reference
is safe and lets us approximate the "every subscriber sees the same
bytes simultaneously" property of real multicast.

UDP unreliability isn't modeled — queues are reliable. The
:class:`Retransmitter` is still useful: it lets a subscriber that
arrives late, restarts after a crash, or just wants to verify its
state ask "give me everything from global_sequence=N onward".
"""

import queue
import threading
from typing import Any, List


class MulticastBus:
    def __init__(self) -> None:
        self._subscribers: List["queue.Queue[Any]"] = []
        self._lock = threading.Lock()

    def subscribe(self) -> "queue.Queue[Any]":
        sink: "queue.Queue[Any]" = queue.Queue()
        with self._lock:
            self._subscribers.append(sink)
        return sink

    def publish(self, msg: Any) -> None:
        # Snapshot under the lock so a new subscriber added during
        # publish doesn't miss this message and doesn't see it twice.
        with self._lock:
            sinks = list(self._subscribers)
        for sink in sinks:
            sink.put(msg)

    def shutdown(self) -> None:
        with self._lock:
            sinks = list(self._subscribers)
            self._subscribers.clear()
        for sink in sinks:
            sink.put(None)
