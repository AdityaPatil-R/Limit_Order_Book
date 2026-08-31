"""In-process multicast bus used by the exchange components."""

import queue
import threading
from typing import Any, List


class MulticastBus:
    """Fan-out queue registry for pub/sub style message delivery."""

    def __init__(self) -> None:
        self._subscribers: List["queue.Queue[Any]"] = []
        self._lock = threading.Lock()

    def subscribe(self) -> "queue.Queue[Any]":
        sink: "queue.Queue[Any]" = queue.Queue()
        with self._lock:
            self._subscribers.append(sink)

        return sink

    def publish(self, msg: Any) -> None:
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
