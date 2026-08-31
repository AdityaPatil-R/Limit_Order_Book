"""Background worker that submits cancels for expired GTT orders."""

import threading
import time
from typing import Callable, Optional


class CancelFairy:
    def __init__(
        self,
        engine,
        get_port: Callable,
        identity: str = "FAIRY",
        poll_interval: float = 0.05,
    ) -> None:
        self._engine = engine
        self._get_port = get_port
        self.identity = identity
        self._poll_interval = poll_interval
        self._running = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self.canceled = 0

    def start(self) -> None:
        if self._thread is not None:
            return

        self._running.set()
        self._thread = threading.Thread(
            target=self._run,
            name=f"CancelFairy[{self.identity}]",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        if self._thread is None:
            return

        self._running.clear()
        self._thread.join(timeout=2.0)
        self._thread = None

    def _run(self) -> None:
        while self._running.is_set():
            due = self._engine.pop_due_gtts(time.time_ns())

            for _deadline, locate, _gtt_id, port_id, firm_id in due:
                port = self._get_port(port_id)

                if port is None:
                    continue
                try:
                    port.send_cancel(
                        firm_id=firm_id,
                        client_order_id=f"{self.identity}-cxl-{locate}",
                        order_locate=locate,
                        timeout=0.5,
                    )
                    self.canceled += 1
                except Exception:
                    pass

            self._running.wait(timeout=self._poll_interval)
