"""Cancel Fairy.

The talk's description, almost verbatim:

    [people would place an order and say,] "I'd like this canceled in
    two minutes." [...] The Matching Engine was like, "Ah, noise."
    You either want it canceled immediately, or sometime in the
    future. And if it was sometime in the future, he acknowledged it.
    And there was somebody who was observing those transactions, who
    would then send a cancel on his behalf two minutes later. And you
    would run three or four of those. One of them could crash, it
    wouldn't really be a problem. They would race with each other.
    It was what it was.

So:

* the engine has a side store of (deadline, locate, port_id) tuples
  added when GTT orders rest;
* a fleet of fairies, each a small thread, poll the engine for due
  entries. Whichever fairy pops an entry submits the cancel through
  the entry's owning port — exactly the way a normal client would.
  If two fairies somehow saw the same entry, only one would win the
  pop (the heap pop is under the engine's lock).
* the engine's per-topic sequence handles the rest: a fairy's
  late-arriving cancel for an order that has already filled gets a
  CancelReject like any other stale cancel.
"""

import threading
import time
from typing import Callable, Optional


class CancelFairy:
    def __init__(self,
                 engine,
                 get_port: Callable,
                 identity: str = "FAIRY",
                 poll_interval: float = 0.05) -> None:
        self._engine = engine
        self._get_port = get_port
        self.identity = identity
        self._poll_interval = poll_interval
        self._running = threading.Event()
        self._thread: Optional[threading.Thread] = None
        # Telemetry.
        self.canceled = 0

    def start(self) -> None:
        if self._thread is not None:
            return
        
        self._running.set()
        self._thread = threading.Thread(target=self._run, 
                                        name=f"CancelFairy[{self.identity}]", 
                                        daemon=True)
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
                    # Owning port has gone away. The engine still
                    # holds the order; submit the cancel through any
                    # available port — but the engine validates that
                    # the cancel comes from the owning port_id, so we
                    # genuinely can't cancel it without that port.
                    # In a real deployment the port would be brought
                    # back up via replay. Skip for now.
                    continue
                try:
                    port.send_cancel(firm_id=firm_id,
                                     client_order_id=f"{self.identity}-cxl-{locate}",
                                     order_locate=locate,
                                     timeout=0.5)
                    self.canceled += 1
                except Exception:
                    # Either the port had an in-flight transaction we
                    # couldn't displace, or the token was already used
                    # (another fairy beat us — the talk explicitly
                    # allows this race). Move on.
                    pass
                
            self._running.wait(timeout=self._poll_interval)
