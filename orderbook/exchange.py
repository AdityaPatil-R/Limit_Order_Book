"""Exchange facade.

Owns:

* a single :class:`MulticastBus`;
* the primary :class:`MatchingEngine`;
* the population of :class:`ClientPort`s, one per port id;
* the always-on auxiliary applications named in the talk:
  :class:`Retransmitter`, :class:`TradeReporter`, the racing
  :class:`CancelFairy`s, and the :class:`PassiveMatchingEngine`.

All of these are wired off the same bus. The talk's diagram shows
exactly this — a single multicast group with the matching engine and
every downstream box subscribed in parallel.
"""

import threading
from typing import Dict, List, Optional

from .bus import MulticastBus
from .cancel_fairy import CancelFairy
from .client_port import ClientPort
from .engine import MatchingEngine
from .passive_engine import PassiveMatchingEngine
from .retransmitter import Retransmitter
from .trade_reporter import TradeReporter
from .types import PUBLISHER_ENGINE, PUBLISHER_PASSIVE


class Exchange:
    def __init__(
        self,
        name: str = "JXPY",
        n_fairies: int = 2,
        n_retransmitters: int = 2,
        with_passive: bool = True,
        with_trade_reporter: bool = True,
        book_depth: int = 5,
    ) -> None:
        self.name = name
        self.bus = MulticastBus()
        self.engine = MatchingEngine(
            self.bus, identity=PUBLISHER_ENGINE, book_depth=book_depth
        )

        self._ports: Dict[str, ClientPort] = {}
        self._ports_lock = threading.Lock()

        # Auxiliary components — all hang off the bus, just like the
        # talk's diagram.
        self.retransmitters: List[Retransmitter] = [
            Retransmitter(self.bus, identity=f"RX{i}") for i in range(n_retransmitters)
        ]
        self.trade_reporter: Optional[TradeReporter] = (
            TradeReporter(self.bus) if with_trade_reporter else None
        )
        self.fairies: List[CancelFairy] = [
            CancelFairy(self.engine, self.get_port, identity=f"FAIRY{i}")
            for i in range(n_fairies)
        ]
        self.passive_engine: Optional[PassiveMatchingEngine] = (
            PassiveMatchingEngine(self.bus, identity=PUBLISHER_PASSIVE)
            if with_passive
            else None
        )

    # ----------------------------------------------------------- lifecycle

    def start(self) -> None:
        # Start subscribers BEFORE the primary so they don't miss any
        # of its outbound messages once port traffic begins.
        for rx in self.retransmitters:
            rx.start()
        if self.trade_reporter is not None:
            self.trade_reporter.start()
        if self.passive_engine is not None:
            self.passive_engine.start()
        self.engine.start()
        for fairy in self.fairies:
            fairy.start()

    def stop(self) -> None:
        for fairy in self.fairies:
            fairy.stop()
        with self._ports_lock:
            ports = list(self._ports.values())
        for port in ports:
            port.stop()
        self.engine.stop()
        if self.passive_engine is not None:
            self.passive_engine.stop()
        if self.trade_reporter is not None:
            self.trade_reporter.stop()
        for rx in self.retransmitters:
            rx.stop()

    def __enter__(self) -> "Exchange":
        self.start()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()

    # ----------------------------------------------------------- port mgmt

    def connect(self, port_id: str) -> ClientPort:
        with self._ports_lock:
            port = self._ports.get(port_id)
            if port is None:
                port = ClientPort(port_id, self.bus)
                port.start()
                self._ports[port_id] = port
            return port

    def get_port(self, port_id: str) -> Optional[ClientPort]:
        with self._ports_lock:
            return self._ports.get(port_id)

    # ------------------------------------------------------------- introspect

    def snapshot(self, symbol: str, depth: Optional[int] = None):
        return self.engine.snapshot(symbol, depth)

    def subscribe(self):
        """Generic multicast subscription for ad-hoc observers."""
        return self.bus.subscribe()

    def wait_idle(self, timeout: float = 5.0) -> None:
        """Block until the bus has drained.

        We do this by checking every subscriber's queue. The
        retransmitter / trade-reporter / passive-engine threads
        all use queue.task_done so they participate in the wait.
        Ports also expose ``wait_drained``.
        """
        import time as _time

        deadline = _time.monotonic() + timeout
        sinks = []
        with self._ports_lock:
            for port in self._ports.values():
                sinks.append(port._sink)  # noqa: SLF001
        sinks.append(self.engine._sink)  # noqa: SLF001
        for rx in self.retransmitters:
            sinks.append(rx._sink)  # noqa: SLF001
        if self.trade_reporter is not None:
            sinks.append(self.trade_reporter._sink)  # noqa: SLF001
        if self.passive_engine is not None:
            sinks.append(self.passive_engine._sink)  # noqa: SLF001
        while True:
            if all(s.unfinished_tasks == 0 for s in sinks):
                return
            if _time.monotonic() > deadline:
                raise TimeoutError("exchange did not reach steady state")
            _time.sleep(0.001)
