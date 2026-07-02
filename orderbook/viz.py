"""Command-line rendering of the order book.

Two view layouts are supported, both lifted directly from the
reference materials:

* :func:`render_two_column` — the layout used throughout
  ``JaneStreetTDOE.txt``: bid quantity / bid price | ask price / ask
  quantity. Best-priced level at the top, less-aggressive levels
  below. Reads left-to-right like a tape.

* :func:`render_ladder` — the layout from ``TechTalk.txt``
  ("ladder view") where every visible price has its own row and bids
  / asks share the centre column. Sales sit above bids; the touch
  (best bid / best ask) is the natural visual break in the middle.

The plain :func:`render_tape` prints the last N trade prints.

:class:`LiveBookView` ties them together: it subscribes to the
multicast bus, snapshots the engine each frame, clears the terminal
with ANSI escape codes, and redraws. It is meant for the
``live.py`` demo, but you can equally well plug it into any
``Exchange`` instance.

Everything in this module is read-only on the engine and avoids the
matching path entirely.
"""

import shutil
import sys
import threading
import time
from typing import Iterable, List, Optional, Sequence, Tuple

from .exchange import Exchange
from .messages import TradePrint
from .prices import Price
from .types import Side


# ---- ANSI helpers --------------------------------------------------------

_RESET = "\033[0m"
_BOLD = "\033[1m"
_DIM = "\033[2m"
_GREEN = "\033[32m"
_RED = "\033[31m"
_CYAN = "\033[36m"
_YELLOW = "\033[33m"
_CLEAR = "\033[2J\033[H"
_HIDE_CURSOR = "\033[?25l"
_SHOW_CURSOR = "\033[?25h"


def _color(text: str, code: str, enabled: bool = True) -> str:
    if not enabled:
        return text
    return f"{code}{text}{_RESET}"


# ---- Static renderers ----------------------------------------------------


def render_two_column(
    symbol: str,
    bids: Sequence[Tuple[Price, int]],
    asks: Sequence[Tuple[Price, int]],
    levels: int = 10,
    color: bool = True,
) -> str:
    """Render the book in the Jane Street primer two-column layout.

    Bids best-first descending, asks best-first ascending. Rows are
    aligned so reading downwards walks away from the touch on both
    sides simultaneously.
    """
    bids = list(bids)[:levels]
    asks = list(asks)[:levels]
    rows = max(len(bids), len(asks), 1)

    header = (
        f"{_BOLD if color else ''}"
        f"{'Bid Qty':>10} | {'Bid Price':>10} || {'Ask Price':<10} | {'Ask Qty':<10}"
        f"{_RESET if color else ''}"
    )
    sep = "-" * len(header.replace(_BOLD, "").replace(_RESET, ""))
    title = _color(f"{symbol} — limit order book", _CYAN + _BOLD, color)
    out = [title, header, sep]

    for i in range(rows):
        b = bids[i] if i < len(bids) else None
        a = asks[i] if i < len(asks) else None
        bid_qty = f"{b[1]:>10}" if b else " " * 10
        bid_px = f"${b[0]:>9,.2f}" if b else " " * 10
        ask_px = f"${a[0]:<9,.2f}" if a else " " * 10
        ask_qty = f"{a[1]:<10}" if a else " " * 10
        bid_qty = _color(bid_qty, _GREEN, color)
        bid_px = _color(bid_px, _GREEN, color)
        ask_px = _color(ask_px, _RED, color)
        ask_qty = _color(ask_qty, _RED, color)
        out.append(f"{bid_qty} | {bid_px} || {ask_px} | {ask_qty}")

    bbo = _format_touch(bids, asks, color)
    out.append(bbo)
    return "\n".join(out)


def render_ladder(
    symbol: str,
    bids: Sequence[Tuple[Price, int]],
    asks: Sequence[Tuple[Price, int]],
    levels: int = 10,
    color: bool = True,
) -> str:
    """Render the JX-talk ladder view.

    One row per price. Asks above the touch, bids below. Each side's
    quantity sits on its column; the centre column is the price.
    Quantity bar widths give an at-a-glance sense of depth.
    """
    bids = list(bids)[:levels]
    asks = list(asks)[:levels]
    max_qty = max(
        (q for _, q in bids), default=0
    ) or 1
    max_qty = max(max_qty, max((q for _, q in asks), default=0) or 1)
    bar_width = 14

    def _bar(q: int) -> str:
        if q <= 0:
            return ""
        n = max(1, int(round((q / max_qty) * bar_width)))
        return "█" * n

    title = _color(f"{symbol} — ladder view", _CYAN + _BOLD, color)
    header = (
        f"{_BOLD if color else ''}"
        f"{'Ask Qty':>14}  {'Price':^10}  {'Bid Qty':<14}"
        f"{_RESET if color else ''}"
    )
    sep = "-" * 46
    out = [title, header, sep]

    # Asks: best first (closest to touch); show worst-on-top by reversing.
    for price, qty in reversed(asks):
        bar = _bar(qty)
        left = f"{bar} {qty}".rjust(bar_width)
        out.append(
            f"{_color(left, _RED, color):>14}  "
            f"{_color(f'{price:,.2f}', _RED, color):^10}  "
            f"{'':<14}"
        )
    out.append(_format_touch(bids, asks, color))
    for price, qty in bids:
        bar = _bar(qty)
        right = f"{qty} {bar}".ljust(bar_width)
        out.append(
            f"{'':>14}  "
            f"{_color(f'{price:,.2f}', _GREEN, color):^10}  "
            f"{_color(right, _GREEN, color):<14}"
        )
    return "\n".join(out)


def _format_touch(
    bids: Sequence[Tuple[Price, int]],
    asks: Sequence[Tuple[Price, int]],
    color: bool = True,
) -> str:
    bb = bids[0] if bids else None
    ba = asks[0] if asks else None
    bb_s = f"{bb[1]} @ ${bb[0]:,.2f}" if bb else "—"
    ba_s = f"{ba[1]} @ ${ba[0]:,.2f}" if ba else "—"
    spread = "—"
    if bb and ba:
        spread = f"${ba[0] - bb[0]:,.2f}"
    return _color(f"  BBO: {bb_s}  /  {ba_s}   (spread {spread})", _YELLOW, color)


def render_tape(
    prints: Iterable[TradePrint],
    n: int = 10,
    color: bool = True,
) -> str:
    prints = list(prints)
    recent = prints[-n:]
    title = _color("recent trades", _CYAN + _BOLD, color)
    if not recent:
        return f"{title}\n  (no trades yet)"
    rows = [title, "  seq    side  symbol   qty   price"]
    for p in recent:
        side = "BUY " if p.aggressor_side is Side.BID else "SELL"
        sc = _GREEN if p.aggressor_side is Side.BID else _RED
        rows.append(
            f"  {(p.global_sequence or 0):<5}  {_color(side, sc, color)}  "
            f"{p.symbol:<6}  {p.quantity:>4}   ${p.price:>7,.2f}"
        )
    return "\n".join(rows)


# ---- Live view -----------------------------------------------------------


class LiveBookView:
    """A redraw-in-place view of one or more symbols.

    Subscribes to the exchange's multicast bus, keeps a rolling
    trade-print buffer, and repaints the terminal every
    ``frame_interval`` seconds with the latest top-of-book and tape.
    """

    def __init__(
        self,
        exchange: Exchange,
        symbols: Sequence[str],
        layout: str = "two-column",  # or "ladder"
        levels: int = 8,
        frame_interval: float = 0.1,
        tape_size: int = 12,
        color: Optional[bool] = None,
        stream=None,
    ) -> None:
        if layout not in ("two-column", "ladder"):
            raise ValueError(f"unknown layout: {layout!r}")
        self._exchange = exchange
        self._symbols = list(symbols)
        self._layout = layout
        self._levels = levels
        self._frame_interval = frame_interval
        self._sink = exchange.subscribe()
        self._tape: List[TradePrint] = []
        self._tape_size = tape_size
        self._stream = stream or sys.stdout
        self._color = (
            color if color is not None else self._stream.isatty()
        )
        self._running = threading.Event()
        self._reader: Optional[threading.Thread] = None
        self._painter: Optional[threading.Thread] = None

    # ---------------------------------------------------------- lifecycle

    def start(self) -> None:
        if self._reader is not None:
            return
        self._running.set()
        self._reader = threading.Thread(
            target=self._read_loop, name="LiveBookView-reader", daemon=True
        )
        self._painter = threading.Thread(
            target=self._paint_loop, name="LiveBookView-painter", daemon=True
        )
        self._reader.start()
        self._painter.start()
        if self._color:
            self._stream.write(_HIDE_CURSOR)
            self._stream.flush()

    def stop(self) -> None:
        if self._reader is None:
            return
        self._running.clear()
        self._sink.put(None)
        self._reader.join(timeout=2.0)
        self._painter.join(timeout=2.0)
        self._reader = None
        self._painter = None
        if self._color:
            self._stream.write(_SHOW_CURSOR)
            self._stream.flush()

    def __enter__(self) -> "LiveBookView":
        self.start()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()

    # -------------------------------------------------------------- internal

    def _read_loop(self) -> None:
        while self._running.is_set():
            msg = self._sink.get()
            try:
                if msg is None:
                    return
                if isinstance(msg, TradePrint):
                    self._tape.append(msg)
                    if len(self._tape) > self._tape_size * 4:
                        del self._tape[: self._tape_size]
            finally:
                self._sink.task_done()

    def _paint_loop(self) -> None:
        while self._running.is_set():
            self._render_frame()
            time.sleep(self._frame_interval)

    def _render_frame(self) -> None:
        cols, _ = shutil.get_terminal_size((80, 24))
        out = []
        if self._color:
            out.append(_CLEAR)
        else:
            out.append("\n" * 2)
        ts = time.strftime("%H:%M:%S")
        title = _color(
            f"  JXPY ▸ {self._exchange.name} ▸ {ts}  (Ctrl-C to exit)",
            _BOLD,
            self._color,
        )
        out.append(title)
        out.append("=" * min(cols, 64))
        for sym in self._symbols:
            bids, asks = self._exchange.snapshot(sym, depth=self._levels)
            if self._layout == "two-column":
                out.append(render_two_column(sym, bids, asks, self._levels, self._color))
            else:
                out.append(render_ladder(sym, bids, asks, self._levels, self._color))
            out.append("")
        sym_tape = [p for p in self._tape if p.symbol in self._symbols]
        out.append(render_tape(sym_tape, self._tape_size, self._color))
        try:
            self._stream.write("\n".join(out) + "\n")
            self._stream.flush()
        except (BrokenPipeError, ValueError):
            return
