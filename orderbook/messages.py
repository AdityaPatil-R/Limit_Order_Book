"""Messages passed around the in-process exchange.

The first fields on each dataclass are the shared envelope used by the
ports, matching engine, and subscribers. The payload fields come after
that. I kept these as dataclasses because this project is about the
protocol and matching behavior, not a custom binary codec.
"""

from dataclasses import dataclass, field
from typing import List, Optional, Tuple

from .prices import Price
from .types import Side


# Inbound messages: client ports publish these to the engine.


@dataclass
class NewOrder:
    """A client port is asking the engine to place an order."""

    publisher_id: str
    topic: str
    topic_sequence: int
    timestamp_ns: int
    global_sequence: Optional[int] = None

    client_order_id: str = ""
    firm_id: str = ""
    symbol: str = ""
    side: Side = Side.BID
    price: Price = Price("0.00")
    quantity: int = 0
    # Absolute time.time_ns() deadline for a GTT order.
    expires_at_ns: Optional[int] = None


@dataclass
class Cancel:
    """Cancel a previously acknowledged order by locate."""

    publisher_id: str
    topic: str
    topic_sequence: int
    timestamp_ns: int
    global_sequence: Optional[int] = None

    client_order_id: str = ""
    firm_id: str = ""
    order_locate: int = -1


@dataclass
class CancelReplace:
    """Cancel one order and place a replacement as one transaction."""

    publisher_id: str
    topic: str
    topic_sequence: int
    timestamp_ns: int
    global_sequence: Optional[int] = None

    client_order_id: str = ""
    firm_id: str = ""
    cancel_locate: int = -1
    symbol: str = ""
    side: Side = Side.BID
    price: Price = Price("0.00")
    quantity: int = 0


# Outbound messages: the engine publishes these after sequencing work.


@dataclass
class OrderAck:
    """A new order was accepted and assigned an engine locate."""

    publisher_id: str
    topic: str
    topic_sequence: int
    timestamp_ns: int
    global_sequence: Optional[int] = None

    client_order_id: str = ""
    firm_id: str = ""
    order_locate: int = -1
    symbol: str = ""
    side: Side = Side.BID
    price: Price = Price("0.00")
    quantity: int = 0
    # Replicas need this to rebuild GTT orders correctly.
    expires_at_ns: Optional[int] = None


@dataclass
class OrderReject:
    """A new order was rejected after it reached the engine."""

    publisher_id: str
    topic: str
    topic_sequence: int
    timestamp_ns: int
    global_sequence: Optional[int] = None

    client_order_id: str = ""
    firm_id: str = ""
    symbol: str = ""
    reason: str = ""


@dataclass
class Execution:
    """Fill notice for one side of a trade."""

    publisher_id: str
    topic: str
    topic_sequence: int
    timestamp_ns: int
    global_sequence: Optional[int] = None

    firm_id: str = ""
    order_locate: int = -1
    symbol: str = ""
    # Side of this port's order in the trade.
    side: Side = Side.BID
    price: Price = Price("0.00")
    quantity: int = 0
    remaining_quantity: int = 0
    is_aggressor: bool = False
    # Pairs this fill with the counterparty fill.
    trade_id: int = -1


@dataclass
class CancelAck:
    publisher_id: str
    topic: str
    topic_sequence: int
    timestamp_ns: int
    global_sequence: Optional[int] = None

    client_order_id: str = ""
    firm_id: str = ""
    order_locate: int = -1


@dataclass
class CancelReject:
    """A cancel reached the engine but could not be applied."""

    publisher_id: str
    topic: str
    topic_sequence: int
    timestamp_ns: int
    global_sequence: Optional[int] = None

    client_order_id: str = ""
    firm_id: str = ""
    order_locate: int = -1
    reason: str = ""


# Public market-data updates.


@dataclass
class TradePrint:
    """Anonymized trade print for the public tape."""

    publisher_id: str
    topic: str
    topic_sequence: int
    timestamp_ns: int
    global_sequence: Optional[int] = None

    symbol: str = ""
    price: Price = Price("0.00")
    quantity: int = 0
    aggressor_side: Side = Side.BID
    trade_id: int = -1


@dataclass
class BookUpdate:
    publisher_id: str
    topic: str
    topic_sequence: int
    timestamp_ns: int
    global_sequence: Optional[int] = None

    symbol: str = ""
    bids: List[Tuple[Price, int]] = field(default_factory=list)
    asks: List[Tuple[Price, int]] = field(default_factory=list)


# Handy for isinstance checks in subscribers.
WireMessage = (
    NewOrder,
    Cancel,
    CancelReplace,
    OrderAck,
    OrderReject,
    Execution,
    CancelAck,
    CancelReject,
    TradePrint,
    BookUpdate,
)


def is_port_originated(msg) -> bool:
    """True when a message came from a client port."""
    return isinstance(msg, (NewOrder, Cancel, CancelReplace))


def is_engine_originated(msg) -> bool:
    return isinstance(
        msg,
        (
            OrderAck,
            OrderReject,
            Execution,
            CancelAck,
            CancelReject,
            TradePrint,
            BookUpdate,
        ),
    )
