"""Wire messages for the TechTalk-style multicast protocol.

Every message on the bus carries the same envelope:

* ``publisher_id`` — the box that put it on the wire. A port id for
  inbound transactions ("P1", "P2", ...). PUBLISHER_ENGINE for echoes,
  acks, executions, rejects produced by the primary Matching Engine.
* ``topic`` — the per-port topic the message belongs to. For port-
  authored messages this equals ``publisher_id``. For an execution
  the engine emits ONE message per affected topic, so a single trade
  shows up twice on the wire (once on each side's topic).
* ``topic_sequence`` — the next expected sequence number on the topic.
  Ports propose it. The engine validates; mismatches are dropped on
  the floor (the talk's "topic locking").
* ``global_sequence`` — the engine's total order. Filled by the engine
  when it accepts a transaction; ``None`` on a port-originated message
  in flight. Replay uses this.
* ``timestamp_ns`` — when the message was put on the wire.

For the actual business data, each concrete message class adds its
own fields underneath the envelope.

We model these as plain dataclasses rather than a hand-rolled binary
format — the talk emphasizes that the substance is the protocol, not
the wire encoding.
"""

from dataclasses import dataclass, field
from typing import List, Optional, Tuple

from .prices import Price
from .types import Side


# ----------------------- Inbound: port-published transactions -----------------------


@dataclass
class NewOrder:
    """Port proposes a new order. Engine validates and echoes."""

    # Envelope
    publisher_id: str
    topic: str
    topic_sequence: int
    timestamp_ns: int
    global_sequence: Optional[int] = None

    # Payload
    client_order_id: str = ""
    firm_id: str = ""
    symbol: str = ""
    side: Side = Side.BID
    price: Price = Price("0.00")
    quantity: int = 0
    # GTT: absolute time.time_ns() at which the Cancel Fairy should reap.
    expires_at_ns: Optional[int] = None


@dataclass
class Cancel:
    """Port asks to cancel a previously acknowledged order.

    The port sends the order's locate (the engine-assigned slab index
    from the ack). The engine looks it up in O(1).
    """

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
    """Combined cancel + new ("some cancel/replaces, which are a combination").

    Atomic from the engine's point of view. If the cancel fails (the
    order's gone) the new order is rejected as well; the engine never
    leaves the port in a half-applied state.
    """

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


# ----------------------- Outbound: engine-published events --------------------------


@dataclass
class OrderAck:
    """Engine acknowledges a new order. Includes the assigned locate."""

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
    # Carried so replicas (passive engine) can reconstruct the order's
    # GTT nature/expiry instead of assuming plain LIMIT.
    expires_at_ns: Optional[int] = None


@dataclass
class OrderReject:
    """Engine refuses a new order.

    Rejections are sequenced for the same reason cancel rejects are:
    ports and downstream replicas must advance their state machines
    from the canonical stream, even when the business action is "no".
    """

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
    """A trade fired by the engine. Published once per affected topic.

    Note: a single trade between port A's order and port B's order
    produces TWO Execution messages on the wire — one with
    topic=A, one with topic=B — because each topic gets its own
    sequence number space.
    """

    publisher_id: str
    topic: str
    topic_sequence: int
    timestamp_ns: int
    global_sequence: Optional[int] = None

    firm_id: str = ""
    order_locate: int = -1
    symbol: str = ""
    # Side of THIS port's order in the trade.
    side: Side = Side.BID
    price: Price = Price("0.00")
    quantity: int = 0
    remaining_quantity: int = 0
    is_aggressor: bool = False
    # Pairs this Execution with its counterparty's Execution.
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
    """Engine refuses a cancel — order isn't on the book.

    The talk explicitly calls out that cancel rejects ARE sequenced on
    the bus ("It's a good question. [...] Because of the protocol.
    Cancel rejects are sequenced."): subscribers need to see them to
    keep their state machines in sync.
    """

    publisher_id: str
    topic: str
    topic_sequence: int
    timestamp_ns: int
    global_sequence: Optional[int] = None

    client_order_id: str = ""
    firm_id: str = ""
    order_locate: int = -1
    reason: str = ""


# ----------------------- Public bus updates (anonymised) ----------------------------


@dataclass
class TradePrint:
    """Anonymized trade print for the public market-data view."""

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


# All concrete message classes (handy for isinstance() checks in subscribers).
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
    """True if ``msg`` was put on the wire by a port (vs. the engine)."""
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
