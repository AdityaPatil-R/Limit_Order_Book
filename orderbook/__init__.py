"""Pure-Python limit order book / matching engine.

Public API mirrors the conceptual pieces of an electronic exchange:

    Exchange          -- the venue. Owns the matching engine and pub/sub bus.
    MatchingEngine    -- single-threaded deterministic matcher.
    OrderBook         -- per-symbol price/time priority book.
    QuantFirm         -- participant client (sends batched new/cancel,
                         receives ack/fill/cancel/reject).
    MarketDataFeed    -- external subscriber that maintains a top-of-book
                         view from the engine's multicast stream.

The architecture follows the design described in the JX talk
(see TechTalk.txt): a single matching engine is the sole writer of state,
clients connect through "ports" that sequence and batch transactions, and
all downstream consumers (firms, drop ports, market data) receive an
identical multicast stream of outbound messages.
"""

from .types import Side, OrderType
from .order import Order, Trade
from .messages import (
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
from .book import OrderBook
from .engine import MatchingEngine
from .exchange import Exchange
from .firm import QuantFirm
from .market_data import MarketDataFeed
from .drop_port import DropPort

__all__ = [
    "Side",
    "OrderType",
    "Order",
    "Trade",
    "NewOrder",
    "Cancel",
    "CancelReplace",
    "OrderAck",
    "OrderReject",
    "Execution",
    "CancelAck",
    "CancelReject",
    "TradePrint",
    "BookUpdate",
    "OrderBook",
    "MatchingEngine",
    "Exchange",
    "QuantFirm",
    "MarketDataFeed",
    "DropPort",
]
