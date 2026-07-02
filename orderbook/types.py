"""Core enumerations.

The TechTalk only ever discusses a generic "place a new order" plus the
Cancel Fairy concept (orders with a future cancel time). We keep the
universe of order types tight to match that scope:

* LIMIT — the default. The JST primer's worked examples are all limit
  orders.
* GTT   — Good-Till-Time. The Cancel Fairy is described almost entirely
  in terms of this behavior: "I'd like this canceled in two minutes."

That's it. IOC/FOK/MARKET are real-world exchange types but the talk
does not enumerate them, so they're left out.
"""

from enum import Enum


class Side(Enum):
    BID = "BID"
    ASK = "ASK"

    @property
    def opposite(self) -> "Side":
        return Side.ASK if self is Side.BID else Side.BID

    def __str__(self) -> str:
        return self.value


class OrderType(Enum):
    LIMIT = "LIMIT"
    GTT = "GTT"  # limit with an absolute expiration; reaped by the Cancel Fairy

    def __str__(self) -> str:
        return self.value


# Identifiers used in the publisher_id field. Any other string is a
# port id (matches the topic). These two are the well-known authorities.
PUBLISHER_ENGINE = "ME"
PUBLISHER_PASSIVE = "ME_PASSIVE"
