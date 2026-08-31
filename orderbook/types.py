"""Core enums and well-known publisher ids."""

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
    GTT = "GTT"

    def __str__(self) -> str:
        return self.value


# Any other publisher_id is a client port id.
PUBLISHER_ENGINE = "ME"
PUBLISHER_PASSIVE = "ME_PASSIVE"
