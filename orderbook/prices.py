"""Exact price normalization for the exchange protocol."""

from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Union


Price = Decimal
PriceInput = Union[Decimal, int, float, str]
TICK_SIZE = Decimal("0.01")


def normalize_price(price: PriceInput) -> Price:
    """Convert an input price to the canonical one-cent Decimal grid."""
    try:
        value = price if isinstance(price, Decimal) else Decimal(str(price))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"invalid price: {price!r}") from exc

    if not value.is_finite():
        raise ValueError(f"price must be finite (got {price!r})")
    return value.quantize(TICK_SIZE, rounding=ROUND_HALF_UP)


def price_to_ticks(price: PriceInput) -> int:
    """Map a price to its exact integer-cent level key."""
    return int(normalize_price(price) / TICK_SIZE)
