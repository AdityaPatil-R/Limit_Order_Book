"""Order and Trade records held inside the matching engine."""

from dataclasses import dataclass, field
from typing import Optional

from .prices import Price, normalize_price
from .types import OrderType, Side


@dataclass
class Order:
    # The engine's pre-allocated slab index; also the public order id.
    order_locate: int
    # Originator port (== topic). Used to address fills back.
    port_id: str
    firm_id: str
    client_order_id: str
    side: Side
    price: Price
    quantity: int
    symbol: str
    timestamp_ns: int
    order_type: OrderType = OrderType.LIMIT
    expires_at_ns: Optional[int] = None
    remaining_quantity: int = field(init=False)

    def __post_init__(self) -> None:
        self.price = normalize_price(self.price)
        if self.quantity <= 0:
            raise ValueError(f"order quantity must be positive (got {self.quantity})")
        if self.price <= 0:
            raise ValueError(f"order price must be positive (got {self.price})")
        self.remaining_quantity = self.quantity

    @property
    def filled_quantity(self) -> int:
        return self.quantity - self.remaining_quantity

    @property
    def is_filled(self) -> bool:
        return self.remaining_quantity == 0

    def fill(self, qty: int) -> None:
        if qty <= 0 or qty > self.remaining_quantity:
            raise ValueError(
                f"order {self.order_locate} cannot fill {qty} (remaining {self.remaining_quantity})"
            )
        self.remaining_quantity -= qty


@dataclass(frozen=True)
class Trade:
    """Internal trade tuple. Each port gets its own Execution message
    derived from this; the public TradePrint is the anonymized view.
    """

    trade_id: int
    symbol: str
    price: Price
    quantity: int
    timestamp_ns: int
    aggressor_locate: int
    resting_locate: int
    aggressor_port: str
    resting_port: str
    aggressor_firm: str
    resting_firm: str
    aggressor_side: Side
    # Remaining quantity on each side *after* this fill was applied.
    # Captured at fill time so a multi-level sweep reports the correct
    # running remainder on every Execution, not just the final one.
    aggressor_remaining: int
    resting_remaining: int
