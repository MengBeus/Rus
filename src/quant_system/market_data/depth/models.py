"""Immutable normalized values for Binance depth updates."""

from __future__ import annotations

from dataclasses import dataclass

from quant_system.domain import EventMetadata, PriceTicks, QtyLots, UnixMillis


@dataclass(frozen=True, slots=True)
class DepthUpdateId:
    """An order-book update identifier from a Binance depth event."""

    value: int

    def __post_init__(self) -> None:
        if type(self.value) is not int or self.value < 0:
            raise ValueError("DepthUpdateId.value must be a non-negative integer")


@dataclass(frozen=True, slots=True)
class DepthLevel:
    """One absolute price level; zero quantity means remove the level."""

    price: PriceTicks
    quantity: QtyLots

    def __post_init__(self) -> None:
        if not isinstance(self.price, PriceTicks):
            raise TypeError("price must be PriceTicks")
        if not isinstance(self.quantity, QtyLots):
            raise TypeError("quantity must be QtyLots")


@dataclass(frozen=True, slots=True)
class DepthUpdateEvent:
    """One normalized Binance incremental order-book update."""

    metadata: EventMetadata
    first_update_id: DepthUpdateId
    final_update_id: DepthUpdateId
    previous_final_update_id: DepthUpdateId
    symbol: str
    pair: str
    bids: tuple[DepthLevel, ...]
    asks: tuple[DepthLevel, ...]
    transaction_time: UnixMillis

    def __post_init__(self) -> None:
        if not isinstance(self.metadata, EventMetadata):
            raise TypeError("metadata must be EventMetadata")
        for name in ("first_update_id", "final_update_id", "previous_final_update_id"):
            if not isinstance(getattr(self, name), DepthUpdateId):
                raise TypeError(f"{name} must be DepthUpdateId")
        if self.first_update_id.value > self.final_update_id.value:
            raise ValueError("first_update_id must not exceed final_update_id")
        if not isinstance(self.symbol, str) or not self.symbol:
            raise TypeError("symbol must be a non-empty str")
        if not isinstance(self.pair, str) or not self.pair:
            raise TypeError("pair must be a non-empty str")
        if not isinstance(self.bids, tuple) or not all(
            isinstance(level, DepthLevel) for level in self.bids
        ):
            raise TypeError("bids must be a tuple of DepthLevel")
        if not isinstance(self.asks, tuple) or not all(
            isinstance(level, DepthLevel) for level in self.asks
        ):
            raise TypeError("asks must be a tuple of DepthLevel")
        if not isinstance(self.transaction_time, UnixMillis):
            raise TypeError("transaction_time must be UnixMillis")
