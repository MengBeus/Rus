"""Immutable public values for synchronized local order books."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from quant_system.domain import EventMetadata, PriceTicks, UnixMillis
from quant_system.market_data.depth import DepthLevel, DepthUpdateId


class OrderBookStatus(StrEnum):
    SYNCING = "syncing"
    READY = "ready"
    INVALID = "invalid"


@dataclass(frozen=True, slots=True)
class TickDistance:
    """A non-negative distance between two prices in exchange ticks."""

    value: int

    def __post_init__(self) -> None:
        if type(self.value) is not int or self.value < 0:
            raise ValueError("TickDistance.value must be a non-negative integer")


@dataclass(frozen=True, slots=True)
class OrderBookImbalance:
    """Exact top-level quantity totals and their signed ratio components."""

    bid_lots: int
    ask_lots: int
    signed_numerator: int
    denominator: int

    def __post_init__(self) -> None:
        if type(self.bid_lots) is not int or self.bid_lots < 0:
            raise ValueError("bid_lots must be a non-negative integer")
        if type(self.ask_lots) is not int or self.ask_lots < 0:
            raise ValueError("ask_lots must be a non-negative integer")
        if self.signed_numerator != self.bid_lots - self.ask_lots:
            raise ValueError("signed_numerator must equal bid_lots - ask_lots")
        if self.denominator != self.bid_lots + self.ask_lots:
            raise ValueError("denominator must equal bid_lots + ask_lots")

    @classmethod
    def from_totals(cls, bid_lots: int, ask_lots: int) -> OrderBookImbalance:
        return cls(
            bid_lots=bid_lots,
            ask_lots=ask_lots,
            signed_numerator=bid_lots - ask_lots,
            denominator=bid_lots + ask_lots,
        )


@dataclass(frozen=True, slots=True)
class DepthSnapshot:
    """A normalized Binance REST order-book snapshot."""

    metadata: EventMetadata
    symbol: str
    last_update_id: DepthUpdateId
    bids: tuple[DepthLevel, ...]
    asks: tuple[DepthLevel, ...]
    transaction_time: UnixMillis

    def __post_init__(self) -> None:
        if not isinstance(self.metadata, EventMetadata):
            raise TypeError("metadata must be EventMetadata")
        if not isinstance(self.symbol, str) or not self.symbol:
            raise TypeError("symbol must be a non-empty str")
        if not isinstance(self.last_update_id, DepthUpdateId):
            raise TypeError("last_update_id must be DepthUpdateId")
        for name, levels in (("bids", self.bids), ("asks", self.asks)):
            if not isinstance(levels, tuple) or not levels:
                raise ValueError(f"{name} must be a non-empty tuple")
            if not all(isinstance(level, DepthLevel) for level in levels):
                raise TypeError(f"{name} must contain DepthLevel values")
            if any(level.quantity.value <= 0 for level in levels):
                raise ValueError(f"{name} snapshot quantities must be positive")
            prices = [level.price.value for level in levels]
            if len(prices) != len(set(prices)):
                raise ValueError(f"{name} must not contain duplicate prices")
        if not isinstance(self.transaction_time, UnixMillis):
            raise TypeError("transaction_time must be UnixMillis")
        if max(level.price.value for level in self.bids) > min(
            level.price.value for level in self.asks
        ):
            raise ValueError("snapshot book must not be crossed")


@dataclass(frozen=True, slots=True)
class OrderBookSnapshot:
    """A strategy-safe immutable top-of-book view."""

    metadata: EventMetadata
    status: OrderBookStatus
    symbol: str
    last_update_id: DepthUpdateId
    bids: tuple[DepthLevel, ...]
    asks: tuple[DepthLevel, ...]
    best_bid: PriceTicks
    best_ask: PriceTicks
    spread: TickDistance
    imbalance: OrderBookImbalance

    def __post_init__(self) -> None:
        if not isinstance(self.metadata, EventMetadata):
            raise TypeError("metadata must be EventMetadata")
        if self.status is not OrderBookStatus.READY:
            raise ValueError("published OrderBookSnapshot status must be READY")
        if not isinstance(self.symbol, str) or not self.symbol:
            raise TypeError("symbol must be a non-empty str")
        if not isinstance(self.last_update_id, DepthUpdateId):
            raise TypeError("last_update_id must be DepthUpdateId")
        if not self.bids or not self.asks:
            raise ValueError("published snapshot must contain both sides")
        if self.best_bid != self.bids[0].price or self.best_ask != self.asks[0].price:
            raise ValueError("best prices must match the first published levels")
        if self.spread.value != self.best_ask.value - self.best_bid.value:
            raise ValueError("spread must equal best_ask - best_bid")
        if not isinstance(self.imbalance, OrderBookImbalance):
            raise TypeError("imbalance must be OrderBookImbalance")
