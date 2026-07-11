"""Normalized immutable values for Binance book-ticker events."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from quant_system.domain import EventMetadata, PriceTicks, QtyLots, UnixMillis


def _positive_decimal(value: object, *, name: str) -> Decimal:
    if not isinstance(value, Decimal) or not value.is_finite() or value <= 0:
        raise ValueError(f"{name} must be a positive finite Decimal")
    return value


@dataclass(frozen=True, slots=True)
class BookTickerRules:
    """Exchange-provided rules required to normalize one book-ticker stream."""

    symbol: str
    pair: str
    tick_size: Decimal
    step_size: Decimal
    symbol_type: int = 1

    def __post_init__(self) -> None:
        if not isinstance(self.symbol, str) or not self.symbol.strip():
            raise ValueError("symbol must be a non-empty string")
        if not isinstance(self.pair, str) or not self.pair.strip():
            raise ValueError("pair must be a non-empty string")
        object.__setattr__(self, "symbol", self.symbol.strip().upper())
        object.__setattr__(self, "pair", self.pair.strip().upper())
        _positive_decimal(self.tick_size, name="tick_size")
        _positive_decimal(self.step_size, name="step_size")
        if type(self.symbol_type) is not int or self.symbol_type <= 0:
            raise ValueError("symbol_type must be a positive integer")


@dataclass(frozen=True, slots=True)
class BookTickerUpdateId:
    """Binance order-book update identifier from field ``u``."""

    value: int

    def __post_init__(self) -> None:
        if type(self.value) is not int or self.value < 0:
            raise ValueError("BookTickerUpdateId.value must be a non-negative integer")


@dataclass(frozen=True, slots=True)
class BookTickerEvent:
    """Normalized best bid and ask for one instrument."""

    metadata: EventMetadata
    update_id: BookTickerUpdateId
    symbol: str
    pair: str
    bid_price: PriceTicks
    bid_quantity: QtyLots
    ask_price: PriceTicks
    ask_quantity: QtyLots
    transaction_time: UnixMillis

    def __post_init__(self) -> None:
        if not isinstance(self.metadata, EventMetadata):
            raise TypeError("metadata must be EventMetadata")
        if not isinstance(self.update_id, BookTickerUpdateId):
            raise TypeError("update_id must be BookTickerUpdateId")
        if not isinstance(self.symbol, str) or not self.symbol:
            raise TypeError("symbol must be a non-empty str")
        if not isinstance(self.pair, str) or not self.pair:
            raise TypeError("pair must be a non-empty str")
        if not isinstance(self.bid_price, PriceTicks):
            raise TypeError("bid_price must be PriceTicks")
        if not isinstance(self.bid_quantity, QtyLots):
            raise TypeError("bid_quantity must be QtyLots")
        if not isinstance(self.ask_price, PriceTicks):
            raise TypeError("ask_price must be PriceTicks")
        if not isinstance(self.ask_quantity, QtyLots):
            raise TypeError("ask_quantity must be QtyLots")
        if not isinstance(self.transaction_time, UnixMillis):
            raise TypeError("transaction_time must be UnixMillis")
