"""Official Binance SDK adapter for normalized depth snapshots."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol, cast

from binance_common.configuration import ConfigurationRestAPI
from binance_sdk_derivatives_trading_usds_futures.derivatives_trading_usds_futures import (
    DerivativesTradingUsdsFutures,
)

from quant_system.domain import EventMetadata, PriceTicks, QtyLots, UnixMillis
from quant_system.domain.errors import DomainError
from quant_system.market_data import BookTickerRules
from quant_system.market_data.depth import DepthLevel, DepthUpdateId

from .errors import DepthSnapshotPayloadError, DepthSnapshotTransportError
from .models import DepthSnapshot


@dataclass(frozen=True, slots=True)
class DepthSnapshotConfig:
    base_url: str = "https://fapi.binance.com"
    timeout_ms: int = 3_000
    retries: int = 3
    backoff_ms: int = 1_000
    limit: int = 1_000

    def __post_init__(self) -> None:
        if not isinstance(self.base_url, str) or not self.base_url.startswith("https://"):
            raise ValueError("base_url must be an HTTPS URL")
        for name in ("timeout_ms", "backoff_ms"):
            value = getattr(self, name)
            if type(value) is not int or value < 0 or (name == "timeout_ms" and value == 0):
                raise ValueError(f"{name} has an invalid value")
        if type(self.retries) is not int or self.retries < 0:
            raise ValueError("retries must be non-negative")
        if self.limit not in {5, 10, 20, 50, 100, 500, 1_000}:
            raise ValueError("limit is not supported by Binance order_book")


class DepthSnapshotProvider(Protocol):
    def fetch(self, symbol: str, limit: int) -> object: ...


class _BinanceSdkDepthProvider:
    def __init__(self, config: DepthSnapshotConfig) -> None:
        sdk_config = ConfigurationRestAPI(
            base_path=config.base_url,
            timeout=config.timeout_ms,
            retries=config.retries,
            backoff=config.backoff_ms,
        )
        self._client = DerivativesTradingUsdsFutures(config_rest_api=sdk_config)

    def fetch(self, symbol: str, limit: int) -> object:
        response = self._client.rest_api.order_book(symbol=symbol, limit=limit)
        return response.data().model_dump(by_alias=True)


def _mapping(value: object) -> Mapping[str, object]:
    if not isinstance(value, Mapping) or not all(isinstance(key, str) for key in value):
        raise DepthSnapshotPayloadError("snapshot must be an object with string keys")
    return cast(Mapping[str, object], value)


def _integer(value: object, *, name: str) -> int:
    if type(value) is not int or value < 0:
        raise DepthSnapshotPayloadError(f"{name} must be a non-negative integer")
    return value


def _levels(
    value: object,
    *,
    side: str,
    rules: BookTickerRules,
) -> tuple[DepthLevel, ...]:
    if not isinstance(value, list) or not value:
        raise DepthSnapshotPayloadError(f"{side} must be a non-empty list")
    levels: list[DepthLevel] = []
    prices: set[int] = set()
    for index, raw_level in enumerate(value):
        if not isinstance(raw_level, list | tuple) or len(raw_level) != 2:
            raise DepthSnapshotPayloadError(f"{side}[{index}] must contain price and quantity")
        price, quantity = raw_level
        if not isinstance(price, str) or not isinstance(quantity, str):
            raise DepthSnapshotPayloadError(f"{side}[{index}] values must be strings")
        try:
            level = DepthLevel(
                PriceTicks.from_decimal(price, rules.tick_size),
                QtyLots.from_decimal(quantity, rules.step_size),
            )
        except DomainError as exc:
            raise DepthSnapshotPayloadError(f"invalid {side}[{index}]: {exc}") from exc
        if level.quantity.value <= 0:
            raise DepthSnapshotPayloadError(f"{side}[{index}] quantity must be positive")
        if level.price.value in prices:
            raise DepthSnapshotPayloadError(f"{side} contains duplicate prices")
        prices.add(level.price.value)
        levels.append(level)
    return tuple(levels)


class DepthSnapshotLoader:
    """Load and normalize a Binance depth snapshot without blocking asyncio."""

    def __init__(
        self,
        config: DepthSnapshotConfig | None = None,
        *,
        provider: DepthSnapshotProvider | None = None,
    ) -> None:
        self._config = config or DepthSnapshotConfig()
        self._provider = provider or _BinanceSdkDepthProvider(self._config)

    async def load(self, symbol: str, rules: BookTickerRules) -> DepthSnapshot:
        if not isinstance(symbol, str) or not symbol.strip():
            raise ValueError("symbol must be a non-empty string")
        normalized_symbol = symbol.strip().upper()
        try:
            payload = await asyncio.to_thread(
                self._provider.fetch, normalized_symbol, self._config.limit
            )
        except Exception as exc:
            raise DepthSnapshotTransportError(
                f"failed to fetch depth snapshot: {type(exc).__name__}"
            ) from exc
        root = _mapping(payload)
        event_time = _integer(root.get("E"), name="E")
        transaction_time = _integer(root.get("T"), name="T")
        bids = _levels(root.get("bids"), side="bids", rules=rules)
        asks = _levels(root.get("asks"), side="asks", rules=rules)
        metadata = EventMetadata.create(
            source="binance.usdm.depth_snapshot",
            exchange_time=UnixMillis(event_time),
        )
        try:
            return DepthSnapshot(
                metadata=metadata,
                symbol=normalized_symbol,
                last_update_id=DepthUpdateId(
                    _integer(root.get("lastUpdateId"), name="lastUpdateId")
                ),
                bids=bids,
                asks=asks,
                transaction_time=UnixMillis(transaction_time),
            )
        except (TypeError, ValueError) as exc:
            raise DepthSnapshotPayloadError(str(exc)) from exc
