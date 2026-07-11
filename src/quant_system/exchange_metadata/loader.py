"""Binance SDK adapter and strict exchange-information parser."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from decimal import Decimal, InvalidOperation
from typing import Protocol, cast

from binance_common.configuration import ConfigurationRestAPI
from binance_sdk_derivatives_trading_usds_futures.derivatives_trading_usds_futures import (
    DerivativesTradingUsdsFutures,
)

from quant_system.market_data import BookTickerRules

from .config import ExchangeInfoConfig
from .errors import (
    ExchangeInfoPayloadError,
    ExchangeInfoTransportError,
    SymbolNotFoundError,
    SymbolNotTradableError,
)


class ExchangeInfoProvider(Protocol):
    """Synchronous boundary implemented by the Binance SDK adapter."""

    def fetch(self) -> object: ...


class _BinanceSdkProvider:
    def __init__(self, config: ExchangeInfoConfig) -> None:
        sdk_config = ConfigurationRestAPI(
            base_path=config.base_url,
            timeout=config.timeout_ms,
            retries=config.retries,
            backoff=config.backoff_ms,
        )
        self._client = DerivativesTradingUsdsFutures(config_rest_api=sdk_config)

    def fetch(self) -> object:
        response = self._client.rest_api.exchange_information()
        return response.data().model_dump(by_alias=True)


def _mapping(value: object, *, name: str) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        raise ExchangeInfoPayloadError(f"{name} must be an object")
    if not all(isinstance(key, str) for key in value):
        raise ExchangeInfoPayloadError(f"{name} keys must be strings")
    return cast(Mapping[str, object], value)


def _list(value: object, *, name: str) -> list[object]:
    if not isinstance(value, list):
        raise ExchangeInfoPayloadError(f"{name} must be a list")
    return cast(list[object], value)


def _string(value: object, *, name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ExchangeInfoPayloadError(f"{name} must be a non-empty string")
    return value


def _positive_decimal(value: object, *, name: str) -> Decimal:
    text = _string(value, name=name)
    try:
        result = Decimal(text)
    except InvalidOperation as exc:
        raise ExchangeInfoPayloadError(f"{name} must be a decimal string") from exc
    if not result.is_finite() or result <= 0:
        raise ExchangeInfoPayloadError(f"{name} must be a positive finite decimal")
    return result


def _unique_filter(
    filters: list[object],
    *,
    filter_type: str,
) -> Mapping[str, object]:
    matches: list[Mapping[str, object]] = []
    for index, value in enumerate(filters):
        item = _mapping(value, name=f"filters[{index}]")
        if item.get("filterType") == filter_type:
            matches.append(item)
    if len(matches) != 1:
        raise ExchangeInfoPayloadError(
            f"expected exactly one {filter_type} filter, found {len(matches)}"
        )
    return matches[0]


def _parse_book_ticker_rules(payload: object, symbol: str) -> BookTickerRules:
    root = _mapping(payload, name="exchangeInfo")
    symbols = _list(root.get("symbols"), name="symbols")
    matches: list[Mapping[str, object]] = []
    for index, value in enumerate(symbols):
        item = _mapping(value, name=f"symbols[{index}]")
        if item.get("symbol") == symbol:
            matches.append(item)

    if len(matches) != 1:
        raise SymbolNotFoundError(f"expected exactly one symbol {symbol}, found {len(matches)}")
    instrument = matches[0]
    if instrument.get("status") != "TRADING":
        raise SymbolNotTradableError(f"symbol {symbol} status is not TRADING")
    if instrument.get("contractType") != "PERPETUAL":
        raise SymbolNotTradableError(f"symbol {symbol} contractType is not PERPETUAL")

    pair = _string(instrument.get("pair"), name="pair")
    filters = _list(instrument.get("filters"), name="filters")
    price_filter = _unique_filter(filters, filter_type="PRICE_FILTER")
    lot_size_filter = _unique_filter(filters, filter_type="LOT_SIZE")
    tick_size = _positive_decimal(price_filter.get("tickSize"), name="PRICE_FILTER.tickSize")
    step_size = _positive_decimal(lot_size_filter.get("stepSize"), name="LOT_SIZE.stepSize")
    return BookTickerRules(
        symbol=symbol,
        pair=pair,
        tick_size=tick_size,
        step_size=step_size,
        symbol_type=1,
    )


class BinanceExchangeInfoLoader:
    """Load and validate book-ticker rules through the official Binance SDK."""

    def __init__(
        self,
        config: ExchangeInfoConfig | None = None,
        *,
        provider: ExchangeInfoProvider | None = None,
    ) -> None:
        self._config = config or ExchangeInfoConfig()
        self._provider = provider or _BinanceSdkProvider(self._config)

    async def load_book_ticker_rules(self, symbol: str) -> BookTickerRules:
        """Fetch fresh exchange information and return rules for one symbol."""

        if not isinstance(symbol, str) or not symbol.strip():
            raise ValueError("symbol must be a non-empty string")
        normalized_symbol = symbol.strip().upper()
        try:
            payload = await asyncio.to_thread(self._provider.fetch)
        except Exception as exc:
            raise ExchangeInfoTransportError(
                f"failed to fetch exchange information: {type(exc).__name__}"
            ) from exc
        return _parse_book_ticker_rules(payload, normalized_symbol)
