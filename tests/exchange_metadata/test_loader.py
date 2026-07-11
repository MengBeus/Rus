from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable
from decimal import Decimal

import pytest

from quant_system.exchange_metadata import (
    BinanceExchangeInfoLoader,
    ExchangeInfoPayloadError,
    ExchangeInfoTransportError,
    SymbolNotFoundError,
    SymbolNotTradableError,
)


def exchange_info() -> dict[str, object]:
    return {
        "symbols": [
            {
                "symbol": "BTCUSDT",
                "pair": "BTCUSDT",
                "status": "TRADING",
                "contractType": "PERPETUAL",
                "pricePrecision": 2,
                "quantityPrecision": 3,
                "filters": [
                    {
                        "filterType": "PRICE_FILTER",
                        "minPrice": "0.10",
                        "maxPrice": "1000000",
                        "tickSize": "0.10",
                    },
                    {
                        "filterType": "LOT_SIZE",
                        "minQty": "0.001",
                        "maxQty": "1000",
                        "stepSize": "0.001",
                    },
                    {"filterType": "MARKET_LOT_SIZE", "stepSize": "0.001"},
                ],
            }
        ]
    }


class FakeProvider:
    def __init__(self, result: object | None = None, error: Exception | None = None) -> None:
        self.result = result
        self.error = error
        self.thread_id: int | None = None

    def fetch(self) -> object:
        self.thread_id = threading.get_ident()
        if self.error is not None:
            raise self.error
        return self.result


def load(payload: object, symbol: str = "BTCUSDT") -> object:
    return asyncio.run(
        BinanceExchangeInfoLoader(provider=FakeProvider(payload)).load_book_ticker_rules(symbol)
    )


def test_loads_rules_and_ignores_precision_and_market_lot_size() -> None:
    rules = load(exchange_info(), " btcusdt ")

    assert rules.symbol == "BTCUSDT"  # type: ignore[union-attr]
    assert rules.pair == "BTCUSDT"  # type: ignore[union-attr]
    assert rules.tick_size == Decimal("0.10")  # type: ignore[union-attr]
    assert rules.step_size == Decimal("0.001")  # type: ignore[union-attr]
    assert rules.symbol_type == 1  # type: ignore[union-attr]


def test_sdk_fetch_runs_outside_event_loop_thread() -> None:
    async def scenario() -> None:
        event_loop_thread = threading.get_ident()
        provider = FakeProvider(exchange_info())

        await BinanceExchangeInfoLoader(provider=provider).load_book_ticker_rules("BTCUSDT")

        assert provider.thread_id is not None
        assert provider.thread_id != event_loop_thread

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "mutate",
    [
        lambda data: data.update(symbols=[]),
        lambda data: data["symbols"].append(data["symbols"][0].copy()),
    ],
)
def test_requires_symbol_exactly_once(mutate: Callable[[dict[str, object]], None]) -> None:
    data = exchange_info()
    mutate(data)

    with pytest.raises(SymbolNotFoundError):
        load(data)


@pytest.mark.parametrize(
    ("field", "value"),
    [("status", "BREAK"), ("contractType", "CURRENT_QUARTER")],
)
def test_rejects_non_tradable_instrument(field: str, value: str) -> None:
    data = exchange_info()
    symbol = data["symbols"][0]  # type: ignore[index]
    symbol[field] = value  # type: ignore[index]

    with pytest.raises(SymbolNotTradableError):
        load(data)


@pytest.mark.parametrize("root", [None, [], {}, {"symbols": None}, {"symbols": "bad"}])
def test_rejects_invalid_response_structure(root: object) -> None:
    with pytest.raises(ExchangeInfoPayloadError):
        load(root)


@pytest.mark.parametrize("filter_type", ["PRICE_FILTER", "LOT_SIZE"])
@pytest.mark.parametrize("mode", ["missing", "duplicate"])
def test_requires_each_filter_exactly_once(filter_type: str, mode: str) -> None:
    data = exchange_info()
    symbol = data["symbols"][0]  # type: ignore[index]
    filters = symbol["filters"]  # type: ignore[index]
    target = next(item for item in filters if item["filterType"] == filter_type)  # type: ignore[union-attr]
    if mode == "missing":
        filters.remove(target)  # type: ignore[union-attr]
    else:
        filters.append(target.copy())  # type: ignore[union-attr]

    with pytest.raises(ExchangeInfoPayloadError):
        load(data)


@pytest.mark.parametrize(
    ("filter_type", "field", "value"),
    [
        ("PRICE_FILTER", "tickSize", None),
        ("PRICE_FILTER", "tickSize", "bad"),
        ("PRICE_FILTER", "tickSize", "0"),
        ("PRICE_FILTER", "tickSize", "-0.1"),
        ("LOT_SIZE", "stepSize", 0.001),
        ("LOT_SIZE", "stepSize", "NaN"),
    ],
)
def test_rejects_invalid_quantums(filter_type: str, field: str, value: object) -> None:
    data = exchange_info()
    symbol = data["symbols"][0]  # type: ignore[index]
    filters = symbol["filters"]  # type: ignore[index]
    target = next(item for item in filters if item["filterType"] == filter_type)  # type: ignore[union-attr]
    target[field] = value  # type: ignore[index]

    with pytest.raises(ExchangeInfoPayloadError):
        load(data)


def test_maps_provider_failure_to_transport_error() -> None:
    async def scenario() -> None:
        loader = BinanceExchangeInfoLoader(provider=FakeProvider(error=TimeoutError("slow")))
        with pytest.raises(ExchangeInfoTransportError, match="TimeoutError"):
            await loader.load_book_ticker_rules("BTCUSDT")

    asyncio.run(scenario())
