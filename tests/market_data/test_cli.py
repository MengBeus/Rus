from __future__ import annotations

import asyncio
from decimal import Decimal

import pytest

from quant_system.domain import EventMetadata, PriceTicks, QtyLots, UnixMillis
from quant_system.exchange_metadata import ExchangeInfoTransportError
from quant_system.market_data import BookTickerEvent, BookTickerRules, BookTickerUpdateId
from quant_system.market_data.__main__ import _format_event, _run


def test_format_event_shows_decimal_and_fixed_point_values() -> None:
    rules = BookTickerRules(
        symbol="BTCUSDT",
        pair="BTCUSDT",
        tick_size=Decimal("0.1"),
        step_size=Decimal("0.001"),
    )
    event = BookTickerEvent(
        metadata=EventMetadata.create(
            source="binance.usdm.book_ticker.normalized",
            exchange_time=UnixMillis(1_700_000_000_010),
        ),
        update_id=BookTickerUpdateId(123),
        symbol="BTCUSDT",
        pair="BTCUSDT",
        bid_price=PriceTicks(642_258),
        bid_quantity=QtyLots(1_784),
        ask_price=PriceTicks(642_259),
        ask_quantity=QtyLots(7_982),
        transaction_time=UnixMillis(1_700_000_000_009),
    )

    output = _format_event(event, rules)

    assert "bid=64225.8 -> PriceTicks(642258)" in output
    assert "bid_qty=1.784 -> QtyLots(1784)" in output
    assert "ask=64225.9 -> PriceTicks(642259)" in output
    assert "ask_qty=7.982 -> QtyLots(7982)" in output


def test_rule_load_failure_prevents_websocket_creation() -> None:
    class FailingLoader:
        async def load_book_ticker_rules(self, symbol: str) -> BookTickerRules:
            raise ExchangeInfoTransportError(symbol)

    stream_created = False

    def stream_factory(config: object) -> object:
        nonlocal stream_created
        stream_created = True
        raise AssertionError(config)

    async def scenario() -> None:
        with pytest.raises(ExchangeInfoTransportError):
            await _run(
                10,
                "BTCUSDT",
                loader=FailingLoader(),
                stream_factory=stream_factory,  # type: ignore[arg-type]
            )

    asyncio.run(scenario())
    assert stream_created is False
