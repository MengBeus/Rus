from __future__ import annotations

import asyncio
import os

import pytest

from quant_system.exchange_metadata import BinanceExchangeInfoLoader
from quant_system.market_data.depth import DepthUpdateDecoder
from quant_system.market_infrastructure import (
    MarketStreamClient,
    MarketStreamConfig,
    MarketStreamKind,
)


@pytest.mark.skipif(
    os.getenv("RUN_BINANCE_LIVE_TEST") != "1",
    reason="set RUN_BINANCE_LIVE_TEST=1 to query Binance depth",
)
def test_live_depth_update() -> None:
    async def scenario() -> None:
        rules = await BinanceExchangeInfoLoader().load_book_ticker_rules("BTCUSDT")
        frames = MarketStreamClient(
            MarketStreamConfig(symbol="BTCUSDT", stream=MarketStreamKind.DEPTH_100MS)
        ).frames()
        raw = await asyncio.wait_for(anext(frames), timeout=30)
        await frames.aclose()

        event = DepthUpdateDecoder(rules).decode(raw)
        assert event.symbol == "BTCUSDT"
        assert event.first_update_id.value <= event.final_update_id.value

    asyncio.run(scenario())
