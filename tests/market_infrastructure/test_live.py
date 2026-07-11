from __future__ import annotations

import asyncio
import os

import pytest

from quant_system.market_infrastructure import MarketStreamClient


@pytest.mark.skipif(
    os.getenv("RUN_BINANCE_LIVE_TEST") != "1",
    reason="set RUN_BINANCE_LIVE_TEST=1 to use the public Binance WebSocket",
)
def test_public_stream_receives_a_book_ticker_frame() -> None:
    async def scenario() -> None:
        frames = MarketStreamClient().frames()
        frame = await asyncio.wait_for(anext(frames), timeout=30)
        await frames.aclose()

        assert '"e":"bookTicker"' in frame.text
        assert '"s":"BTCUSDT"' in frame.text

    asyncio.run(scenario())
