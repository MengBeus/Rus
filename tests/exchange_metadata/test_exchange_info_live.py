from __future__ import annotations

import asyncio
import os

import pytest

from quant_system.exchange_metadata import BinanceExchangeInfoLoader


@pytest.mark.skipif(
    os.getenv("RUN_BINANCE_LIVE_TEST") != "1",
    reason="set RUN_BINANCE_LIVE_TEST=1 to query Binance exchangeInfo",
)
def test_live_btcusdt_rules() -> None:
    rules = asyncio.run(BinanceExchangeInfoLoader().load_book_ticker_rules("BTCUSDT"))

    assert rules.symbol == "BTCUSDT"
    assert rules.pair == "BTCUSDT"
    assert rules.tick_size > 0
    assert rules.step_size > 0
