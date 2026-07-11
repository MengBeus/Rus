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
from quant_system.order_book import DepthSnapshotLoader, OrderBookStatus, OrderBookSynchronizer


@pytest.mark.skipif(
    os.getenv("RUN_BINANCE_LIVE_TEST") != "1",
    reason="set RUN_BINANCE_LIVE_TEST=1 to synchronize a live Binance order book",
)
def test_live_order_book_synchronization() -> None:
    async def scenario() -> None:
        rules = await BinanceExchangeInfoLoader().load_book_ticker_rules("BTCUSDT")

        def stream_factory() -> MarketStreamClient:
            return MarketStreamClient(
                MarketStreamConfig(
                    symbol=rules.symbol,
                    stream=MarketStreamKind.DEPTH_100MS,
                )
            )

        synchronizer = OrderBookSynchronizer(
            symbol=rules.symbol,
            rules=rules,
            stream_factory=stream_factory,
            decoder=DepthUpdateDecoder(rules),
            snapshot_loader=DepthSnapshotLoader(),
        )
        snapshots = synchronizer.snapshots()
        snapshot = await asyncio.wait_for(anext(snapshots), timeout=30)
        await snapshots.aclose()

        assert snapshot.status is OrderBookStatus.READY
        assert snapshot.best_bid.value <= snapshot.best_ask.value
        assert len(snapshot.bids) <= 20
        assert len(snapshot.asks) <= 20

    asyncio.run(scenario())
