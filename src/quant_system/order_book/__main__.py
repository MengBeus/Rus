"""Synchronize and inspect the live BTCUSDT primary order book."""

from __future__ import annotations

import argparse
import asyncio
import logging

from quant_system.exchange_metadata import BinanceExchangeInfoLoader, ExchangeMetadataError
from quant_system.market_data import BookTickerRules
from quant_system.market_data.depth import DepthUpdateDecoder
from quant_system.market_infrastructure import (
    MarketStreamClient,
    MarketStreamConfig,
    MarketStreamKind,
)

from .models import OrderBookSnapshot
from .snapshot_loader import DepthSnapshotLoader
from .synchronizer import OrderBookSynchronizer


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Inspect synchronized BTCUSDT order books")
    parser.add_argument("--limit", type=int, default=10, help="number of READY snapshots")
    parser.add_argument("--symbol", default="BTCUSDT", help="Binance symbol")
    arguments = parser.parse_args()
    if arguments.limit <= 0:
        parser.error("--limit must be greater than zero")
    return arguments


def _format_snapshot(snapshot: OrderBookSnapshot, rules: BookTickerRules) -> str:
    bid = snapshot.best_bid.to_decimal(rules.tick_size)
    ask = snapshot.best_ask.to_decimal(rules.tick_size)
    imbalance = snapshot.imbalance
    return (
        f"status={snapshot.status.value} update={snapshot.last_update_id.value} "
        f"bid={bid} ask={ask} spread_ticks={snapshot.spread.value} "
        f"levels={len(snapshot.bids)}/{len(snapshot.asks)} "
        f"imbalance_lots={imbalance.bid_lots}/{imbalance.ask_lots} "
        f"imbalance_ratio={imbalance.signed_numerator}/{imbalance.denominator} "
        f"connection={snapshot.metadata.connection_id}"
    )


async def _run(limit: int, symbol: str) -> None:
    rules = await BinanceExchangeInfoLoader().load_book_ticker_rules(symbol)
    decoder = DepthUpdateDecoder(rules)

    def stream_factory() -> MarketStreamClient:
        return MarketStreamClient(
            MarketStreamConfig(symbol=rules.symbol, stream=MarketStreamKind.DEPTH_100MS)
        )

    synchronizer = OrderBookSynchronizer(
        symbol=rules.symbol,
        rules=rules,
        stream_factory=stream_factory,
        decoder=decoder,
        snapshot_loader=DepthSnapshotLoader(),
    )
    snapshots = synchronizer.snapshots()
    count = 0
    try:
        async for snapshot in snapshots:
            print(_format_snapshot(snapshot, rules))
            count += 1
            if count >= limit:
                break
    finally:
        await snapshots.aclose()


def main() -> None:
    arguments = _arguments()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        asyncio.run(_run(arguments.limit, arguments.symbol))
    except ExchangeMetadataError as exc:
        logging.getLogger(__name__).error("startup stopped: %s", exc)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
