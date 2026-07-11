"""Dispatch live synchronized order-book snapshots through the event pipeline."""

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
from quant_system.order_book import (
    DepthSnapshotLoader,
    OrderBookError,
    OrderBookSnapshot,
    OrderBookSynchronizer,
)

from .errors import EventPipelineError
from .models import ControlCommand, ControlCommandKind, DispatchedEvent, EventChannel
from .pipeline import EventPipeline


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Dispatch synchronized BTCUSDT order books through MD-04"
    )
    parser.add_argument("--limit", type=int, default=10, help="number of market events")
    parser.add_argument("--symbol", default="BTCUSDT", help="Binance symbol")
    arguments = parser.parse_args()
    if arguments.limit <= 0:
        parser.error("--limit must be greater than zero")
    return arguments


def _format_event(event: DispatchedEvent, rules: BookTickerRules) -> str:
    snapshot = event.payload
    if not isinstance(snapshot, OrderBookSnapshot):
        raise TypeError("market payload must be OrderBookSnapshot")
    return (
        f"dispatch={event.dispatch_sequence.value} "
        f"publish={event.publish_sequence.value} "
        f"queue_ns={event.queue_latency_ns} "
        f"update={snapshot.last_update_id.value} "
        f"bid={snapshot.best_bid.to_decimal(rules.tick_size)} "
        f"ask={snapshot.best_ask.to_decimal(rules.tick_size)} "
        f"spread_ticks={snapshot.spread.value}"
    )


async def _run(limit: int, symbol: str) -> None:
    rules = await BinanceExchangeInfoLoader().load_book_ticker_rules(symbol)
    print(
        f"rules symbol={rules.symbol} pair={rules.pair} "
        f"tick_size={rules.tick_size} step_size={rules.step_size}"
    )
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
    pipeline = EventPipeline()
    received = 0
    producer_error: Exception | None = None

    async def display(event: DispatchedEvent) -> None:
        nonlocal received
        print(_format_event(event, rules))
        received += 1
        if received == limit:
            await pipeline.publish_control(
                ControlCommand.create(
                    ControlCommandKind.SHUTDOWN,
                    reason=f"received {limit} market events",
                )
            )

    pipeline.subscribe(
        EventChannel.MARKET,
        name="order-book-display",
        handler=display,
        timeout=0.100,
    )

    async def produce() -> None:
        nonlocal producer_error
        snapshots = synchronizer.snapshots()
        try:
            async for snapshot in snapshots:
                if received >= limit:
                    return
                result = await pipeline.publish_market(snapshot)
                if not result.accepted:
                    raise EventPipelineError(f"market publish rejected: {result.status.value}")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            producer_error = exc
            await pipeline.publish_control(
                ControlCommand.create(
                    ControlCommandKind.KILL_SWITCH,
                    reason=f"order-book producer failed: {type(exc).__name__}",
                )
            )
            await pipeline.publish_control(
                ControlCommand.create(
                    ControlCommandKind.SHUTDOWN,
                    reason="order-book producer stopped",
                )
            )
        finally:
            await snapshots.aclose()

    producer = asyncio.create_task(produce(), name="order-book-producer")
    try:
        await pipeline.run()
    finally:
        producer.cancel()
        await asyncio.gather(producer, return_exceptions=True)

    if producer_error is not None:
        raise producer_error
    snapshot = pipeline.snapshot()
    print(
        f"pipeline health={snapshot.health.value} "
        f"market_dispatched={received} market_published={snapshot.market_published} "
        f"market_rejected={snapshot.market_rejected} "
        f"subscriber_errors={snapshot.subscriber_errors} "
        f"max_queue_ns={snapshot.max_queue_latency_ns}"
    )


def main() -> None:
    arguments = _arguments()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        asyncio.run(_run(arguments.limit, arguments.symbol))
    except (ExchangeMetadataError, OrderBookError, EventPipelineError) as exc:
        logging.getLogger(__name__).error("event pipeline stopped: %s", exc)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
