"""Inspect normalized Binance depth updates and sequence continuity."""

from __future__ import annotations

import argparse
import asyncio
import logging

from quant_system.exchange_metadata import BinanceExchangeInfoLoader, ExchangeMetadataError
from quant_system.market_infrastructure import (
    MarketStreamClient,
    MarketStreamConfig,
    MarketStreamKind,
)

from ..errors import MarketDataError
from ..models import BookTickerRules
from .decoder import DepthUpdateDecoder
from .models import DepthLevel, DepthUpdateEvent
from .quality import DepthQualityIssue, DepthSequenceGate


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Inspect Binance normalized depth updates")
    parser.add_argument("--limit", type=int, default=10, help="number of accepted events")
    parser.add_argument("--symbol", default="BTCUSDT", help="expected Binance symbol")
    arguments = parser.parse_args()
    if arguments.limit <= 0:
        parser.error("--limit must be greater than zero")
    return arguments


def _format_level(level: DepthLevel | None, rules: BookTickerRules) -> str:
    if level is None:
        return "none"
    price = level.price.to_decimal(rules.tick_size)
    quantity = level.quantity.to_decimal(rules.step_size)
    return f"{price}@{quantity}"


def _format_event(event: DepthUpdateEvent, rules: BookTickerRules) -> str:
    best_bid = event.bids[0] if event.bids else None
    best_ask = event.asks[0] if event.asks else None
    return (
        f"{event.symbol} U={event.first_update_id.value} u={event.final_update_id.value} "
        f"pu={event.previous_final_update_id.value} bids={len(event.bids)} "
        f"asks={len(event.asks)} first_bid={_format_level(best_bid, rules)} "
        f"first_ask={_format_level(best_ask, rules)} continuity=healthy "
        f"connection={event.metadata.connection_id}"
    )


async def _run(limit: int, symbol: str) -> None:
    rules = await BinanceExchangeInfoLoader().load_book_ticker_rules(symbol)
    print(
        f"rules symbol={rules.symbol} pair={rules.pair} "
        f"tick_size={rules.tick_size} step_size={rules.step_size}"
    )
    stream = MarketStreamClient(
        MarketStreamConfig(symbol=rules.symbol, stream=MarketStreamKind.DEPTH_100MS)
    )
    decoder = DepthUpdateDecoder(rules)
    gate = DepthSequenceGate()
    count = 0
    frames = stream.frames()
    try:
        async for raw_frame in frames:
            try:
                event = decoder.decode(raw_frame)
            except MarketDataError as exc:
                logging.getLogger(__name__).warning(
                    "depth frame rejected event_id=%s error=%s",
                    raw_frame.metadata.event_id,
                    type(exc).__name__,
                )
                continue
            decision = gate.evaluate(event)
            if not decision.accepted:
                logging.getLogger(__name__).warning(
                    "depth event rejected event_id=%s issue=%s",
                    event.metadata.event_id,
                    decision.issue,
                )
                if decision.issue is DepthQualityIssue.GAP:
                    return
                continue
            print(_format_event(event, rules))
            count += 1
            if count >= limit:
                break
    finally:
        await frames.aclose()
    print(f"depth health={gate.health.value} accepted={count} last_issue={gate.last_issue}")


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
