"""Visually inspect normalized Binance book-ticker events."""

from __future__ import annotations

import argparse
import asyncio
import logging
from decimal import Decimal, InvalidOperation

from quant_system.market_infrastructure import MarketStreamClient, MarketStreamConfig

from .decoder import BookTickerDecoder
from .errors import MarketDataError
from .models import BookTickerEvent, BookTickerRules


def _positive_decimal(value: str) -> Decimal:
    try:
        result = Decimal(value)
    except InvalidOperation as exc:
        raise argparse.ArgumentTypeError("must be a decimal number") from exc
    if not result.is_finite() or result <= 0:
        raise argparse.ArgumentTypeError("must be a positive finite decimal")
    return result


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Inspect normalized Binance bookTicker events")
    parser.add_argument("--limit", type=int, default=10, help="number of events to display")
    parser.add_argument("--symbol", default="BTCUSDT", help="expected Binance symbol")
    parser.add_argument("--pair", default="BTCUSDT", help="expected Binance pair")
    parser.add_argument("--tick-size", type=_positive_decimal, required=True)
    parser.add_argument("--step-size", type=_positive_decimal, required=True)
    arguments = parser.parse_args()
    if arguments.limit <= 0:
        parser.error("--limit must be greater than zero")
    return arguments


def _format_event(event: BookTickerEvent, rules: BookTickerRules) -> str:
    bid = event.bid_price.to_decimal(rules.tick_size)
    ask = event.ask_price.to_decimal(rules.tick_size)
    bid_quantity = event.bid_quantity.to_decimal(rules.step_size)
    ask_quantity = event.ask_quantity.to_decimal(rules.step_size)
    return (
        f"{event.symbol} update={event.update_id.value} "
        f"bid={bid} -> PriceTicks({event.bid_price.value}) "
        f"bid_qty={bid_quantity} -> QtyLots({event.bid_quantity.value}) "
        f"ask={ask} -> PriceTicks({event.ask_price.value}) "
        f"ask_qty={ask_quantity} -> QtyLots({event.ask_quantity.value}) "
        f"event_ms={event.metadata.exchange_time.value if event.metadata.exchange_time else None} "
        f"connection={event.metadata.connection_id}"
    )


async def _run(limit: int, rules: BookTickerRules) -> None:
    stream = MarketStreamClient(MarketStreamConfig(symbol=rules.symbol))
    decoder = BookTickerDecoder(rules)
    count = 0
    async for raw_frame in stream.frames():
        try:
            event = decoder.decode(raw_frame)
        except MarketDataError as exc:
            logging.getLogger(__name__).warning("frame rejected error=%s", type(exc).__name__)
            continue
        print(_format_event(event, rules))
        count += 1
        if count >= limit:
            break


def main() -> None:
    arguments = _arguments()
    rules = BookTickerRules(
        symbol=arguments.symbol,
        pair=arguments.pair,
        tick_size=arguments.tick_size,
        step_size=arguments.step_size,
    )
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(_run(arguments.limit, rules))


if __name__ == "__main__":
    main()
