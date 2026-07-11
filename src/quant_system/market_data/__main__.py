"""Visually inspect normalized Binance book-ticker events."""

from __future__ import annotations

import argparse
import asyncio
import logging
from collections.abc import AsyncIterator, Callable
from typing import Protocol

from quant_system.exchange_metadata import BinanceExchangeInfoLoader, ExchangeMetadataError
from quant_system.market_infrastructure import MarketStreamClient, MarketStreamConfig, RawFrame

from .decoder import BookTickerDecoder
from .errors import MarketDataError
from .models import BookTickerEvent, BookTickerRules


class RulesLoader(Protocol):
    async def load_book_ticker_rules(self, symbol: str) -> BookTickerRules: ...


class RawFrameStream(Protocol):
    def frames(self) -> AsyncIterator[RawFrame]: ...


StreamFactory = Callable[[MarketStreamConfig], RawFrameStream]


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Inspect normalized Binance bookTicker events")
    parser.add_argument("--limit", type=int, default=10, help="number of events to display")
    parser.add_argument("--symbol", default="BTCUSDT", help="expected Binance symbol")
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


async def _run(
    limit: int,
    symbol: str,
    *,
    loader: RulesLoader | None = None,
    stream_factory: StreamFactory = MarketStreamClient,
) -> None:
    rules_loader = loader or BinanceExchangeInfoLoader()
    rules = await rules_loader.load_book_ticker_rules(symbol)
    print(
        f"rules symbol={rules.symbol} pair={rules.pair} "
        f"tick_size={rules.tick_size} step_size={rules.step_size}"
    )
    stream = stream_factory(MarketStreamConfig(symbol=rules.symbol))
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
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        asyncio.run(_run(arguments.limit, arguments.symbol))
    except ExchangeMetadataError as exc:
        logging.getLogger(__name__).error("startup stopped: %s", exc)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
