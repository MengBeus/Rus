"""Receive a small number of public frames for manual diagnostics."""

from __future__ import annotations

import argparse
import asyncio
import logging

from .client import MarketStreamClient
from .config import MarketStreamConfig


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Inspect Binance BTCUSDT raw bookTicker frames")
    parser.add_argument("--limit", type=int, default=10, help="number of frames to receive")
    parser.add_argument("--symbol", default="btcusdt", help="Binance futures symbol")
    arguments = parser.parse_args()
    if arguments.limit <= 0:
        parser.error("--limit must be greater than zero")
    return arguments


async def _run(limit: int, symbol: str) -> None:
    client = MarketStreamClient(MarketStreamConfig(symbol=symbol))
    count = 0
    async for frame in client.frames():
        preview = frame.text[:160].replace("\n", " ")
        print(
            f"connection={frame.metadata.connection_id} "
            f"received_ns={frame.metadata.received_time.value} "
            f"bytes={len(frame.text.encode())} preview={preview}"
        )
        count += 1
        if count >= limit:
            break


def main() -> None:
    arguments = _arguments()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(_run(arguments.limit, arguments.symbol))


if __name__ == "__main__":
    main()
