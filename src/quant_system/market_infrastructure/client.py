"""Resilient asynchronous client for raw Binance public market frames."""

from __future__ import annotations

import asyncio
import logging
import random
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from typing import Protocol, cast

from websockets.asyncio.client import connect

from quant_system.domain import (
    ConnectionId,
    CorrelationId,
    EventId,
    EventMetadata,
    MonotonicNanos,
    UnixNanos,
)

from .config import MarketStreamConfig
from .models import RawFrame

SOURCE = "binance.usdm.book_ticker"


class MarketWebSocket(Protocol):
    """Small part of a WebSocket connection used by this module."""

    def recv(self) -> Awaitable[str | bytes]: ...


class Connector(Protocol):
    """Injectable WebSocket connection factory."""

    def __call__(
        self,
        uri: str,
        *,
        max_size: int,
        max_queue: int,
        open_timeout: float,
    ) -> AbstractAsyncContextManager[MarketWebSocket]: ...


Clock = Callable[[], tuple[UnixNanos, MonotonicNanos]]
Sleeper = Callable[[float], Awaitable[None]]
RandomValue = Callable[[], float]


def _sample_clocks() -> tuple[UnixNanos, MonotonicNanos]:
    return UnixNanos.now(), MonotonicNanos.now()


def _default_connector(
    uri: str,
    *,
    max_size: int,
    max_queue: int,
    open_timeout: float,
) -> AbstractAsyncContextManager[MarketWebSocket]:
    connection = connect(
        uri,
        max_size=max_size,
        max_queue=max_queue,
        open_timeout=open_timeout,
    )
    return cast(AbstractAsyncContextManager[MarketWebSocket], connection)


class BinaryFrameError(RuntimeError):
    """Raised when Binance unexpectedly sends a binary market-data frame."""


class MarketStreamClient:
    """Yield raw frames while transparently reconnecting recoverable failures."""

    def __init__(
        self,
        config: MarketStreamConfig | None = None,
        *,
        connector: Connector = _default_connector,
        sleep: Sleeper = asyncio.sleep,
        clock: Clock = _sample_clocks,
        random_value: RandomValue = random.random,
        logger: logging.Logger | None = None,
    ) -> None:
        self._config = config or MarketStreamConfig()
        self._connector = connector
        self._sleep = sleep
        self._clock = clock
        self._random_value = random_value
        self._logger = logger or logging.getLogger(__name__)

    async def frames(self) -> AsyncGenerator[RawFrame]:
        """Continuously yield unparsed text frames until the task is cancelled."""

        retry_attempt = 0
        while True:
            connection_id: ConnectionId | None = None
            try:
                self._logger.info("connecting url=%s", self._config.stream_url)
                async with self._connector(
                    self._config.stream_url,
                    max_size=self._config.max_message_size,
                    max_queue=self._config.max_queue,
                    open_timeout=self._config.open_timeout,
                ) as websocket:
                    connection_id = ConnectionId.new()
                    self._logger.info("connected connection_id=%s", connection_id)
                    received_text = False

                    while True:
                        async with asyncio.timeout(self._config.receive_timeout):
                            message = await websocket.recv()
                        received_time, monotonic_time = self._clock()
                        if not isinstance(message, str):
                            raise BinaryFrameError("received an unexpected binary frame")

                        if not received_text:
                            retry_attempt = 0
                            received_text = True

                        metadata = EventMetadata(
                            schema_version=1,
                            event_id=EventId.new(),
                            correlation_id=CorrelationId.new(),
                            source=SOURCE,
                            connection_id=connection_id,
                            exchange_time=None,
                            received_time=received_time,
                            monotonic_time=monotonic_time,
                        )
                        yield RawFrame(text=message, metadata=metadata)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                base_delay = self._config.retry_delay(retry_attempt)
                jitter = base_delay * self._config.retry_jitter * self._random_value()
                delay = base_delay + jitter
                retry_attempt += 1
                self._logger.warning(
                    "stream disconnected connection_id=%s error=%s retry=%d delay=%.3f",
                    connection_id,
                    type(exc).__name__,
                    retry_attempt,
                    delay,
                )
                await self._sleep(delay)
