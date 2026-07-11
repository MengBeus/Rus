"""Bounded two-task pipeline for receiving and normalizing market data."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Protocol

from quant_system.market_infrastructure import RawFrame

from .decoder import BookTickerDecoder
from .errors import MarketDataError
from .models import BookTickerEvent
from .quality import BookTickerQualityGate, FeedHealth, QualityIssue


class RawFrameStream(Protocol):
    """Closable raw-frame stream consumed by the pipeline."""

    def frames(self) -> AsyncGenerator[RawFrame]: ...


@dataclass(frozen=True, slots=True)
class BookTickerPipelineConfig:
    """Queue limits for the book-ticker normalization pipeline."""

    queue_capacity: int = 1_024

    def __post_init__(self) -> None:
        if type(self.queue_capacity) is not int or self.queue_capacity <= 0:
            raise ValueError("queue_capacity must be a positive integer")


@dataclass(frozen=True, slots=True)
class MarketDataPipelineSnapshot:
    """Point-in-time health and counters for monitoring."""

    health: FeedHealth
    last_issue: QualityIssue | None
    raw_received: int
    normalized: int
    parse_rejected: int
    quality_rejected: int
    queue_high_watermark: int


@dataclass(frozen=True, slots=True)
class _Stop:
    pass


@dataclass(frozen=True, slots=True)
class _Failure:
    error: Exception


type _RawQueueItem = RawFrame | _Stop | _Failure
type _OutputQueueItem = BookTickerEvent | _Stop | _Failure


class BookTickerPipeline:
    """Receive, decode, quality-check, and yield trusted book-ticker events."""

    def __init__(
        self,
        stream: RawFrameStream,
        decoder: BookTickerDecoder,
        *,
        quality_gate: BookTickerQualityGate | None = None,
        config: BookTickerPipelineConfig | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self._stream = stream
        self._decoder = decoder
        self._quality_gate = quality_gate or BookTickerQualityGate()
        self._config = config or BookTickerPipelineConfig()
        self._logger = logger or logging.getLogger(__name__)
        self._running = False
        self._raw_received = 0
        self._normalized = 0
        self._parse_rejected = 0
        self._quality_rejected = 0
        self._queue_high_watermark = 0

    def snapshot(self) -> MarketDataPipelineSnapshot:
        """Return an immutable monitoring snapshot."""

        return MarketDataPipelineSnapshot(
            health=self._quality_gate.health,
            last_issue=self._quality_gate.last_issue,
            raw_received=self._raw_received,
            normalized=self._normalized,
            parse_rejected=self._parse_rejected,
            quality_rejected=self._quality_rejected,
            queue_high_watermark=self._queue_high_watermark,
        )

    async def events(self) -> AsyncGenerator[BookTickerEvent]:
        """Yield trusted events while two bounded stages run in background tasks."""

        if self._running:
            raise RuntimeError("BookTickerPipeline.events() already has an active consumer")
        self._running = True
        raw_queue: asyncio.Queue[_RawQueueItem] = asyncio.Queue(self._config.queue_capacity)
        output_queue: asyncio.Queue[_OutputQueueItem] = asyncio.Queue(self._config.queue_capacity)
        producer = asyncio.create_task(self._receive(raw_queue), name="book-ticker-receiver")
        normalizer = asyncio.create_task(
            self._normalize(raw_queue, output_queue), name="book-ticker-normalizer"
        )
        try:
            while True:
                item = await output_queue.get()
                if isinstance(item, BookTickerEvent):
                    yield item
                elif isinstance(item, _Failure):
                    raise item.error
                else:
                    return
        finally:
            producer.cancel()
            normalizer.cancel()
            await asyncio.gather(producer, normalizer, return_exceptions=True)
            self._running = False

    async def _receive(self, queue: asyncio.Queue[_RawQueueItem]) -> None:
        frames = self._stream.frames()
        try:
            async for frame in frames:
                await queue.put(frame)
                self._raw_received += 1
                self._queue_high_watermark = max(self._queue_high_watermark, queue.qsize())
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            await queue.put(_Failure(exc))
        else:
            await queue.put(_Stop())
        finally:
            await frames.aclose()

    async def _normalize(
        self,
        raw_queue: asyncio.Queue[_RawQueueItem],
        output_queue: asyncio.Queue[_OutputQueueItem],
    ) -> None:
        try:
            while True:
                item = await raw_queue.get()
                if isinstance(item, _Failure | _Stop):
                    await output_queue.put(item)
                    return
                try:
                    event = self._decoder.decode(item)
                except MarketDataError as exc:
                    self._parse_rejected += 1
                    self._quality_gate.mark_parse_failure()
                    self._logger.warning(
                        "raw frame rejected event_id=%s error=%s",
                        item.metadata.event_id,
                        type(exc).__name__,
                    )
                    continue

                decision = self._quality_gate.evaluate(event)
                if not decision.accepted:
                    self._quality_rejected += 1
                    self._logger.warning(
                        "market event rejected event_id=%s issue=%s",
                        event.metadata.event_id,
                        decision.issue,
                    )
                    continue
                self._normalized += 1
                await output_queue.put(event)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            await output_queue.put(_Failure(exc))
