from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator
from decimal import Decimal

import orjson
import pytest

from quant_system.domain import ConnectionId, EventMetadata, MonotonicNanos
from quant_system.market_data import (
    BookTickerDecoder,
    BookTickerPipeline,
    BookTickerPipelineConfig,
    BookTickerQualityGate,
    BookTickerRules,
    FeedHealth,
    QualityIssue,
)
from quant_system.market_infrastructure import RawFrame


def rules() -> BookTickerRules:
    return BookTickerRules(
        symbol="BTCUSDT",
        pair="BTCUSDT",
        tick_size=Decimal("0.1"),
        step_size=Decimal("0.001"),
    )


def frame(update_id: int, *, connection: ConnectionId, text: str | None = None) -> RawFrame:
    payload = {
        "e": "bookTicker",
        "u": update_id,
        "E": 1_000 + update_id,
        "T": 999 + update_id,
        "s": "BTCUSDT",
        "ps": "BTCUSDT",
        "b": "100.0",
        "B": "1.000",
        "a": "100.1",
        "A": "2.000",
        "st": 1,
    }
    return RawFrame(
        text=orjson.dumps(payload).decode() if text is None else text,
        metadata=EventMetadata.create(
            source="binance.usdm.book_ticker",
            connection_id=connection,
        ),
    )


class FakeStream:
    def __init__(self, frames: list[RawFrame], *, error: Exception | None = None) -> None:
        self._frames = frames
        self._error = error
        self.produced = 0
        self.closed = False

    async def frames(self) -> AsyncGenerator[RawFrame]:
        try:
            for value in self._frames:
                self.produced += 1
                yield value
            if self._error is not None:
                raise self._error
        finally:
            self.closed = True


def quality_gate() -> BookTickerQualityGate:
    return BookTickerQualityGate(clock=MonotonicNanos.now)


def test_pipeline_preserves_order_and_reports_bounded_high_watermark() -> None:
    async def scenario() -> None:
        connection = ConnectionId.new()
        stream = FakeStream([frame(value, connection=connection) for value in range(1, 21)])
        pipeline = BookTickerPipeline(
            stream,
            BookTickerDecoder(rules()),
            quality_gate=quality_gate(),
            config=BookTickerPipelineConfig(queue_capacity=1),
        )

        values = [event.update_id.value async for event in pipeline.events()]

        assert values == list(range(1, 21))
        assert stream.closed is True
        snapshot = pipeline.snapshot()
        assert snapshot.raw_received == 20
        assert snapshot.normalized == 20
        assert snapshot.queue_high_watermark == 1
        assert snapshot.health is FeedHealth.HEALTHY

    asyncio.run(scenario())


def test_full_queues_apply_backpressure_without_dropping() -> None:
    async def scenario() -> None:
        connection = ConnectionId.new()
        stream = FakeStream([frame(value, connection=connection) for value in range(1, 21)])
        pipeline = BookTickerPipeline(
            stream,
            BookTickerDecoder(rules()),
            quality_gate=quality_gate(),
            config=BookTickerPipelineConfig(queue_capacity=1),
        )
        events = pipeline.events()

        first = await anext(events)
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert first.update_id.value == 1
        assert stream.produced < 20

        remaining = [event.update_id.value async for event in events]
        assert [first.update_id.value, *remaining] == list(range(1, 21))

    asyncio.run(scenario())


def test_parse_and_quality_rejections_degrade_then_recover(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def scenario() -> None:
        connection = ConnectionId.new()
        stream = FakeStream(
            [
                frame(0, connection=connection, text="not-json-secret-payload"),
                frame(1, connection=connection),
                frame(1, connection=connection),
                frame(2, connection=connection),
            ]
        )
        pipeline = BookTickerPipeline(
            stream,
            BookTickerDecoder(rules()),
            quality_gate=quality_gate(),
        )

        values = [event.update_id.value async for event in pipeline.events()]

        assert values == [1, 2]
        snapshot = pipeline.snapshot()
        assert snapshot.parse_rejected == 1
        assert snapshot.quality_rejected == 1
        assert snapshot.normalized == 2
        assert snapshot.health is FeedHealth.HEALTHY
        assert snapshot.last_issue is QualityIssue.DUPLICATE

    caplog.set_level(logging.WARNING)
    asyncio.run(scenario())
    assert "not-json-secret-payload" not in caplog.text
    assert "InvalidPayloadError" in caplog.text
    assert "duplicate" in caplog.text


def test_stream_failure_is_propagated_and_stream_is_closed() -> None:
    async def scenario() -> None:
        stream = FakeStream([], error=RuntimeError("network failed"))
        pipeline = BookTickerPipeline(
            stream,
            BookTickerDecoder(rules()),
            quality_gate=quality_gate(),
        )

        with pytest.raises(RuntimeError, match="network failed"):
            await anext(pipeline.events())
        assert stream.closed is True

    asyncio.run(scenario())


def test_early_close_cancels_named_tasks_and_closes_stream() -> None:
    class EndlessStream:
        def __init__(self) -> None:
            self.closed = False

        async def frames(self) -> AsyncGenerator[RawFrame]:
            connection = ConnectionId.new()
            update_id = 1
            try:
                while True:
                    yield frame(update_id, connection=connection)
                    update_id += 1
            finally:
                self.closed = True

    async def scenario() -> None:
        stream = EndlessStream()
        pipeline = BookTickerPipeline(
            stream,
            BookTickerDecoder(rules()),
            quality_gate=quality_gate(),
            config=BookTickerPipelineConfig(queue_capacity=1),
        )
        events = pipeline.events()
        await anext(events)

        await events.aclose()
        await asyncio.sleep(0)

        active_names = {task.get_name() for task in asyncio.all_tasks() if not task.done()}
        assert "book-ticker-receiver" not in active_names
        assert "book-ticker-normalizer" not in active_names
        assert stream.closed is True

    asyncio.run(scenario())
