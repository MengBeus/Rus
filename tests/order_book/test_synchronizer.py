from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from decimal import Decimal

import orjson
import pytest

from quant_system.domain import ConnectionId, EventMetadata
from quant_system.market_data import BookTickerRules
from quant_system.market_data.depth import DepthLevel, DepthUpdateDecoder
from quant_system.market_infrastructure import RawFrame
from quant_system.order_book import (
    DepthSnapshot,
    OrderBookStatus,
    OrderBookSyncError,
    OrderBookSynchronizer,
    OrderBookSynchronizerConfig,
)

from .test_primary_book import level, rest_snapshot


def rules() -> BookTickerRules:
    return BookTickerRules(
        symbol="BTCUSDT",
        pair="BTCUSDT",
        tick_size=Decimal("0.1"),
        step_size=Decimal("0.001"),
    )


def raw(
    first: int,
    final: int,
    previous: int,
    *,
    connection: ConnectionId,
    bids: tuple[DepthLevel, ...] = (),
) -> RawFrame:
    value = {
        "e": "depthUpdate",
        "E": 1_700_000_000_000 + final,
        "T": 1_700_000_000_000 + final,
        "s": "BTCUSDT",
        "ps": "BTCUSDT",
        "U": first,
        "u": final,
        "pu": previous,
        "b": [
            [
                str(item.price.to_decimal(Decimal("0.1"))),
                str(item.quantity.to_decimal(Decimal("0.001"))),
            ]
            for item in bids
        ],
        "a": [],
        "st": 1,
    }
    return RawFrame(
        text=orjson.dumps(value).decode(),
        metadata=EventMetadata.create(
            source="binance.usdm.depth_100ms",
            connection_id=connection,
        ),
    )


class FakeStream:
    def __init__(self, frames: list[RawFrame], *, endless: bool = False) -> None:
        self._frames = frames
        self._endless = endless
        self.started = False
        self.closed = False
        self.produced = 0

    async def frames(self) -> AsyncGenerator[RawFrame]:
        self.started = True
        try:
            for value in self._frames:
                self.produced += 1
                yield value
            while self._endless:
                await asyncio.Event().wait()
        finally:
            self.closed = True


class FakeSnapshotLoader:
    def __init__(
        self,
        snapshots: list[DepthSnapshot],
        *,
        stream: FakeStream | None = None,
        wait: asyncio.Event | None = None,
    ) -> None:
        self._snapshots = iter(snapshots)
        self._stream = stream
        self._wait = wait
        self.calls = 0

    async def load(self, symbol: str, rules: BookTickerRules) -> DepthSnapshot:
        self.calls += 1
        assert symbol == "BTCUSDT"
        if self._stream is not None:
            assert self._stream.started is True
        if self._wait is not None:
            await self._wait.wait()
        return next(self._snapshots)


def synchronizer(
    streams: list[FakeStream],
    loader: FakeSnapshotLoader,
    *,
    config: OrderBookSynchronizerConfig | None = None,
    sleep=asyncio.sleep,  # type: ignore[no-untyped-def]
) -> OrderBookSynchronizer:
    stream_iterator = iter(streams)
    return OrderBookSynchronizer(
        symbol="BTCUSDT",
        rules=rules(),
        stream_factory=lambda: next(stream_iterator),
        decoder=DepthUpdateDecoder(rules()),
        snapshot_loader=loader,
        config=config,
        sleep=sleep,
        random_value=lambda: 0.0,
    )


def test_buffers_before_rest_and_aligns_old_bridge_and_live_events() -> None:
    async def scenario() -> None:
        connection = ConnectionId.new()
        stream = FakeStream(
            [
                raw(98, 99, 97, connection=connection),
                raw(95, 105, 94, connection=connection),
                raw(106, 106, 105, connection=connection, bids=(level(100, 11),)),
            ],
            endless=True,
        )
        loader = FakeSnapshotLoader([rest_snapshot()], stream=stream)
        sync = synchronizer([stream], loader)
        cycle = sync.synchronize_once()

        snapshots = [await anext(cycle), await anext(cycle)]
        await cycle.aclose()

        assert [snapshot.last_update_id.value for snapshot in snapshots] == [105, 106]
        assert snapshots[-1].bids[0].quantity.value == 11
        assert all(snapshot.status is OrderBookStatus.READY for snapshot in snapshots)
        assert stream.closed is True

    asyncio.run(scenario())


def test_rejects_buffer_that_advanced_beyond_snapshot() -> None:
    async def scenario() -> None:
        connection = ConnectionId.new()
        stream = FakeStream([raw(101, 102, 100, connection=connection)])
        sync = synchronizer(
            [stream],
            FakeSnapshotLoader([rest_snapshot()]),
            config=OrderBookSynchronizerConfig(max_snapshot_refreshes=0),
        )

        with pytest.raises(OrderBookSyncError, match="remained behind"):
            await anext(sync.synchronize_once())
        assert sync.status is OrderBookStatus.SYNCING
        assert stream.closed is True

    asyncio.run(scenario())


def test_refreshes_stale_snapshot_without_reconnecting_stream() -> None:
    async def scenario() -> None:
        connection = ConnectionId.new()
        stream = FakeStream(
            [raw(101, 102, 100, connection=connection)],
            endless=True,
        )
        stale = rest_snapshot(last_update_id=100)
        fresh = rest_snapshot(last_update_id=102)
        loader = FakeSnapshotLoader([stale, fresh])
        sync = synchronizer([stream], loader)
        cycle = sync.synchronize_once()

        snapshot = await anext(cycle)
        await cycle.aclose()

        assert snapshot.last_update_id.value == 102
        assert loader.calls == 2
        assert stream.closed is True

    asyncio.run(scenario())


def test_buffer_capacity_applies_backpressure_while_snapshot_waits() -> None:
    async def scenario() -> None:
        connection = ConnectionId.new()
        stream = FakeStream(
            [raw(value, value, value - 1, connection=connection) for value in range(90, 111)]
        )
        release = asyncio.Event()
        loader = FakeSnapshotLoader([rest_snapshot()], wait=release)
        sync = synchronizer(
            [stream],
            loader,
            config=OrderBookSynchronizerConfig(buffer_capacity=1),
        )
        cycle = sync.synchronize_once()
        first_snapshot = asyncio.create_task(anext(cycle))

        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert stream.produced < 21
        release.set()
        snapshot = await first_snapshot
        assert snapshot.status is OrderBookStatus.READY
        await cycle.aclose()
        assert stream.closed is True

    asyncio.run(scenario())


def test_gap_invalidates_and_automatic_cycle_resynchronizes() -> None:
    async def scenario() -> None:
        first_connection = ConnectionId.new()
        second_connection = ConnectionId.new()
        first_stream = FakeStream(
            [
                raw(95, 105, 94, connection=first_connection),
                raw(106, 106, 104, connection=first_connection),
            ]
        )
        second_stream = FakeStream([raw(95, 105, 94, connection=second_connection)], endless=True)
        delays: list[float] = []

        async def sleep(delay: float) -> None:
            delays.append(delay)

        loader = FakeSnapshotLoader([rest_snapshot(), rest_snapshot()])
        sync = synchronizer([first_stream, second_stream], loader, sleep=sleep)
        snapshots = sync.snapshots()

        first = await anext(snapshots)
        recovered = await anext(snapshots)
        await snapshots.aclose()

        assert first.metadata.connection_id == first_connection
        assert recovered.metadata.connection_id == second_connection
        assert delays == [1.0]
        assert sync.status is OrderBookStatus.READY
        assert first_stream.closed is True
        assert second_stream.closed is True

    asyncio.run(scenario())


def test_early_close_cleans_receiver_task() -> None:
    async def scenario() -> None:
        connection = ConnectionId.new()
        stream = FakeStream([raw(95, 105, 94, connection=connection)], endless=True)
        sync = synchronizer([stream], FakeSnapshotLoader([rest_snapshot()]))
        snapshots = sync.snapshots()
        await anext(snapshots)

        await snapshots.aclose()
        await asyncio.sleep(0)

        active = {task.get_name() for task in asyncio.all_tasks() if not task.done()}
        assert "order-book-depth-receiver" not in active
        assert stream.closed is True

    asyncio.run(scenario())
