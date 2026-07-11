from __future__ import annotations

import asyncio
from dataclasses import FrozenInstanceError, dataclass

import pytest

from quant_system.domain import (
    CorrelationId,
    EventId,
    EventMetadata,
    MonotonicNanos,
    PriceTicks,
    QtyLots,
    UnixNanos,
)
from quant_system.event_pipeline import (
    ControlCommand,
    ControlCommandKind,
    CriticalQueueFullError,
    DispatchedEvent,
    EventChannel,
    EventPipeline,
    EventPipelineConfig,
    EventPipelineHealth,
    PublishStatus,
    SubscriberError,
    TimestampingUnit,
)
from quant_system.market_data.depth import DepthLevel, DepthUpdateId
from quant_system.order_book import (
    OrderBookImbalance,
    OrderBookSnapshot,
    OrderBookStatus,
    TickDistance,
)


@dataclass(frozen=True, slots=True)
class FakeEvent:
    metadata: EventMetadata
    value: int


def metadata(monotonic: int = 1) -> EventMetadata:
    return EventMetadata(
        schema_version=1,
        event_id=EventId.new(),
        correlation_id=CorrelationId.new(),
        source="test",
        connection_id=None,
        exchange_time=None,
        received_time=UnixNanos(1),
        monotonic_time=MonotonicNanos(monotonic),
    )


def event(value: int, monotonic: int = 1) -> FakeEvent:
    return FakeEvent(metadata(monotonic), value)


def command(kind: ControlCommandKind, monotonic: int = 1) -> ControlCommand:
    return ControlCommand(metadata(monotonic), kind, kind.value)


def test_market_fifo_and_sequences_are_contiguous() -> None:
    async def scenario() -> None:
        pipeline = EventPipeline()
        received: list[DispatchedEvent] = []

        async def handler(dispatched: DispatchedEvent) -> None:
            received.append(dispatched)
            if len(received) == 3:
                await pipeline.publish_control(command(ControlCommandKind.SHUTDOWN))

        pipeline.subscribe(EventChannel.MARKET, name="market", handler=handler)
        results = [await pipeline.publish_market(event(value)) for value in range(3)]

        await pipeline.run()

        assert [item.payload.value for item in received] == [0, 1, 2]  # type: ignore[union-attr]
        assert [result.sequence.value for result in results if result.sequence] == [0, 1, 2]
        assert [item.dispatch_sequence.value for item in received] == [0, 1, 2]
        assert pipeline.health is EventPipelineHealth.STOPPED

    asyncio.run(scenario())


def test_priority_is_control_then_account_then_market() -> None:
    async def scenario() -> None:
        pipeline = EventPipeline()
        channels: list[EventChannel] = []

        async def handler(dispatched: DispatchedEvent) -> None:
            channels.append(dispatched.channel)
            if dispatched.channel is EventChannel.MARKET:
                await pipeline.publish_control(command(ControlCommandKind.SHUTDOWN))

        for channel in EventChannel:
            pipeline.subscribe(channel, name=channel.value, handler=handler)
        await pipeline.publish_market(event(1))
        await pipeline.publish_account(event(2))
        await pipeline.publish_control(command(ControlCommandKind.KILL_SWITCH))

        await pipeline.run()

        assert channels == [
            EventChannel.CONTROL,
            EventChannel.ACCOUNT,
            EventChannel.MARKET,
            EventChannel.CONTROL,
        ]

    asyncio.run(scenario())


def test_concurrent_publish_assigns_unique_sequences() -> None:
    async def scenario() -> None:
        pipeline = EventPipeline()

        results = await asyncio.gather(
            *(pipeline.publish_market(event(value)) for value in range(50))
        )

        sequences = [result.sequence.value for result in results if result.sequence]
        assert sequences == list(range(50))

    asyncio.run(scenario())


def test_market_full_rejects_and_dispatches_stop_opening() -> None:
    async def scenario() -> None:
        pipeline = EventPipeline(EventPipelineConfig(market_capacity=1))
        kinds: list[ControlCommandKind] = []

        async def control_handler(dispatched: DispatchedEvent) -> None:
            payload = dispatched.payload
            assert isinstance(payload, ControlCommand)
            kinds.append(payload.kind)

        async def market_handler(_: DispatchedEvent) -> None:
            await pipeline.publish_control(command(ControlCommandKind.SHUTDOWN))

        pipeline.subscribe(EventChannel.CONTROL, name="control", handler=control_handler)
        pipeline.subscribe(EventChannel.MARKET, name="market", handler=market_handler)
        assert (await pipeline.publish_market(event(1))).accepted is True
        rejected = await pipeline.publish_market(event(2))

        assert rejected.status is PublishStatus.REJECTED_QUEUE_FULL
        assert pipeline.health is EventPipelineHealth.DEGRADED
        await pipeline.run()
        assert kinds == [ControlCommandKind.STOP_OPENING, ControlCommandKind.SHUTDOWN]
        assert pipeline.snapshot().market_rejected == 1

    asyncio.run(scenario())


def test_account_full_faults_and_dispatches_reconciliation() -> None:
    async def scenario() -> None:
        pipeline = EventPipeline(EventPipelineConfig(account_capacity=1))
        kinds: list[ControlCommandKind] = []

        async def control_handler(dispatched: DispatchedEvent) -> None:
            payload = dispatched.payload
            assert isinstance(payload, ControlCommand)
            kinds.append(payload.kind)

        async def account_handler(_: DispatchedEvent) -> None:
            await pipeline.publish_control(command(ControlCommandKind.SHUTDOWN))

        pipeline.subscribe(EventChannel.CONTROL, name="control", handler=control_handler)
        pipeline.subscribe(EventChannel.ACCOUNT, name="account", handler=account_handler)
        assert (await pipeline.publish_account(event(1))).accepted is True
        rejected = await pipeline.publish_account(event(2))

        assert rejected.status is PublishStatus.REJECTED_QUEUE_FULL
        assert pipeline.health is EventPipelineHealth.FAULTED
        await pipeline.run()
        assert kinds == [ControlCommandKind.RECONCILE_ACCOUNT, ControlCommandKind.SHUTDOWN]
        assert pipeline.snapshot().account_rejected == 1

    asyncio.run(scenario())


def test_control_full_raises_critical_error() -> None:
    async def scenario() -> None:
        pipeline = EventPipeline(EventPipelineConfig(control_capacity=1))
        await pipeline.publish_control(command(ControlCommandKind.KILL_SWITCH))

        with pytest.raises(CriticalQueueFullError):
            await pipeline.publish_control(command(ControlCommandKind.SHUTDOWN))
        assert pipeline.health is EventPipelineHealth.FAULTED

    asyncio.run(scenario())


def test_subscribers_run_in_registration_order() -> None:
    async def scenario() -> None:
        pipeline = EventPipeline()
        order: list[str] = []

        async def first(_: DispatchedEvent) -> None:
            order.append("first")

        async def second(_: DispatchedEvent) -> None:
            order.append("second")
            await pipeline.publish_control(command(ControlCommandKind.SHUTDOWN))

        pipeline.subscribe(EventChannel.MARKET, name="first", handler=first)
        pipeline.subscribe(EventChannel.MARKET, name="second", handler=second)
        await pipeline.publish_market(event(1))

        await pipeline.run()
        assert order == ["first", "second"]

    asyncio.run(scenario())


@pytest.mark.parametrize("mode", ["timeout", "exception"])
def test_subscriber_failure_faults_and_stops_dispatch(mode: str) -> None:
    async def scenario() -> None:
        pipeline = EventPipeline(EventPipelineConfig(subscriber_timeout=0.001))

        async def failing(_: DispatchedEvent) -> None:
            if mode == "timeout":
                await asyncio.sleep(1)
            raise ValueError("broken")

        pipeline.subscribe(EventChannel.MARKET, name="failing", handler=failing)
        await pipeline.publish_market(event(1))

        with pytest.raises(SubscriberError, match="failing"):
            await pipeline.run()
        assert pipeline.health is EventPipelineHealth.FAULTED
        assert pipeline.snapshot().subscriber_errors == 1

    asyncio.run(scenario())


def test_shutdown_is_dispatched_before_pipeline_stops() -> None:
    async def scenario() -> None:
        pipeline = EventPipeline()
        seen = False

        async def control(_: DispatchedEvent) -> None:
            nonlocal seen
            seen = True

        pipeline.subscribe(EventChannel.CONTROL, name="control", handler=control)
        await pipeline.publish_control(command(ControlCommandKind.SHUTDOWN))

        await pipeline.run()
        assert seen is True
        assert pipeline.health is EventPipelineHealth.STOPPED

    asyncio.run(scenario())


def test_timing_metrics_and_immutability() -> None:
    class Clock:
        def __init__(self) -> None:
            self.values = iter([100, 200, 300, 400])

        def __call__(self) -> MonotonicNanos:
            return MonotonicNanos(next(self.values))

    async def scenario() -> None:
        pipeline = EventPipeline(timestamping=TimestampingUnit(Clock()))
        captured: list[DispatchedEvent] = []

        async def handler(dispatched: DispatchedEvent) -> None:
            captured.append(dispatched)

        pipeline.subscribe(EventChannel.CONTROL, name="control", handler=handler)
        await pipeline.publish_control(command(ControlCommandKind.SHUTDOWN, monotonic=0))
        await pipeline.run()

        dispatched = captured[0]
        assert dispatched.source_to_publish_ns == 100
        assert dispatched.queue_latency_ns == 100
        snapshot = pipeline.snapshot()
        assert snapshot.max_source_to_publish_ns == 100
        assert snapshot.max_queue_latency_ns == 100
        assert snapshot.max_handler_duration_ns == 100
        assert not hasattr(dispatched, "__dict__")
        with pytest.raises(FrozenInstanceError):
            dispatched.queue_latency_ns = 0  # type: ignore[misc]

    asyncio.run(scenario())


def test_cancellation_leaves_pipeline_not_running() -> None:
    async def scenario() -> None:
        pipeline = EventPipeline()
        task = asyncio.create_task(pipeline.run())
        await asyncio.sleep(0)

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        await pipeline.publish_control(command(ControlCommandKind.SHUTDOWN))
        await pipeline.run()
        assert pipeline.health is EventPipelineHealth.STOPPED

    asyncio.run(scenario())


def test_real_order_book_snapshot_reaches_market_subscriber_unchanged() -> None:
    async def scenario() -> None:
        pipeline = EventPipeline()
        bid = DepthLevel(PriceTicks(1_000), QtyLots(20))
        ask = DepthLevel(PriceTicks(1_001), QtyLots(10))
        snapshot = OrderBookSnapshot(
            metadata=metadata(),
            status=OrderBookStatus.READY,
            symbol="BTCUSDT",
            last_update_id=DepthUpdateId(7),
            bids=(bid,),
            asks=(ask,),
            best_bid=bid.price,
            best_ask=ask.price,
            spread=TickDistance(1),
            imbalance=OrderBookImbalance.from_totals(20, 10),
        )
        received: list[object] = []

        async def handler(dispatched: DispatchedEvent) -> None:
            received.append(dispatched.payload)
            await pipeline.publish_control(command(ControlCommandKind.SHUTDOWN))

        pipeline.subscribe(EventChannel.MARKET, name="strategy-input", handler=handler)
        assert (await pipeline.publish_market(snapshot)).accepted
        await pipeline.run()

        assert received == [snapshot]
        assert received[0] is snapshot

    asyncio.run(scenario())


def test_degraded_market_can_be_explicitly_restored() -> None:
    async def scenario() -> None:
        pipeline = EventPipeline(EventPipelineConfig(market_capacity=1))
        await pipeline.publish_market(event(1))
        await pipeline.publish_market(event(2))

        result = await pipeline.restore_market(reason="fresh synchronized snapshot")

        assert result.accepted
        assert pipeline.health is EventPipelineHealth.HEALTHY

    asyncio.run(scenario())
