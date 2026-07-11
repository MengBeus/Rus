"""Bounded prioritized deterministic in-process event dispatcher."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from quant_system.domain import EventMetadata

from .errors import CriticalQueueFullError, PipelineStateError, SubscriberError
from .models import (
    ControlCommand,
    ControlCommandKind,
    DispatchedEvent,
    DispatchSequence,
    EventChannel,
    EventEnvelope,
    EventPayload,
    EventPipelineHealth,
    EventPipelineSnapshot,
    PublishResult,
    PublishStatus,
)
from .timing import TimestampingUnit

EventHandler = Callable[[DispatchedEvent], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class EventPipelineConfig:
    market_capacity: int = 1_024
    account_capacity: int = 256
    control_capacity: int = 64
    subscriber_timeout: float = 0.010

    def __post_init__(self) -> None:
        for name in ("market_capacity", "account_capacity", "control_capacity"):
            value = getattr(self, name)
            if type(value) is not int or value <= 0:
                raise ValueError(f"{name} must be a positive integer")
        if (
            not isinstance(self.subscriber_timeout, int | float)
            or isinstance(self.subscriber_timeout, bool)
            or self.subscriber_timeout <= 0
        ):
            raise ValueError("subscriber_timeout must be positive")


@dataclass(frozen=True, slots=True)
class _Subscriber:
    name: str
    handler: EventHandler
    timeout: float


class EventPipeline:
    """Own three bounded queues and dispatch events by fixed channel priority."""

    def __init__(
        self,
        config: EventPipelineConfig | None = None,
        *,
        timestamping: TimestampingUnit | None = None,
    ) -> None:
        self._config = config or EventPipelineConfig()
        self._timestamping = timestamping or TimestampingUnit()
        self._market: asyncio.Queue[EventEnvelope] = asyncio.Queue(self._config.market_capacity)
        self._account: asyncio.Queue[EventEnvelope] = asyncio.Queue(self._config.account_capacity)
        self._control: asyncio.Queue[EventEnvelope] = asyncio.Queue(self._config.control_capacity)
        self._subscribers: dict[EventChannel, list[_Subscriber]] = {
            channel: [] for channel in EventChannel
        }
        self._subscriber_names: set[str] = set()
        self._publish_lock = asyncio.Lock()
        self._wake = asyncio.Event()
        self._running = False
        self._health = EventPipelineHealth.HEALTHY
        self._next_publish_sequence = 0
        self._next_dispatch_sequence = 0
        self._market_high = 0
        self._account_high = 0
        self._control_high = 0
        self._market_published = 0
        self._account_published = 0
        self._control_published = 0
        self._market_rejected = 0
        self._account_rejected = 0
        self._dispatched = 0
        self._subscriber_errors = 0
        self._max_source_to_publish = 0
        self._max_queue_latency = 0
        self._max_handler_duration = 0

    @property
    def health(self) -> EventPipelineHealth:
        return self._health

    def subscribe(
        self,
        channel: EventChannel,
        *,
        name: str,
        handler: EventHandler,
        timeout: float | None = None,
    ) -> None:
        if self._running:
            raise PipelineStateError("subscribers must be registered before run()")
        if not isinstance(channel, EventChannel):
            raise TypeError("channel must be EventChannel")
        if not isinstance(name, str) or not name.strip():
            raise ValueError("subscriber name must be non-empty")
        if name in self._subscriber_names:
            raise ValueError(f"duplicate subscriber name: {name}")
        deadline = self._config.subscriber_timeout if timeout is None else timeout
        if not isinstance(deadline, int | float) or isinstance(deadline, bool) or deadline <= 0:
            raise ValueError("subscriber timeout must be positive")
        self._subscriber_names.add(name)
        self._subscribers[channel].append(
            _Subscriber(name=name, handler=handler, timeout=float(deadline))
        )

    async def publish_market(self, payload: EventPayload) -> PublishResult:
        return await self._publish(payload, EventChannel.MARKET)

    async def publish_account(self, payload: EventPayload) -> PublishResult:
        return await self._publish(payload, EventChannel.ACCOUNT)

    async def publish_control(self, command: ControlCommand) -> PublishResult:
        if not isinstance(command, ControlCommand):
            raise TypeError("command must be ControlCommand")
        async with self._publish_lock:
            if self._health is EventPipelineHealth.STOPPED:
                return PublishResult(PublishStatus.REJECTED_PIPELINE_STATE, None)
            envelope = self._new_envelope(command, EventChannel.CONTROL)
            self._put_control(envelope)
            return PublishResult(PublishStatus.ACCEPTED, envelope.publish_sequence)

    async def restore_market(self, *, reason: str) -> PublishResult:
        """Explicitly restore a degraded market channel and announce resumption."""

        async with self._publish_lock:
            if self._health is not EventPipelineHealth.DEGRADED:
                return PublishResult(PublishStatus.REJECTED_PIPELINE_STATE, None)
            command = ControlCommand.create(
                ControlCommandKind.RESUME_OPENING,
                reason=reason,
            )
            envelope = self._new_envelope(command, EventChannel.CONTROL)
            self._put_control(envelope)
            self._health = EventPipelineHealth.HEALTHY
            return PublishResult(PublishStatus.ACCEPTED, envelope.publish_sequence)

    async def run(self) -> None:
        if self._running:
            raise PipelineStateError("EventPipeline.run() is already active")
        if self._health is EventPipelineHealth.STOPPED:
            raise PipelineStateError("a stopped pipeline cannot restart")
        self._running = True
        try:
            while True:
                envelope = await self._next_envelope()
                dispatched = self._timestamp(envelope)
                await self._dispatch(dispatched)
                self._dispatched += 1
                if (
                    envelope.channel is EventChannel.CONTROL
                    and isinstance(envelope.payload, ControlCommand)
                    and envelope.payload.kind is ControlCommandKind.SHUTDOWN
                ):
                    self._health = EventPipelineHealth.STOPPED
                    return
        finally:
            self._running = False

    def snapshot(self) -> EventPipelineSnapshot:
        return EventPipelineSnapshot(
            health=self._health,
            market_depth=self._market.qsize(),
            account_depth=self._account.qsize(),
            control_depth=self._control.qsize(),
            market_high_watermark=self._market_high,
            account_high_watermark=self._account_high,
            control_high_watermark=self._control_high,
            market_published=self._market_published,
            account_published=self._account_published,
            control_published=self._control_published,
            market_rejected=self._market_rejected,
            account_rejected=self._account_rejected,
            dispatched=self._dispatched,
            subscriber_errors=self._subscriber_errors,
            max_source_to_publish_ns=self._max_source_to_publish,
            max_queue_latency_ns=self._max_queue_latency,
            max_handler_duration_ns=self._max_handler_duration,
        )

    async def _publish(
        self,
        payload: EventPayload,
        channel: EventChannel,
    ) -> PublishResult:
        self._require_payload(payload)
        async with self._publish_lock:
            if self._health in {EventPipelineHealth.FAULTED, EventPipelineHealth.STOPPED}:
                return PublishResult(PublishStatus.REJECTED_PIPELINE_STATE, None)
            queue = self._market if channel is EventChannel.MARKET else self._account
            if queue.full():
                if channel is EventChannel.MARKET:
                    self._market_rejected += 1
                    if self._health is EventPipelineHealth.HEALTHY:
                        self._health = EventPipelineHealth.DEGRADED
                        self._enqueue_automatic_control(
                            ControlCommandKind.STOP_OPENING,
                            "market event queue is full",
                            payload,
                        )
                else:
                    self._account_rejected += 1
                    self._health = EventPipelineHealth.FAULTED
                    self._enqueue_automatic_control(
                        ControlCommandKind.RECONCILE_ACCOUNT,
                        "account event queue is full",
                        payload,
                    )
                return PublishResult(PublishStatus.REJECTED_QUEUE_FULL, None)

            envelope = self._new_envelope(payload, channel)
            queue.put_nowait(envelope)
            if channel is EventChannel.MARKET:
                self._market_published += 1
                self._market_high = max(self._market_high, queue.qsize())
            else:
                self._account_published += 1
                self._account_high = max(self._account_high, queue.qsize())
            self._wake.set()
            return PublishResult(PublishStatus.ACCEPTED, envelope.publish_sequence)

    def _new_envelope(self, payload: EventPayload, channel: EventChannel) -> EventEnvelope:
        now = self._timestamping.now()
        sequence = DispatchSequence(self._next_publish_sequence)
        self._next_publish_sequence += 1
        source_latency = self._timestamping.elapsed(payload.metadata.monotonic_time, now)
        self._max_source_to_publish = max(self._max_source_to_publish, source_latency)
        return EventEnvelope(sequence, channel, payload, now)

    def _enqueue_automatic_control(
        self,
        kind: ControlCommandKind,
        reason: str,
        rejected_payload: EventPayload,
    ) -> None:
        command = ControlCommand.create(
            kind,
            reason=reason,
            correlation_id=rejected_payload.metadata.correlation_id,
            connection_id=rejected_payload.metadata.connection_id,
        )
        self._put_control(self._new_envelope(command, EventChannel.CONTROL))

    def _put_control(self, envelope: EventEnvelope) -> None:
        try:
            self._control.put_nowait(envelope)
        except asyncio.QueueFull as exc:
            self._health = EventPipelineHealth.FAULTED
            raise CriticalQueueFullError("control event queue is full") from exc
        self._control_published += 1
        self._control_high = max(self._control_high, self._control.qsize())
        self._wake.set()

    async def _next_envelope(self) -> EventEnvelope:
        while True:
            envelope = self._poll_queues()
            if envelope is not None:
                return envelope
            self._wake.clear()
            envelope = self._poll_queues()
            if envelope is not None:
                return envelope
            await self._wake.wait()

    def _poll_queues(self) -> EventEnvelope | None:
        for queue in (self._control, self._account, self._market):
            try:
                return queue.get_nowait()
            except asyncio.QueueEmpty:
                continue
        return None

    def _timestamp(self, envelope: EventEnvelope) -> DispatchedEvent:
        now = self._timestamping.now()
        queue_latency = self._timestamping.elapsed(envelope.enqueued_time, now)
        self._max_queue_latency = max(self._max_queue_latency, queue_latency)
        dispatched = DispatchedEvent(
            publish_sequence=envelope.publish_sequence,
            dispatch_sequence=DispatchSequence(self._next_dispatch_sequence),
            channel=envelope.channel,
            payload=envelope.payload,
            enqueued_time=envelope.enqueued_time,
            dispatched_time=now,
            queue_latency_ns=queue_latency,
            source_to_publish_ns=self._timestamping.elapsed(
                envelope.payload.metadata.monotonic_time,
                envelope.enqueued_time,
            ),
        )
        self._next_dispatch_sequence += 1
        return dispatched

    async def _dispatch(self, event: DispatchedEvent) -> None:
        for subscriber in self._subscribers[event.channel]:
            start = self._timestamping.now()
            try:
                async with asyncio.timeout(subscriber.timeout):
                    await subscriber.handler(event)
            except Exception as exc:
                self._subscriber_errors += 1
                self._health = EventPipelineHealth.FAULTED
                raise SubscriberError(
                    f"subscriber {subscriber.name} failed: {type(exc).__name__}"
                ) from exc
            end = self._timestamping.now()
            duration = self._timestamping.elapsed(start, end)
            self._max_handler_duration = max(self._max_handler_duration, duration)

    @staticmethod
    def _require_payload(payload: EventPayload) -> None:
        if not isinstance(getattr(payload, "metadata", None), EventMetadata):
            raise TypeError("payload must expose EventMetadata")
