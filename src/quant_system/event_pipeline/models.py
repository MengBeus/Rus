"""Immutable public event-pipeline values."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from quant_system.domain import (
    ConnectionId,
    CorrelationId,
    EventMetadata,
    MonotonicNanos,
)


class EventPayload(Protocol):
    @property
    def metadata(self) -> EventMetadata: ...


class EventChannel(StrEnum):
    CONTROL = "control"
    ACCOUNT = "account"
    MARKET = "market"


class ControlCommandKind(StrEnum):
    STOP_OPENING = "stop_opening"
    RESUME_OPENING = "resume_opening"
    KILL_SWITCH = "kill_switch"
    RECONCILE_ACCOUNT = "reconcile_account"
    SHUTDOWN = "shutdown"


class EventPipelineHealth(StrEnum):
    HEALTHY = "healthy"
    DEGRADED = "degraded"
    FAULTED = "faulted"
    STOPPED = "stopped"


class PublishStatus(StrEnum):
    ACCEPTED = "accepted"
    REJECTED_QUEUE_FULL = "rejected_queue_full"
    REJECTED_PIPELINE_STATE = "rejected_pipeline_state"


@dataclass(frozen=True, slots=True)
class DispatchSequence:
    value: int

    def __post_init__(self) -> None:
        if type(self.value) is not int or self.value < 0:
            raise ValueError("DispatchSequence.value must be a non-negative integer")


@dataclass(frozen=True, slots=True)
class ControlCommand:
    metadata: EventMetadata
    kind: ControlCommandKind
    reason: str

    def __post_init__(self) -> None:
        if not isinstance(self.metadata, EventMetadata):
            raise TypeError("metadata must be EventMetadata")
        if not isinstance(self.kind, ControlCommandKind):
            raise TypeError("kind must be ControlCommandKind")
        if not isinstance(self.reason, str) or not self.reason.strip():
            raise ValueError("reason must be a non-empty string")

    @classmethod
    def create(
        cls,
        kind: ControlCommandKind,
        *,
        reason: str,
        correlation_id: CorrelationId | None = None,
        connection_id: ConnectionId | None = None,
    ) -> ControlCommand:
        return cls(
            metadata=EventMetadata.create(
                source="event_pipeline.control",
                correlation_id=correlation_id,
                connection_id=connection_id,
            ),
            kind=kind,
            reason=reason,
        )


@dataclass(frozen=True, slots=True)
class EventEnvelope:
    publish_sequence: DispatchSequence
    channel: EventChannel
    payload: EventPayload
    enqueued_time: MonotonicNanos

    def __post_init__(self) -> None:
        if not isinstance(self.publish_sequence, DispatchSequence):
            raise TypeError("publish_sequence must be DispatchSequence")
        if not isinstance(self.channel, EventChannel):
            raise TypeError("channel must be EventChannel")
        metadata = getattr(self.payload, "metadata", None)
        if not isinstance(metadata, EventMetadata):
            raise TypeError("payload must expose EventMetadata")
        if not isinstance(self.enqueued_time, MonotonicNanos):
            raise TypeError("enqueued_time must be MonotonicNanos")


@dataclass(frozen=True, slots=True)
class DispatchedEvent:
    publish_sequence: DispatchSequence
    dispatch_sequence: DispatchSequence
    channel: EventChannel
    payload: EventPayload
    enqueued_time: MonotonicNanos
    dispatched_time: MonotonicNanos
    queue_latency_ns: int
    source_to_publish_ns: int

    def __post_init__(self) -> None:
        if type(self.queue_latency_ns) is not int or self.queue_latency_ns < 0:
            raise ValueError("queue_latency_ns must be a non-negative integer")
        if type(self.source_to_publish_ns) is not int or self.source_to_publish_ns < 0:
            raise ValueError("source_to_publish_ns must be a non-negative integer")


@dataclass(frozen=True, slots=True)
class PublishResult:
    status: PublishStatus
    sequence: DispatchSequence | None

    @property
    def accepted(self) -> bool:
        return self.status is PublishStatus.ACCEPTED


@dataclass(frozen=True, slots=True)
class EventPipelineSnapshot:
    health: EventPipelineHealth
    market_depth: int
    account_depth: int
    control_depth: int
    market_high_watermark: int
    account_high_watermark: int
    control_high_watermark: int
    market_published: int
    account_published: int
    control_published: int
    market_rejected: int
    account_rejected: int
    dispatched: int
    subscriber_errors: int
    max_source_to_publish_ns: int
    max_queue_latency_ns: int
    max_handler_duration_ns: int
