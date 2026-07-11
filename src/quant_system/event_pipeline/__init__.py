"""Bounded prioritized event-dispatch public API."""

from .errors import (
    CriticalQueueFullError,
    EventPipelineError,
    PipelineStateError,
    SubscriberError,
    TimingError,
)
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
from .pipeline import EventHandler, EventPipeline, EventPipelineConfig
from .timing import TimestampingUnit

__all__ = [
    "ControlCommand",
    "ControlCommandKind",
    "CriticalQueueFullError",
    "DispatchSequence",
    "DispatchedEvent",
    "EventChannel",
    "EventEnvelope",
    "EventHandler",
    "EventPayload",
    "EventPipeline",
    "EventPipelineConfig",
    "EventPipelineError",
    "EventPipelineHealth",
    "EventPipelineSnapshot",
    "PipelineStateError",
    "PublishResult",
    "PublishStatus",
    "SubscriberError",
    "TimestampingUnit",
    "TimingError",
]
