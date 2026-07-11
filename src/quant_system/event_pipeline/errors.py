"""Typed event-pipeline failures."""


class EventPipelineError(RuntimeError):
    """Base class for event-pipeline failures."""


class CriticalQueueFullError(EventPipelineError):
    """Raised when a control event cannot be retained."""


class SubscriberError(EventPipelineError):
    """Raised when a subscriber fails or exceeds its deadline."""


class PipelineStateError(EventPipelineError):
    """Raised when an operation is invalid for the current lifecycle state."""


class TimingError(EventPipelineError):
    """Raised when monotonic timestamps are inconsistent."""
