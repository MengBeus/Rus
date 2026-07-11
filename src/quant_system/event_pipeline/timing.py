"""Monotonic timestamp sampling for event latency measurement."""

from __future__ import annotations

from collections.abc import Callable

from quant_system.domain import MonotonicNanos

from .errors import TimingError


class TimestampingUnit:
    """Injectable monotonic clock with checked duration calculations."""

    def __init__(self, clock: Callable[[], MonotonicNanos] = MonotonicNanos.now) -> None:
        self._clock = clock

    def now(self) -> MonotonicNanos:
        value = self._clock()
        if not isinstance(value, MonotonicNanos):
            raise TypeError("clock must return MonotonicNanos")
        return value

    @staticmethod
    def elapsed(start: MonotonicNanos, end: MonotonicNanos) -> int:
        if not isinstance(start, MonotonicNanos) or not isinstance(end, MonotonicNanos):
            raise TypeError("elapsed requires MonotonicNanos values")
        duration = end.value - start.value
        if duration < 0:
            raise TimingError("monotonic clock moved backwards")
        return duration
