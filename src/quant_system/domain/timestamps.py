"""Clock-specific timestamp value objects."""

from __future__ import annotations

from dataclasses import dataclass
from time import monotonic_ns, time_ns

from .errors import InvalidTimestampError


def _validate_timestamp(value: object, *, name: str) -> int:
    if type(value) is not int:
        raise InvalidTimestampError(f"{name} must be an int, got {type(value).__name__}")
    if value < 0:
        raise InvalidTimestampError(f"{name} must not be negative")
    return value


@dataclass(frozen=True, slots=True)
class UnixMillis:
    """UTC Unix epoch time in milliseconds, typically supplied by an exchange."""

    value: int

    def __post_init__(self) -> None:
        _validate_timestamp(self.value, name="UnixMillis.value")


@dataclass(frozen=True, slots=True)
class UnixNanos:
    """UTC Unix epoch time in nanoseconds for local logging and correlation."""

    value: int

    def __post_init__(self) -> None:
        _validate_timestamp(self.value, name="UnixNanos.value")

    @classmethod
    def now(cls) -> UnixNanos:
        return cls(time_ns())


@dataclass(frozen=True, slots=True)
class MonotonicNanos:
    """Process-local monotonic time in nanoseconds for duration measurements."""

    value: int

    def __post_init__(self) -> None:
        _validate_timestamp(self.value, name="MonotonicNanos.value")

    @classmethod
    def now(cls) -> MonotonicNanos:
        return cls(monotonic_ns())
