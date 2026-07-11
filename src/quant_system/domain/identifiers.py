"""Strongly typed UUID4 identifiers for event tracing."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Self
from uuid import UUID, uuid4

from .errors import InvalidIdentifierError


def _validate_uuid4(value: object, *, name: str) -> UUID:
    if not isinstance(value, UUID):
        raise InvalidIdentifierError(f"{name} must contain a UUID")
    if value.version != 4:
        raise InvalidIdentifierError(f"{name} must contain a UUID4")
    return value


def _parse_uuid4(value: str, *, name: str) -> UUID:
    if not isinstance(value, str) or not value.strip():
        raise InvalidIdentifierError(f"{name} must be a non-empty UUID string")
    try:
        parsed = UUID(value)
    except ValueError as exc:
        raise InvalidIdentifierError(f"{name} is not a valid UUID") from exc
    return _validate_uuid4(parsed, name=name)


@dataclass(frozen=True, slots=True)
class EventId:
    """Uniquely identifies one event."""

    value: UUID

    def __post_init__(self) -> None:
        _validate_uuid4(self.value, name="EventId.value")

    @classmethod
    def new(cls) -> Self:
        return cls(uuid4())

    @classmethod
    def parse(cls, value: str) -> Self:
        return cls(_parse_uuid4(value, name="EventId"))

    def __str__(self) -> str:
        return str(self.value)

@dataclass(frozen=True, slots=True)
class CorrelationId:
    """Links events that belong to the same processing chain."""

    value: UUID

    def __post_init__(self) -> None:
        _validate_uuid4(self.value, name="CorrelationId.value")

    @classmethod
    def new(cls) -> Self:
        return cls(uuid4())

    @classmethod
    def parse(cls, value: str) -> Self:
        return cls(_parse_uuid4(value, name="CorrelationId"))

    def __str__(self) -> str:
        return str(self.value)


@dataclass(frozen=True, slots=True)
class ConnectionId:
    """Identifies one network connection lifetime."""

    value: UUID

    def __post_init__(self) -> None:
        _validate_uuid4(self.value, name="ConnectionId.value")

    @classmethod
    def new(cls) -> Self:
        return cls(uuid4())

    @classmethod
    def parse(cls, value: str) -> Self:
        return cls(_parse_uuid4(value, name="ConnectionId"))

    def __str__(self) -> str:
        return str(self.value)
