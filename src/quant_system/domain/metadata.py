"""Shared metadata attached to domain events."""

from __future__ import annotations

from dataclasses import dataclass

from .errors import InvalidValueError
from .identifiers import ConnectionId, CorrelationId, EventId
from .timestamps import MonotonicNanos, UnixMillis, UnixNanos


@dataclass(frozen=True, slots=True)
class EventMetadata:
    """Trace, provenance, and timing information shared by all future events."""

    schema_version: int
    event_id: EventId
    correlation_id: CorrelationId
    source: str
    connection_id: ConnectionId | None
    exchange_time: UnixMillis | None
    received_time: UnixNanos
    monotonic_time: MonotonicNanos

    def __post_init__(self) -> None:
        if type(self.schema_version) is not int or self.schema_version < 1:
            raise InvalidValueError("schema_version must be an integer greater than zero")
        if not isinstance(self.event_id, EventId):
            raise InvalidValueError("event_id must be an EventId")
        if not isinstance(self.correlation_id, CorrelationId):
            raise InvalidValueError("correlation_id must be a CorrelationId")
        if not isinstance(self.source, str) or not self.source.strip():
            raise InvalidValueError("source must be a non-empty string")
        if self.connection_id is not None and not isinstance(self.connection_id, ConnectionId):
            raise InvalidValueError("connection_id must be a ConnectionId or None")
        if self.exchange_time is not None and not isinstance(self.exchange_time, UnixMillis):
            raise InvalidValueError("exchange_time must be UnixMillis or None")
        if not isinstance(self.received_time, UnixNanos):
            raise InvalidValueError("received_time must be UnixNanos")
        if not isinstance(self.monotonic_time, MonotonicNanos):
            raise InvalidValueError("monotonic_time must be MonotonicNanos")

    @classmethod
    def create(
        cls,
        *,
        source: str,
        correlation_id: CorrelationId | None = None,
        connection_id: ConnectionId | None = None,
        exchange_time: UnixMillis | None = None,
        schema_version: int = 1,
    ) -> EventMetadata:
        """Create metadata and sample both local clocks at the ingestion boundary."""

        return cls(
            schema_version=schema_version,
            event_id=EventId.new(),
            correlation_id=(
                correlation_id if correlation_id is not None else CorrelationId.new()
            ),
            source=source,
            connection_id=connection_id,
            exchange_time=exchange_time,
            received_time=UnixNanos.now(),
            monotonic_time=MonotonicNanos.now(),
        )
