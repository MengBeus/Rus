from dataclasses import FrozenInstanceError

import pytest

from quant_system.domain import (
    ConnectionId,
    CorrelationId,
    EventId,
    EventMetadata,
    InvalidValueError,
    MonotonicNanos,
    UnixMillis,
    UnixNanos,
)


def test_metadata_factory_generates_trace_and_time_fields() -> None:
    connection_id = ConnectionId.new()
    exchange_time = UnixMillis(1_700_000_000_000)

    metadata = EventMetadata.create(
        source="binance.market.depth",
        connection_id=connection_id,
        exchange_time=exchange_time,
    )

    assert metadata.schema_version == 1
    assert isinstance(metadata.event_id, EventId)
    assert isinstance(metadata.correlation_id, CorrelationId)
    assert metadata.connection_id == connection_id
    assert metadata.exchange_time == exchange_time
    assert metadata.received_time.value > 0
    assert metadata.monotonic_time.value > 0


def test_metadata_factory_preserves_correlation_id() -> None:
    correlation_id = CorrelationId.new()

    metadata = EventMetadata.create(source="strategy.trend", correlation_id=correlation_id)

    assert metadata.correlation_id == correlation_id
    assert metadata.connection_id is None
    assert metadata.exchange_time is None


@pytest.mark.parametrize("schema_version", [0, -1, True])
def test_invalid_schema_version_is_rejected(schema_version: object) -> None:
    with pytest.raises(InvalidValueError):
        EventMetadata(
            schema_version=schema_version,  # type: ignore[arg-type]
            event_id=EventId.new(),
            correlation_id=CorrelationId.new(),
            source="test",
            connection_id=None,
            exchange_time=None,
            received_time=UnixNanos.now(),
            monotonic_time=MonotonicNanos.now(),
        )


@pytest.mark.parametrize("source", ["", "   ", 123])
def test_invalid_source_is_rejected(source: object) -> None:
    with pytest.raises(InvalidValueError):
        EventMetadata.create(source=source)  # type: ignore[arg-type]


def test_metadata_is_immutable_and_slotted() -> None:
    metadata = EventMetadata.create(source="test")

    assert not hasattr(metadata, "__dict__")
    with pytest.raises(FrozenInstanceError):
        metadata.source = "changed"  # type: ignore[misc]
