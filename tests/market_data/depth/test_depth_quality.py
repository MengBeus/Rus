from __future__ import annotations

from dataclasses import FrozenInstanceError

import pytest

from quant_system.domain import (
    ConnectionId,
    EventMetadata,
    MonotonicNanos,
    PriceTicks,
    QtyLots,
    UnixMillis,
)
from quant_system.market_data import FeedHealth
from quant_system.market_data.depth import (
    DepthLevel,
    DepthQualityIssue,
    DepthSequenceConfig,
    DepthSequenceGate,
    DepthUpdateEvent,
    DepthUpdateId,
)


def event(
    first: int,
    final: int,
    previous: int,
    *,
    connection: ConnectionId,
    event_time: int = 1_000,
    transaction_time: int = 999,
    monotonic_time: int = 10_000,
) -> DepthUpdateEvent:
    raw_metadata = EventMetadata.create(
        source="binance.usdm.depth_100ms.normalized",
        connection_id=connection,
        exchange_time=UnixMillis(event_time),
    )
    metadata = EventMetadata(
        schema_version=1,
        event_id=raw_metadata.event_id,
        correlation_id=raw_metadata.correlation_id,
        source=raw_metadata.source,
        connection_id=connection,
        exchange_time=UnixMillis(event_time),
        received_time=raw_metadata.received_time,
        monotonic_time=MonotonicNanos(monotonic_time),
    )
    level = DepthLevel(PriceTicks(100), QtyLots(1))
    return DepthUpdateEvent(
        metadata=metadata,
        first_update_id=DepthUpdateId(first),
        final_update_id=DepthUpdateId(final),
        previous_final_update_id=DepthUpdateId(previous),
        symbol="BTCUSDT",
        pair="BTCUSDT",
        bids=(level,),
        asks=(level,),
        transaction_time=UnixMillis(transaction_time),
    )


def gate(now: int = 10_100) -> DepthSequenceGate:
    return DepthSequenceGate(clock=lambda: MonotonicNanos(now))


def test_continuous_sequence_is_accepted() -> None:
    connection = ConnectionId.new()
    quality = gate()

    first = quality.evaluate(event(8, 10, 7, connection=connection))
    second = quality.evaluate(
        event(11, 12, 10, connection=connection, event_time=1_001, transaction_time=1_000)
    )

    assert first.accepted is True
    assert second.accepted is True
    assert quality.health is FeedHealth.HEALTHY
    assert not hasattr(second, "__dict__")
    with pytest.raises(FrozenInstanceError):
        second.accepted = False  # type: ignore[misc]


@pytest.mark.parametrize(
    ("first", "final", "previous", "issue"),
    [
        (10, 10, 9, DepthQualityIssue.DUPLICATE),
        (8, 9, 8, DepthQualityIssue.OUT_OF_ORDER),
        (11, 12, 8, DepthQualityIssue.GAP),
    ],
)
def test_rejects_sequence_problems(
    first: int,
    final: int,
    previous: int,
    issue: DepthQualityIssue,
) -> None:
    connection = ConnectionId.new()
    quality = gate()
    quality.evaluate(event(8, 10, 7, connection=connection))

    decision = quality.evaluate(event(first, final, previous, connection=connection))

    assert decision.issue is issue
    assert quality.health is FeedHealth.DEGRADED


@pytest.mark.parametrize(
    ("event_time", "transaction_time"),
    [(999, 1_000), (1_001, 998)],
)
def test_rejects_time_regression(event_time: int, transaction_time: int) -> None:
    connection = ConnectionId.new()
    quality = gate()
    quality.evaluate(event(8, 10, 7, connection=connection))

    decision = quality.evaluate(
        event(
            11,
            12,
            10,
            connection=connection,
            event_time=event_time,
            transaction_time=transaction_time,
        )
    )

    assert decision.issue is DepthQualityIssue.TIME_REGRESSION


def test_rejects_stale_event() -> None:
    connection = ConnectionId.new()
    quality = DepthSequenceGate(
        DepthSequenceConfig(max_processing_age_ns=1_000),
        clock=lambda: MonotonicNanos(2_002),
    )

    decision = quality.evaluate(event(1, 2, 0, connection=connection, monotonic_time=1))

    assert decision.issue is DepthQualityIssue.STALE


def test_gap_stays_latched_across_connections_until_explicit_reset() -> None:
    first_connection = ConnectionId.new()
    second_connection = ConnectionId.new()
    quality = gate()
    quality.evaluate(event(8, 10, 7, connection=first_connection))
    gap = quality.evaluate(event(11, 12, 9, connection=first_connection))
    assert gap.issue is DepthQualityIssue.GAP

    still_latched = quality.evaluate(event(1, 2, 0, connection=second_connection))
    assert still_latched.issue is DepthQualityIssue.GAP

    quality.reset()
    recovered = quality.evaluate(event(1, 2, 0, connection=second_connection))
    assert recovered.accepted is True
    assert quality.health is FeedHealth.HEALTHY


def test_connection_change_without_gap_resets_baseline() -> None:
    quality = gate()
    quality.evaluate(event(100, 110, 99, connection=ConnectionId.new()))

    decision = quality.evaluate(event(1, 2, 0, connection=ConnectionId.new()))

    assert decision.accepted is True


def test_equal_times_are_allowed() -> None:
    connection = ConnectionId.new()
    quality = gate()
    quality.evaluate(event(8, 10, 7, connection=connection))

    decision = quality.evaluate(event(11, 12, 10, connection=connection))

    assert decision.accepted is True


@pytest.mark.parametrize("value", [0, -1, 1.0, True])
def test_sequence_config_rejects_invalid_age(value: object) -> None:
    with pytest.raises(ValueError):
        DepthSequenceConfig(max_processing_age_ns=value)  # type: ignore[arg-type]
