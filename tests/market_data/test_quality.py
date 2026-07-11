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
    UnixNanos,
)
from quant_system.market_data import (
    BookTickerEvent,
    BookTickerQualityConfig,
    BookTickerQualityGate,
    BookTickerUpdateId,
    FeedHealth,
    QualityIssue,
)


def event(
    update_id: int,
    *,
    connection_id: ConnectionId,
    event_time: int = 1_000,
    transaction_time: int = 999,
    bid: int = 100,
    ask: int = 101,
    monotonic_time: int = 10_000,
) -> BookTickerEvent:
    return BookTickerEvent(
        metadata=EventMetadata.create(
            source="binance.usdm.book_ticker.normalized",
            connection_id=connection_id,
            exchange_time=UnixMillis(event_time),
        ),
        update_id=BookTickerUpdateId(update_id),
        symbol="BTCUSDT",
        pair="BTCUSDT",
        bid_price=PriceTicks(bid),
        bid_quantity=QtyLots(1),
        ask_price=PriceTicks(ask),
        ask_quantity=QtyLots(1),
        transaction_time=UnixMillis(transaction_time),
    )


def gate(now: int = 10_100) -> BookTickerQualityGate:
    return BookTickerQualityGate(clock=lambda: MonotonicNanos(now))


def with_monotonic(value: BookTickerEvent, monotonic_time: int) -> BookTickerEvent:
    metadata = EventMetadata(
        schema_version=value.metadata.schema_version,
        event_id=value.metadata.event_id,
        correlation_id=value.metadata.correlation_id,
        source=value.metadata.source,
        connection_id=value.metadata.connection_id,
        exchange_time=value.metadata.exchange_time,
        received_time=UnixNanos(1),
        monotonic_time=MonotonicNanos(monotonic_time),
    )
    return BookTickerEvent(
        metadata=metadata,
        update_id=value.update_id,
        symbol=value.symbol,
        pair=value.pair,
        bid_price=value.bid_price,
        bid_quantity=value.bid_quantity,
        ask_price=value.ask_price,
        ask_quantity=value.ask_quantity,
        transaction_time=value.transaction_time,
    )


def test_duplicate_degrades_and_next_valid_event_recovers() -> None:
    connection = ConnectionId.new()
    quality = gate()
    first = with_monotonic(event(10, connection_id=connection), 10_000)
    duplicate = with_monotonic(event(10, connection_id=connection), 10_000)
    recovered = with_monotonic(event(11, connection_id=connection), 10_000)

    assert quality.evaluate(first).accepted is True
    decision = quality.evaluate(duplicate)
    assert decision.accepted is False
    assert decision.issue is QualityIssue.DUPLICATE
    assert quality.health is FeedHealth.DEGRADED
    assert quality.evaluate(recovered).accepted is True
    assert quality.health is FeedHealth.HEALTHY
    assert quality.last_issue is QualityIssue.DUPLICATE
    assert not hasattr(decision, "__dict__")
    with pytest.raises(FrozenInstanceError):
        decision.accepted = True  # type: ignore[misc]


def test_rejects_out_of_order_update() -> None:
    connection = ConnectionId.new()
    quality = gate()
    quality.evaluate(with_monotonic(event(10, connection_id=connection), 10_000))

    decision = quality.evaluate(with_monotonic(event(9, connection_id=connection), 10_000))

    assert decision.issue is QualityIssue.OUT_OF_ORDER


@pytest.mark.parametrize(
    ("event_time", "transaction_time"),
    [(999, 1_000), (1_001, 998)],
)
def test_rejects_time_regression(event_time: int, transaction_time: int) -> None:
    connection = ConnectionId.new()
    quality = gate()
    quality.evaluate(with_monotonic(event(1, connection_id=connection), 10_000))

    decision = quality.evaluate(
        with_monotonic(
            event(
                2,
                connection_id=connection,
                event_time=event_time,
                transaction_time=transaction_time,
            ),
            10_000,
        )
    )

    assert decision.issue is QualityIssue.TIME_REGRESSION


def test_rejects_crossed_book() -> None:
    connection = ConnectionId.new()
    value = with_monotonic(event(1, connection_id=connection, bid=102, ask=101), 10_000)

    assert gate().evaluate(value).issue is QualityIssue.CROSSED_BOOK


def test_rejects_stale_event() -> None:
    connection = ConnectionId.new()
    value = with_monotonic(event(1, connection_id=connection), 1)

    decision = BookTickerQualityGate(
        BookTickerQualityConfig(max_processing_age_ns=1_000),
        clock=lambda: MonotonicNanos(2_002),
    ).evaluate(value)

    assert decision.issue is QualityIssue.STALE


def test_equal_times_locked_book_and_update_jump_are_allowed() -> None:
    connection = ConnectionId.new()
    quality = gate()
    first = with_monotonic(
        event(1, connection_id=connection, event_time=1_000, transaction_time=999), 10_000
    )
    jumped = with_monotonic(
        event(
            100,
            connection_id=connection,
            event_time=1_000,
            transaction_time=999,
            bid=100,
            ask=100,
        ),
        10_000,
    )

    assert quality.evaluate(first).accepted is True
    assert quality.evaluate(jumped).accepted is True


def test_new_connection_resets_sequence_and_time_baselines() -> None:
    quality = gate()
    first_connection = ConnectionId.new()
    second_connection = ConnectionId.new()
    quality.evaluate(
        with_monotonic(event(100, connection_id=first_connection, event_time=2_000), 10_000)
    )

    decision = quality.evaluate(
        with_monotonic(event(1, connection_id=second_connection, event_time=1_000), 10_000)
    )

    assert decision.accepted is True
    assert quality.health is FeedHealth.HEALTHY


def test_parse_failure_degrades_gate() -> None:
    quality = gate()

    quality.mark_parse_failure()

    assert quality.health is FeedHealth.DEGRADED
    assert quality.last_issue is QualityIssue.PARSE_FAILURE


@pytest.mark.parametrize("value", [0, -1, 1.0, True])
def test_quality_config_rejects_invalid_age(value: object) -> None:
    with pytest.raises(ValueError):
        BookTickerQualityConfig(max_processing_age_ns=value)  # type: ignore[arg-type]
