import pytest

from quant_system.domain import InvalidTimestampError, MonotonicNanos, UnixMillis, UnixNanos


@pytest.mark.parametrize("timestamp_type", [UnixMillis, UnixNanos, MonotonicNanos])
@pytest.mark.parametrize("value", [-1, True, 1.5])
def test_timestamps_reject_invalid_values(timestamp_type: type[object], value: object) -> None:
    with pytest.raises(InvalidTimestampError):
        timestamp_type(value)  # type: ignore[call-arg]


def test_local_utc_time_is_available_in_nanoseconds() -> None:
    assert UnixNanos.now().value > 0


def test_monotonic_clock_does_not_move_backwards() -> None:
    first = MonotonicNanos.now()
    second = MonotonicNanos.now()

    assert second.value >= first.value


def test_timestamp_types_are_not_equal_even_with_same_value() -> None:
    assert UnixMillis(1) != UnixNanos(1)
    assert UnixNanos(1) != MonotonicNanos(1)
