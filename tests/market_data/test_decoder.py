from __future__ import annotations

from dataclasses import FrozenInstanceError
from decimal import Decimal

import orjson
import pytest

from quant_system.domain import (
    ConnectionId,
    CorrelationId,
    EventId,
    EventMetadata,
    MonotonicNanos,
    UnixNanos,
)
from quant_system.market_data import (
    BookTickerDecoder,
    BookTickerRules,
    InvalidPayloadError,
    UnexpectedStreamEventError,
)
from quant_system.market_infrastructure import RawFrame


def rules() -> BookTickerRules:
    return BookTickerRules(
        symbol="btcusdt",
        pair="btcusdt",
        tick_size=Decimal("0.1"),
        step_size=Decimal("0.001"),
    )


def payload() -> dict[str, object]:
    return {
        "e": "bookTicker",
        "u": 4_009_002_17,
        "E": 1_700_000_000_010,
        "T": 1_700_000_000_009,
        "s": "BTCUSDT",
        "ps": "BTCUSDT",
        "b": "64225.8",
        "B": "1.784",
        "a": "64225.9",
        "A": "7.982",
        "st": 1,
    }


def raw_frame(value: object | None = None) -> RawFrame:
    text = orjson.dumps(payload() if value is None else value).decode()
    return RawFrame(
        text=text,
        metadata=EventMetadata(
            schema_version=1,
            event_id=EventId.new(),
            correlation_id=CorrelationId.new(),
            source="binance.usdm.book_ticker",
            connection_id=ConnectionId.new(),
            exchange_time=None,
            received_time=UnixNanos(1_700_000_000_020_000_000),
            monotonic_time=MonotonicNanos(123_456),
        ),
    )


def test_decodes_book_ticker_and_ignores_extra_fields() -> None:
    message = payload()
    message["futureField"] = {"ignored": True}
    raw = raw_frame(message)

    event = BookTickerDecoder(rules()).decode(raw)

    assert event.update_id.value == 400_900_217
    assert event.symbol == "BTCUSDT"
    assert event.pair == "BTCUSDT"
    assert event.bid_price.value == 642_258
    assert event.bid_quantity.value == 1_784
    assert event.ask_price.value == 642_259
    assert event.ask_quantity.value == 7_982
    assert event.transaction_time.value == 1_700_000_000_009
    assert event.metadata.exchange_time is not None
    assert event.metadata.exchange_time.value == 1_700_000_000_010
    assert event.metadata.event_id != raw.metadata.event_id
    assert event.metadata.correlation_id == raw.metadata.correlation_id
    assert event.metadata.connection_id == raw.metadata.connection_id
    assert event.metadata.received_time == raw.metadata.received_time
    assert event.metadata.monotonic_time == raw.metadata.monotonic_time
    assert event.metadata.source == "binance.usdm.book_ticker.normalized"
    assert not hasattr(event, "__dict__")
    with pytest.raises(FrozenInstanceError):
        event.symbol = "ETHUSDT"  # type: ignore[misc]


@pytest.mark.parametrize("text", ["not-json", "[]", "null", '"text"'])
def test_rejects_invalid_or_non_object_json(text: str) -> None:
    raw = raw_frame()
    invalid = RawFrame(text=text, metadata=raw.metadata)

    with pytest.raises(InvalidPayloadError):
        BookTickerDecoder(rules()).decode(invalid)


def test_rejects_missing_required_field() -> None:
    message = payload()
    del message["E"]

    with pytest.raises(InvalidPayloadError, match="E"):
        BookTickerDecoder(rules()).decode(raw_frame(message))


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("u", True),
        ("E", "1700000000010"),
        ("T", -1),
        ("st", False),
        ("b", 64225.8),
        ("B", None),
        ("a", ""),
        ("A", 1),
    ],
)
def test_rejects_wrong_field_types(field: str, value: object) -> None:
    message = payload()
    message[field] = value

    with pytest.raises(InvalidPayloadError):
        BookTickerDecoder(rules()).decode(raw_frame(message))


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("e", "depthUpdate"),
        ("s", "ETHUSDT"),
        ("ps", "ETHUSDT"),
        ("st", 2),
    ],
)
def test_rejects_unexpected_stream_identity(field: str, value: object) -> None:
    message = payload()
    message[field] = value

    with pytest.raises(UnexpectedStreamEventError):
        BookTickerDecoder(rules()).decode(raw_frame(message))


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("b", "0"),
        ("a", "-1"),
        ("B", "-0.001"),
        ("A", "0.0005"),
        ("b", "64225.85"),
    ],
)
def test_rejects_invalid_or_inexact_fixed_point_values(field: str, value: str) -> None:
    message = payload()
    message[field] = value

    with pytest.raises(InvalidPayloadError, match="fixed-point"):
        BookTickerDecoder(rules()).decode(raw_frame(message))
