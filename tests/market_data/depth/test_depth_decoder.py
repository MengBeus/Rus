from __future__ import annotations

from dataclasses import FrozenInstanceError
from decimal import Decimal

import orjson
import pytest

from quant_system.domain import ConnectionId, EventMetadata
from quant_system.market_data import (
    BookTickerRules,
    DepthUpdateDecoder,
    InvalidPayloadError,
    UnexpectedStreamEventError,
)
from quant_system.market_infrastructure import RawFrame


def rules() -> BookTickerRules:
    return BookTickerRules(
        symbol="BTCUSDT",
        pair="BTCUSDT",
        tick_size=Decimal("0.1"),
        step_size=Decimal("0.001"),
    )


def payload() -> dict[str, object]:
    return {
        "e": "depthUpdate",
        "E": 1_700_000_000_010,
        "T": 1_700_000_000_009,
        "s": "BTCUSDT",
        "ps": "BTCUSDT",
        "U": 100,
        "u": 102,
        "pu": 99,
        "b": [["60000.1", "0.003"], ["60000.0", "0.000"]],
        "a": [["60000.2", "0.004"]],
        "st": 1,
    }


def raw(value: object) -> RawFrame:
    return RawFrame(
        text=orjson.dumps(value).decode(),
        metadata=EventMetadata.create(
            source="binance.usdm.depth_100ms",
            connection_id=ConnectionId.new(),
        ),
    )


def test_decodes_multiple_levels_and_zero_quantity() -> None:
    message = payload()
    message["future"] = "ignored"
    source = raw(message)

    event = DepthUpdateDecoder(rules()).decode(source)

    assert event.first_update_id.value == 100
    assert event.final_update_id.value == 102
    assert event.previous_final_update_id.value == 99
    assert [level.price.value for level in event.bids] == [600_001, 600_000]
    assert [level.quantity.value for level in event.bids] == [3, 0]
    assert event.asks[0].price.value == 600_002
    assert event.asks[0].quantity.value == 4
    assert event.transaction_time.value == 1_700_000_000_009
    assert event.metadata.exchange_time is not None
    assert event.metadata.exchange_time.value == 1_700_000_000_010
    assert event.metadata.event_id != source.metadata.event_id
    assert event.metadata.correlation_id == source.metadata.correlation_id
    assert event.metadata.connection_id == source.metadata.connection_id
    assert event.metadata.source == "binance.usdm.depth_100ms.normalized"
    assert not hasattr(event, "__dict__")
    with pytest.raises(FrozenInstanceError):
        event.symbol = "ETHUSDT"  # type: ignore[misc]


def test_allows_empty_sides() -> None:
    message = payload()
    message["b"] = []
    message["a"] = []

    event = DepthUpdateDecoder(rules()).decode(raw(message))

    assert event.bids == ()
    assert event.asks == ()


@pytest.mark.parametrize("text", ["not-json", "[]", "null"])
def test_rejects_invalid_json_shape(text: str) -> None:
    frame = raw(payload())
    invalid = RawFrame(text=text, metadata=frame.metadata)

    with pytest.raises(InvalidPayloadError):
        DepthUpdateDecoder(rules()).decode(invalid)


def test_rejects_missing_field() -> None:
    message = payload()
    del message["pu"]

    with pytest.raises(InvalidPayloadError, match="pu"):
        DepthUpdateDecoder(rules()).decode(raw(message))


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("e", "bookTicker"),
        ("s", "ETHUSDT"),
        ("ps", "ETHUSDT"),
        ("st", 2),
    ],
)
def test_rejects_unexpected_identity(field: str, value: object) -> None:
    message = payload()
    message[field] = value

    with pytest.raises(UnexpectedStreamEventError):
        DepthUpdateDecoder(rules()).decode(raw(message))


@pytest.mark.parametrize(
    ("field", "value"),
    [("U", True), ("u", "102"), ("pu", -1), ("E", False), ("T", None)],
)
def test_rejects_invalid_integer_fields(field: str, value: object) -> None:
    message = payload()
    message[field] = value

    with pytest.raises(InvalidPayloadError):
        DepthUpdateDecoder(rules()).decode(raw(message))


def test_rejects_first_update_after_final_update() -> None:
    message = payload()
    message["U"] = 103

    with pytest.raises(InvalidPayloadError, match="U"):
        DepthUpdateDecoder(rules()).decode(raw(message))


@pytest.mark.parametrize(
    ("field", "levels"),
    [
        ("b", "bad"),
        ("a", [["60000.2"]]),
        ("b", [[60000.1, "0.003"]]),
        ("a", [["60000.2", 0.004]]),
        ("b", [["60000.15", "0.003"]]),
        ("a", [["60000.2", "0.0005"]]),
        ("b", [["0", "1.000"]]),
        ("a", [["60000.2", "-0.001"]]),
    ],
)
def test_rejects_invalid_levels(field: str, levels: object) -> None:
    message = payload()
    message[field] = levels

    with pytest.raises(InvalidPayloadError):
        DepthUpdateDecoder(rules()).decode(raw(message))
