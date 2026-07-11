"""Pure decoder for Binance incremental depth frames."""

from __future__ import annotations

from typing import cast

import orjson

from quant_system.domain import EventId, EventMetadata, PriceTicks, QtyLots, UnixMillis
from quant_system.domain.errors import DomainError
from quant_system.market_infrastructure import RawFrame

from ..errors import InvalidPayloadError, UnexpectedStreamEventError
from ..models import BookTickerRules
from .models import DepthLevel, DepthUpdateEvent, DepthUpdateId

NORMALIZED_SOURCE = "binance.usdm.depth_100ms.normalized"
_REQUIRED_FIELDS = frozenset({"e", "E", "T", "s", "ps", "U", "u", "pu", "b", "a", "st"})


def _object_payload(text: str) -> dict[str, object]:
    try:
        decoded: object = orjson.loads(text)
    except orjson.JSONDecodeError as exc:
        raise InvalidPayloadError("payload is not valid JSON") from exc
    if not isinstance(decoded, dict):
        raise InvalidPayloadError("payload must be a JSON object")
    if not all(isinstance(key, str) for key in decoded):
        raise InvalidPayloadError("payload keys must be strings")
    return cast(dict[str, object], decoded)


def _require_fields(payload: dict[str, object]) -> None:
    missing = sorted(_REQUIRED_FIELDS.difference(payload))
    if missing:
        raise InvalidPayloadError(f"payload is missing required fields: {', '.join(missing)}")


def _string_field(payload: dict[str, object], name: str) -> str:
    value = payload[name]
    if not isinstance(value, str) or not value:
        raise InvalidPayloadError(f"field {name} must be a non-empty string")
    return value


def _integer_field(payload: dict[str, object], name: str) -> int:
    value = payload[name]
    if type(value) is not int or value < 0:
        raise InvalidPayloadError(f"field {name} must be a non-negative integer")
    return value


class DepthUpdateDecoder:
    """Validate and normalize raw Binance depthUpdate frames."""

    def __init__(self, rules: BookTickerRules) -> None:
        if not isinstance(rules, BookTickerRules):
            raise TypeError("rules must be BookTickerRules")
        self._rules = rules

    def decode(self, raw_frame: RawFrame) -> DepthUpdateEvent:
        if not isinstance(raw_frame, RawFrame):
            raise TypeError("raw_frame must be RawFrame")
        payload = _object_payload(raw_frame.text)
        _require_fields(payload)
        self._validate_identity(payload)

        first_update_id = _integer_field(payload, "U")
        final_update_id = _integer_field(payload, "u")
        if first_update_id > final_update_id:
            raise InvalidPayloadError("field U must not exceed field u")

        event_time = _integer_field(payload, "E")
        transaction_time = _integer_field(payload, "T")
        metadata = EventMetadata(
            schema_version=1,
            event_id=EventId.new(),
            correlation_id=raw_frame.metadata.correlation_id,
            source=NORMALIZED_SOURCE,
            connection_id=raw_frame.metadata.connection_id,
            exchange_time=UnixMillis(event_time),
            received_time=raw_frame.metadata.received_time,
            monotonic_time=raw_frame.metadata.monotonic_time,
        )
        return DepthUpdateEvent(
            metadata=metadata,
            first_update_id=DepthUpdateId(first_update_id),
            final_update_id=DepthUpdateId(final_update_id),
            previous_final_update_id=DepthUpdateId(_integer_field(payload, "pu")),
            symbol=_string_field(payload, "s"),
            pair=_string_field(payload, "ps"),
            bids=self._levels(payload["b"], field="b"),
            asks=self._levels(payload["a"], field="a"),
            transaction_time=UnixMillis(transaction_time),
        )

    def _validate_identity(self, payload: dict[str, object]) -> None:
        expected = self._rules
        actual = (
            _string_field(payload, "e"),
            _string_field(payload, "s"),
            _string_field(payload, "ps"),
            _integer_field(payload, "st"),
        )
        wanted = ("depthUpdate", expected.symbol, expected.pair, expected.symbol_type)
        if actual != wanted:
            raise UnexpectedStreamEventError(
                "depth event identity does not match configured instrument"
            )

    def _levels(self, value: object, *, field: str) -> tuple[DepthLevel, ...]:
        if not isinstance(value, list):
            raise InvalidPayloadError(f"field {field} must be a list")
        levels: list[DepthLevel] = []
        for index, raw_level in enumerate(value):
            if not isinstance(raw_level, list) or len(raw_level) != 2:
                raise InvalidPayloadError(f"field {field}[{index}] must contain price and quantity")
            price, quantity = raw_level
            if not isinstance(price, str) or not isinstance(quantity, str):
                raise InvalidPayloadError(f"field {field}[{index}] values must be strings")
            try:
                levels.append(
                    DepthLevel(
                        price=PriceTicks.from_decimal(price, self._rules.tick_size),
                        quantity=QtyLots.from_decimal(quantity, self._rules.step_size),
                    )
                )
            except DomainError as exc:
                raise InvalidPayloadError(
                    f"invalid fixed-point level {field}[{index}]: {exc}"
                ) from exc
        return tuple(levels)
