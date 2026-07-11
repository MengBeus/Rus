"""Pure decoder from Binance raw JSON frames to normalized events."""

from __future__ import annotations

from typing import cast

import orjson

from quant_system.domain import EventId, EventMetadata, PriceTicks, QtyLots, UnixMillis
from quant_system.domain.errors import DomainError
from quant_system.market_infrastructure import RawFrame

from .errors import InvalidPayloadError, UnexpectedStreamEventError
from .models import BookTickerEvent, BookTickerRules, BookTickerUpdateId

NORMALIZED_SOURCE = "binance.usdm.book_ticker.normalized"
_REQUIRED_FIELDS = frozenset({"e", "u", "E", "T", "s", "ps", "b", "B", "a", "A", "st"})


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


class BookTickerDecoder:
    """Validate and normalize raw Binance bookTicker frames."""

    def __init__(self, rules: BookTickerRules) -> None:
        if not isinstance(rules, BookTickerRules):
            raise TypeError("rules must be BookTickerRules")
        self._rules = rules

    def decode(self, raw_frame: RawFrame) -> BookTickerEvent:
        """Decode one frame or raise a typed market-data error."""

        if not isinstance(raw_frame, RawFrame):
            raise TypeError("raw_frame must be RawFrame")

        payload = _object_payload(raw_frame.text)
        _require_fields(payload)

        event_type = _string_field(payload, "e")
        symbol = _string_field(payload, "s")
        pair = _string_field(payload, "ps")
        symbol_type = _integer_field(payload, "st")
        self._validate_identity(event_type, symbol, pair, symbol_type)

        update_id_value = _integer_field(payload, "u")
        event_time_value = _integer_field(payload, "E")
        transaction_time_value = _integer_field(payload, "T")

        try:
            bid_price = PriceTicks.from_decimal(_string_field(payload, "b"), self._rules.tick_size)
            bid_quantity = QtyLots.from_decimal(_string_field(payload, "B"), self._rules.step_size)
            ask_price = PriceTicks.from_decimal(_string_field(payload, "a"), self._rules.tick_size)
            ask_quantity = QtyLots.from_decimal(_string_field(payload, "A"), self._rules.step_size)
        except DomainError as exc:
            raise InvalidPayloadError(f"invalid fixed-point field: {exc}") from exc

        metadata = EventMetadata(
            schema_version=1,
            event_id=EventId.new(),
            correlation_id=raw_frame.metadata.correlation_id,
            source=NORMALIZED_SOURCE,
            connection_id=raw_frame.metadata.connection_id,
            exchange_time=UnixMillis(event_time_value),
            received_time=raw_frame.metadata.received_time,
            monotonic_time=raw_frame.metadata.monotonic_time,
        )
        return BookTickerEvent(
            metadata=metadata,
            update_id=BookTickerUpdateId(update_id_value),
            symbol=symbol,
            pair=pair,
            bid_price=bid_price,
            bid_quantity=bid_quantity,
            ask_price=ask_price,
            ask_quantity=ask_quantity,
            transaction_time=UnixMillis(transaction_time_value),
        )

    def _validate_identity(
        self,
        event_type: str,
        symbol: str,
        pair: str,
        symbol_type: int,
    ) -> None:
        expected = self._rules
        if event_type != "bookTicker":
            raise UnexpectedStreamEventError(f"unexpected event type: {event_type}")
        if symbol != expected.symbol:
            raise UnexpectedStreamEventError(f"unexpected symbol: {symbol}")
        if pair != expected.pair:
            raise UnexpectedStreamEventError(f"unexpected pair: {pair}")
        if symbol_type != expected.symbol_type:
            raise UnexpectedStreamEventError(f"unexpected symbol type: {symbol_type}")
