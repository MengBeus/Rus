from uuid import UUID, uuid1

import pytest

from quant_system.domain import (
    ConnectionId,
    CorrelationId,
    EventId,
    InvalidIdentifierError,
)


def test_identifiers_are_unique_uuid4_values() -> None:
    first = EventId.new()
    second = EventId.new()

    assert first != second
    assert first.value.version == 4
    assert UUID(str(first)) == first.value


def test_identifier_can_be_parsed_from_its_stable_string() -> None:
    original = CorrelationId.new()

    assert CorrelationId.parse(str(original)) == original


def test_identifier_types_do_not_compare_equal() -> None:
    value = EventId.new().value

    assert EventId(value) != CorrelationId(value)
    assert CorrelationId(value) != ConnectionId(value)


@pytest.mark.parametrize("value", ["", "not-a-uuid"])
def test_invalid_identifier_string_is_rejected(value: str) -> None:
    with pytest.raises(InvalidIdentifierError):
        EventId.parse(value)


def test_non_uuid4_identifier_is_rejected() -> None:
    with pytest.raises(InvalidIdentifierError):
        EventId(uuid1())
