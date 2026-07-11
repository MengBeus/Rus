from dataclasses import FrozenInstanceError
from decimal import Decimal

import pytest
from hypothesis import given
from hypothesis import strategies as st

from quant_system.domain import (
    BasisPoints,
    InvalidValueError,
    MoneyUnits,
    PrecisionError,
    PriceTicks,
    QtyLots,
)


def test_price_ticks_converts_btcusdt_price_exactly() -> None:
    price = PriceTicks.from_decimal("60000.1", "0.1")

    assert price.value == 600_001
    assert price.to_decimal("0.1") == Decimal("60000.1")


def test_quantity_lots_allows_zero_and_converts_exactly() -> None:
    assert QtyLots(0).to_decimal("0.001") == Decimal("0.000")
    assert QtyLots.from_decimal("0.003", "0.001") == QtyLots(3)


def test_money_and_basis_points_allow_signed_values() -> None:
    assert MoneyUnits.from_decimal("-1.23", "0.01") == MoneyUnits(-123)
    assert MoneyUnits(-123).to_decimal("0.01") == Decimal("-1.23")
    assert BasisPoints.from_fraction("0.0025") == BasisPoints(25)
    assert BasisPoints(-25).to_fraction() == Decimal("-0.0025")


@pytest.mark.parametrize("value", [0, -1, True, 1.0])
def test_price_ticks_rejects_invalid_values(value: object) -> None:
    with pytest.raises(InvalidValueError):
        PriceTicks(value)  # type: ignore[arg-type]


@pytest.mark.parametrize("value", [-1, True, 1.0])
def test_quantity_lots_rejects_invalid_values(value: object) -> None:
    with pytest.raises(InvalidValueError):
        QtyLots(value)  # type: ignore[arg-type]


@pytest.mark.parametrize("quantum", ["0", "-0.1", "NaN", "Infinity", 0.1])
def test_invalid_quantum_is_rejected(quantum: object) -> None:
    with pytest.raises(InvalidValueError):
        PriceTicks.from_decimal("10", quantum)  # type: ignore[arg-type]


def test_float_input_is_rejected() -> None:
    with pytest.raises(InvalidValueError):
        MoneyUnits.from_decimal(1.25, "0.01")  # type: ignore[arg-type]


def test_implicit_rounding_is_rejected() -> None:
    with pytest.raises(PrecisionError):
        PriceTicks.from_decimal("60000.15", "0.1")


def test_fixed_point_values_are_immutable_and_slotted() -> None:
    price = PriceTicks(1)

    assert not hasattr(price, "__dict__")
    with pytest.raises(FrozenInstanceError):
        price.value = 2  # type: ignore[misc]


@given(
    units=st.integers(min_value=1, max_value=10**18),
    quantum=st.sampled_from(
        [Decimal("1"), Decimal("0.1"), Decimal("0.001"), Decimal("0.00000001")]
    ),
)
def test_price_ticks_decimal_round_trip(units: int, quantum: Decimal) -> None:
    original = PriceTicks(units)

    restored = PriceTicks.from_decimal(original.to_decimal(quantum), quantum)

    assert restored == original


@given(
    units=st.integers(min_value=-(10**18), max_value=10**18),
    quantum=st.sampled_from([Decimal("1"), Decimal("0.01"), Decimal("0.000001")]),
)
def test_money_decimal_round_trip(units: int, quantum: Decimal) -> None:
    original = MoneyUnits(units)

    restored = MoneyUnits.from_decimal(original.to_decimal(quantum), quantum)

    assert restored == original
