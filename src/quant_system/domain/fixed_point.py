"""Exact fixed-point value objects used by the trading domain."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation, localcontext

from .errors import InvalidValueError, PrecisionError

type DecimalInput = str | Decimal


def _require_int(value: object, *, name: str) -> int:
    if type(value) is not int:
        raise InvalidValueError(f"{name} must be an int, got {type(value).__name__}")
    return value


def _as_decimal(value: DecimalInput, *, name: str) -> Decimal:
    if isinstance(value, Decimal):
        result = value
    elif isinstance(value, str):
        if not value.strip():
            raise InvalidValueError(f"{name} must not be empty")
        try:
            result = Decimal(value)
        except InvalidOperation as exc:
            raise InvalidValueError(f"{name} is not a valid decimal") from exc
    else:
        raise InvalidValueError(f"{name} must be str or Decimal, got {type(value).__name__}")

    if not result.is_finite():
        raise InvalidValueError(f"{name} must be finite")
    return result


def _precision_for(*values: Decimal, integer: int | None = None) -> int:
    digits = sum(len(value.as_tuple().digits) for value in values)
    exponents = 0
    for value in values:
        exponent = value.as_tuple().exponent
        if isinstance(exponent, int):
            exponents += abs(exponent)
    integer_digits = len(str(abs(integer))) if integer is not None else 0
    return max(50, digits + exponents + integer_digits + 10)


def _decimal_to_units(value: DecimalInput, quantum: DecimalInput) -> int:
    decimal_value = _as_decimal(value, name="value")
    decimal_quantum = _as_decimal(quantum, name="quantum")
    if decimal_quantum <= 0:
        raise InvalidValueError("quantum must be greater than zero")

    with localcontext() as context:
        context.prec = _precision_for(decimal_value, decimal_quantum)
        quotient = decimal_value / decimal_quantum
        integral = quotient.to_integral_value()

    if quotient != integral:
        raise PrecisionError(
            f"value {decimal_value} is not an exact multiple of quantum {decimal_quantum}"
        )
    return int(integral)


def _units_to_decimal(units: int, quantum: DecimalInput) -> Decimal:
    integer_units = _require_int(units, name="units")
    decimal_quantum = _as_decimal(quantum, name="quantum")
    if decimal_quantum <= 0:
        raise InvalidValueError("quantum must be greater than zero")

    with localcontext() as context:
        context.prec = _precision_for(decimal_quantum, integer=integer_units)
        return Decimal(integer_units) * decimal_quantum


@dataclass(frozen=True, slots=True)
class PriceTicks:
    """A strictly positive price expressed as a number of exchange ticks."""

    value: int

    def __post_init__(self) -> None:
        value = _require_int(self.value, name="PriceTicks.value")
        if value <= 0:
            raise InvalidValueError("PriceTicks.value must be greater than zero")

    @classmethod
    def from_decimal(cls, value: DecimalInput, tick_size: DecimalInput) -> PriceTicks:
        return cls(_decimal_to_units(value, tick_size))

    def to_decimal(self, tick_size: DecimalInput) -> Decimal:
        return _units_to_decimal(self.value, tick_size)


@dataclass(frozen=True, slots=True)
class QtyLots:
    """A non-negative quantity expressed as a number of exchange lot steps."""

    value: int

    def __post_init__(self) -> None:
        value = _require_int(self.value, name="QtyLots.value")
        if value < 0:
            raise InvalidValueError("QtyLots.value must not be negative")

    @classmethod
    def from_decimal(cls, value: DecimalInput, step_size: DecimalInput) -> QtyLots:
        return cls(_decimal_to_units(value, step_size))

    def to_decimal(self, step_size: DecimalInput) -> Decimal:
        return _units_to_decimal(self.value, step_size)


@dataclass(frozen=True, slots=True)
class MoneyUnits:
    """A signed monetary value expressed in caller-supplied fixed units."""

    value: int

    def __post_init__(self) -> None:
        _require_int(self.value, name="MoneyUnits.value")

    @classmethod
    def from_decimal(cls, value: DecimalInput, quantum: DecimalInput) -> MoneyUnits:
        return cls(_decimal_to_units(value, quantum))

    def to_decimal(self, quantum: DecimalInput) -> Decimal:
        return _units_to_decimal(self.value, quantum)


@dataclass(frozen=True, slots=True)
class BasisPoints:
    """A signed ratio where one basis point equals a fraction of 0.0001."""

    value: int

    def __post_init__(self) -> None:
        _require_int(self.value, name="BasisPoints.value")

    @classmethod
    def from_fraction(cls, value: DecimalInput) -> BasisPoints:
        return cls(_decimal_to_units(value, Decimal("0.0001")))

    def to_fraction(self) -> Decimal:
        return _units_to_decimal(self.value, Decimal("0.0001"))
