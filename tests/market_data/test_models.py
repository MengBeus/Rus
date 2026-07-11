from __future__ import annotations

from decimal import Decimal

import pytest

from quant_system.market_data import BookTickerRules, BookTickerUpdateId


def test_rules_normalize_instrument_names() -> None:
    value = BookTickerRules(
        symbol=" btcusdt ",
        pair="btcusdt",
        tick_size=Decimal("0.1"),
        step_size=Decimal("0.001"),
    )

    assert value.symbol == "BTCUSDT"
    assert value.pair == "BTCUSDT"


@pytest.mark.parametrize("value", [Decimal("0"), Decimal("-0.1"), Decimal("NaN"), "0.1"])
def test_rules_reject_invalid_quantums(value: object) -> None:
    with pytest.raises(ValueError):
        BookTickerRules(
            symbol="BTCUSDT",
            pair="BTCUSDT",
            tick_size=value,  # type: ignore[arg-type]
            step_size=Decimal("0.001"),
        )


@pytest.mark.parametrize("value", [-1, 1.0, True])
def test_update_id_rejects_invalid_values(value: object) -> None:
    with pytest.raises(ValueError):
        BookTickerUpdateId(value)  # type: ignore[arg-type]
