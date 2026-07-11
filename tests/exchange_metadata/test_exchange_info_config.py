from __future__ import annotations

import pytest

from quant_system.exchange_metadata import ExchangeInfoConfig


def test_default_transport_settings() -> None:
    config = ExchangeInfoConfig()

    assert config.base_url == "https://fapi.binance.com"
    assert config.timeout_ms == 3_000
    assert config.retries == 3
    assert config.backoff_ms == 1_000


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("base_url", "http://fapi.binance.com"),
        ("timeout_ms", 0),
        ("retries", -1),
        ("backoff_ms", -1),
    ],
)
def test_rejects_invalid_config(field: str, value: object) -> None:
    with pytest.raises(ValueError):
        ExchangeInfoConfig(**{field: value})  # type: ignore[arg-type]
