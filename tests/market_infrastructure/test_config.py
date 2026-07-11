from __future__ import annotations

import pytest

from quant_system.market_infrastructure import MarketStreamConfig, MarketStreamKind


def test_default_url_is_public_btcusdt_book_ticker() -> None:
    config = MarketStreamConfig()

    assert config.stream_url == ("wss://fstream.binance.com/public/ws/btcusdt@bookTicker")


def test_symbol_and_endpoint_are_normalized() -> None:
    config = MarketStreamConfig(symbol=" BTCUSDT ", endpoint="wss://example.test/ws/")

    assert config.symbol == "btcusdt"
    assert config.stream_url == "wss://example.test/ws/btcusdt@bookTicker"


def test_depth_url_and_source() -> None:
    config = MarketStreamConfig(symbol="BTCUSDT", stream=MarketStreamKind.DEPTH_100MS)

    assert config.stream_url == "wss://fstream.binance.com/public/ws/btcusdt@depth@100ms"
    assert config.source == "binance.usdm.depth_100ms"


@pytest.mark.parametrize(
    ("keyword", "value"),
    [
        ("symbol", "btc/usdt"),
        ("stream", "depth_100ms"),
        ("endpoint", "https://example.test"),
        ("receive_timeout", 0),
        ("open_timeout", -1),
        ("max_message_size", 0),
        ("max_queue", 0),
        ("retry_jitter", 1.1),
    ],
)
def test_invalid_config_fails_immediately(keyword: str, value: object) -> None:
    with pytest.raises(ValueError):
        MarketStreamConfig(**{keyword: value})  # type: ignore[arg-type]


def test_retry_delay_is_exponential_and_capped() -> None:
    config = MarketStreamConfig()

    assert [config.retry_delay(attempt) for attempt in range(7)] == [1, 2, 4, 8, 16, 30, 30]
