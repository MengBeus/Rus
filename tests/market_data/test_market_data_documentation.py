from __future__ import annotations

from decimal import Decimal

from quant_system.domain import EventMetadata
from quant_system.market_data import BookTickerDecoder, BookTickerRules
from quant_system.market_infrastructure import RawFrame


def test_documented_decode_example() -> None:
    rules = BookTickerRules(
        symbol="BTCUSDT",
        pair="BTCUSDT",
        tick_size=Decimal("0.1"),
        step_size=Decimal("0.001"),
    )
    raw = RawFrame(
        text=(
            '{"e":"bookTicker","u":123,"E":1700000000010,"T":1700000000009,'
            '"s":"BTCUSDT","ps":"BTCUSDT","b":"60000.1","B":"0.003",'
            '"a":"60000.2","A":"0.004","st":1}'
        ),
        metadata=EventMetadata.create(source="binance.usdm.book_ticker"),
    )

    event = BookTickerDecoder(rules).decode(raw)

    assert event.bid_price.value == 600_001
    assert event.ask_price.value == 600_002
    assert event.bid_quantity.value == 3
    assert event.metadata.correlation_id == raw.metadata.correlation_id
