from __future__ import annotations

from decimal import Decimal

from quant_system.domain import (
    ConnectionId,
    EventMetadata,
    PriceTicks,
    QtyLots,
    UnixMillis,
)
from quant_system.market_data import (
    BookTickerRules,
    DepthLevel,
    DepthUpdateEvent,
    DepthUpdateId,
)
from quant_system.market_data.depth.__main__ import _format_event


def test_format_event_shows_ids_counts_and_first_levels() -> None:
    rules = BookTickerRules(
        symbol="BTCUSDT",
        pair="BTCUSDT",
        tick_size=Decimal("0.1"),
        step_size=Decimal("0.001"),
    )
    level = DepthLevel(PriceTicks(100), QtyLots(1))
    value = DepthUpdateEvent(
        metadata=EventMetadata.create(
            source="binance.usdm.depth_100ms.normalized",
            connection_id=ConnectionId.new(),
            exchange_time=UnixMillis(1_000),
        ),
        first_update_id=DepthUpdateId(100),
        final_update_id=DepthUpdateId(102),
        previous_final_update_id=DepthUpdateId(99),
        symbol="BTCUSDT",
        pair="BTCUSDT",
        bids=(level,),
        asks=(level,),
        transaction_time=UnixMillis(999),
    )

    output = _format_event(value, rules)

    assert "U=100 u=102 pu=99" in output
    assert "bids=1 asks=1" in output
    assert "first_bid=10.0@0.001" in output
    assert "continuity=healthy" in output
