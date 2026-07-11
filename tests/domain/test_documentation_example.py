from decimal import Decimal

from quant_system.domain import ConnectionId, EventMetadata, PriceTicks, QtyLots, UnixMillis


def test_documented_btcusdt_example() -> None:
    price = PriceTicks.from_decimal("60000.1", Decimal("0.1"))
    quantity = QtyLots.from_decimal("0.003", Decimal("0.001"))
    metadata = EventMetadata.create(
        source="binance.market.depth",
        connection_id=ConnectionId.new(),
        exchange_time=UnixMillis(1_700_000_000_000),
    )

    assert price.value == 600_001
    assert quantity.value == 3
    assert metadata.schema_version == 1
