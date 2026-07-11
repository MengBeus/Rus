from __future__ import annotations

import asyncio
import threading
from decimal import Decimal

import pytest

from quant_system.market_data import BookTickerRules
from quant_system.order_book import (
    DepthSnapshotConfig,
    DepthSnapshotLoader,
    DepthSnapshotPayloadError,
    DepthSnapshotTransportError,
)


def rules() -> BookTickerRules:
    return BookTickerRules(
        symbol="BTCUSDT",
        pair="BTCUSDT",
        tick_size=Decimal("0.1"),
        step_size=Decimal("0.001"),
    )


def payload() -> dict[str, object]:
    return {
        "lastUpdateId": 100,
        "E": 1_700_000_000_010,
        "T": 1_700_000_000_009,
        "bids": [["60000.1", "1.000"], ["60000.0", "2.000"]],
        "asks": [["60000.2", "3.000"], ["60000.3", "4.000"]],
    }


class FakeProvider:
    def __init__(self, result: object = None, error: Exception | None = None) -> None:
        self.result = result
        self.error = error
        self.calls: list[tuple[str, int]] = []
        self.thread_id: int | None = None

    def fetch(self, symbol: str, limit: int) -> object:
        self.thread_id = threading.get_ident()
        self.calls.append((symbol, limit))
        if self.error is not None:
            raise self.error
        return self.result


def load(value: object):  # type: ignore[no-untyped-def]
    return asyncio.run(DepthSnapshotLoader(provider=FakeProvider(value)).load("btcusdt", rules()))


def test_loads_and_normalizes_1000_level_snapshot() -> None:
    value = payload()
    value["bids"] = [("60000.1", "1.000"), ("60000.0", "2.000")]
    provider = FakeProvider(value)

    snapshot = asyncio.run(DepthSnapshotLoader(provider=provider).load(" btcusdt ", rules()))

    assert provider.calls == [("BTCUSDT", 1_000)]
    assert snapshot.symbol == "BTCUSDT"
    assert snapshot.last_update_id.value == 100
    assert [level.price.value for level in snapshot.bids] == [600_001, 600_000]
    assert [level.quantity.value for level in snapshot.asks] == [3_000, 4_000]
    assert snapshot.metadata.exchange_time is not None
    assert snapshot.metadata.exchange_time.value == 1_700_000_000_010


def test_sdk_fetch_runs_in_worker_thread() -> None:
    async def scenario() -> None:
        event_loop_thread = threading.get_ident()
        provider = FakeProvider(payload())

        await DepthSnapshotLoader(provider=provider).load("BTCUSDT", rules())

        assert provider.thread_id is not None
        assert provider.thread_id != event_loop_thread

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("lastUpdateId", True),
        ("E", -1),
        ("T", "1"),
        ("bids", []),
        ("asks", "bad"),
        ("bids", [["60000.15", "1.000"]]),
        ("asks", [["60000.2", "0.0005"]]),
        ("bids", [["60000.1", "0"]]),
    ],
)
def test_rejects_invalid_snapshot_fields(field: str, value: object) -> None:
    value_payload = payload()
    value_payload[field] = value

    with pytest.raises(DepthSnapshotPayloadError):
        load(value_payload)


def test_rejects_duplicate_prices() -> None:
    value = payload()
    value["bids"] = [["60000.1", "1.000"], ["60000.1", "2.000"]]

    with pytest.raises(DepthSnapshotPayloadError, match="duplicate"):
        load(value)


def test_rejects_crossed_snapshot() -> None:
    value = payload()
    value["bids"] = [["60000.4", "1.000"]]

    with pytest.raises(DepthSnapshotPayloadError, match="crossed"):
        load(value)


def test_maps_provider_error() -> None:
    async def scenario() -> None:
        loader = DepthSnapshotLoader(provider=FakeProvider(error=TimeoutError("slow")))
        with pytest.raises(DepthSnapshotTransportError, match="TimeoutError"):
            await loader.load("BTCUSDT", rules())

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("base_url", "http://fapi.binance.com"),
        ("timeout_ms", 0),
        ("retries", -1),
        ("backoff_ms", -1),
        ("limit", 42),
    ],
)
def test_rejects_invalid_snapshot_config(field: str, value: object) -> None:
    with pytest.raises(ValueError):
        DepthSnapshotConfig(**{field: value})  # type: ignore[arg-type]
