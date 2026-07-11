from __future__ import annotations

from dataclasses import FrozenInstanceError

import pytest

from quant_system.domain import ConnectionId, EventMetadata, PriceTicks, QtyLots, UnixMillis
from quant_system.market_data.depth import (
    DepthLevel,
    DepthUpdateEvent,
    DepthUpdateId,
)
from quant_system.order_book import (
    DepthSnapshot,
    OrderBookSequenceError,
    OrderBookStateError,
    OrderBookStatus,
    PrimaryOrderBook,
    PrimaryOrderBookConfig,
    ShadowRecoveryBook,
)


def level(price: int, quantity: int) -> DepthLevel:
    return DepthLevel(PriceTicks(price), QtyLots(quantity))


def rest_snapshot(
    *,
    last_update_id: int = 100,
    bids: tuple[DepthLevel, ...] | None = None,
    asks: tuple[DepthLevel, ...] | None = None,
) -> DepthSnapshot:
    return DepthSnapshot(
        metadata=EventMetadata.create(
            source="binance.usdm.depth_snapshot",
            exchange_time=UnixMillis(1_000),
        ),
        symbol="BTCUSDT",
        last_update_id=DepthUpdateId(last_update_id),
        bids=bids or (level(100, 10), level(99, 20)),
        asks=asks or (level(101, 30), level(102, 40)),
        transaction_time=UnixMillis(999),
    )


def update(
    first: int,
    final: int,
    previous: int,
    *,
    connection: ConnectionId,
    bids: tuple[DepthLevel, ...] = (),
    asks: tuple[DepthLevel, ...] = (),
) -> DepthUpdateEvent:
    return DepthUpdateEvent(
        metadata=EventMetadata.create(
            source="binance.usdm.depth_100ms.normalized",
            connection_id=connection,
            exchange_time=UnixMillis(1_001 + final),
        ),
        first_update_id=DepthUpdateId(first),
        final_update_id=DepthUpdateId(final),
        previous_final_update_id=DepthUpdateId(previous),
        symbol="BTCUSDT",
        pair="BTCUSDT",
        bids=bids,
        asks=asks,
        transaction_time=UnixMillis(1_000 + final),
    )


def ready_book() -> tuple[PrimaryOrderBook, ConnectionId, DepthUpdateEvent]:
    connection = ConnectionId.new()
    bridge = update(95, 105, 94, connection=connection)
    book = PrimaryOrderBook()
    book.load_snapshot(rest_snapshot())
    book.apply_bridge(bridge)
    return book, connection, bridge


def test_load_and_bridge_publish_ready_snapshot() -> None:
    book, _, bridge = ready_book()

    snapshot = book.snapshot(bridge)

    assert book.status is OrderBookStatus.READY
    assert snapshot.best_bid.value == 100
    assert snapshot.best_ask.value == 101
    assert snapshot.spread.value == 1
    assert snapshot.last_update_id.value == 105
    assert snapshot.imbalance.bid_lots == 30
    assert snapshot.imbalance.ask_lots == 70
    assert snapshot.imbalance.signed_numerator == -40
    assert snapshot.imbalance.denominator == 100
    assert not hasattr(snapshot, "__dict__")
    with pytest.raises(FrozenInstanceError):
        snapshot.symbol = "ETHUSDT"  # type: ignore[misc]


def test_update_adds_modifies_and_deletes_levels_atomically() -> None:
    book, connection, _ = ready_book()
    event = update(
        106,
        106,
        105,
        connection=connection,
        bids=(level(100, 0), level(98, 50), level(97, 0)),
        asks=(level(101, 25),),
    )

    book.apply(event)
    snapshot = book.snapshot(event)

    assert [entry.price.value for entry in snapshot.bids] == [99, 98]
    assert [entry.quantity.value for entry in snapshot.bids] == [20, 50]
    assert snapshot.asks[0].quantity.value == 25
    assert snapshot.last_update_id.value == 106


def test_wrong_previous_id_invalidates_book() -> None:
    book, connection, _ = ready_book()

    with pytest.raises(OrderBookSequenceError):
        book.apply(update(106, 106, 104, connection=connection))

    assert book.status is OrderBookStatus.INVALID
    with pytest.raises(OrderBookStateError):
        book.snapshot(update(106, 106, 105, connection=connection))


def test_connection_change_invalidates_book() -> None:
    book, _, _ = ready_book()

    with pytest.raises(OrderBookSequenceError):
        book.apply(update(106, 106, 105, connection=ConnectionId.new()))

    assert book.status is OrderBookStatus.INVALID


def test_crossed_update_is_atomic_and_invalidates() -> None:
    book, connection, _ = ready_book()
    digest_before = book.state_digest()

    with pytest.raises(OrderBookStateError, match="crossed"):
        book.apply(update(106, 106, 105, connection=connection, bids=(level(103, 1),)))

    assert book.state_digest() == digest_before
    assert book.status is OrderBookStatus.INVALID


def test_locked_book_has_zero_tick_spread() -> None:
    connection = ConnectionId.new()
    bridge = update(100, 101, 99, connection=connection)
    book = PrimaryOrderBook()
    book.load_snapshot(rest_snapshot(bids=(level(100, 1),), asks=(level(100, 1),)))
    book.apply_bridge(bridge)

    assert book.snapshot(bridge).spread.value == 0


def test_publishes_top_20_and_imbalance_uses_top_10() -> None:
    bids = tuple(level(1_000 - index, index + 1) for index in range(30))
    asks = tuple(level(1_001 + index, index + 1) for index in range(30))
    connection = ConnectionId.new()
    bridge = update(100, 101, 99, connection=connection)
    book = PrimaryOrderBook()
    book.load_snapshot(rest_snapshot(bids=bids, asks=asks))
    book.apply_bridge(bridge)

    snapshot = book.snapshot(bridge)

    assert len(snapshot.bids) == 20
    assert len(snapshot.asks) == 20
    assert [item.price.value for item in snapshot.bids] == list(range(1_000, 980, -1))
    assert [item.price.value for item in snapshot.asks] == list(range(1_001, 1_021))
    assert snapshot.imbalance.bid_lots == sum(range(1, 11))
    assert snapshot.imbalance.ask_lots == sum(range(1, 11))


def test_internal_depth_is_trimmed() -> None:
    bids = tuple(level(1_000 - index, 1) for index in range(30))
    asks = tuple(level(1_001 + index, 1) for index in range(30))
    connection = ConnectionId.new()
    bridge = update(100, 101, 99, connection=connection)
    book = PrimaryOrderBook(PrimaryOrderBookConfig(internal_depth=10, published_depth=5))
    book.load_snapshot(rest_snapshot(bids=bids, asks=asks))
    book.apply_bridge(bridge)

    snapshot = book.snapshot(bridge)
    assert [item.price.value for item in snapshot.bids] == [1_000, 999, 998, 997, 996]
    assert [item.price.value for item in snapshot.asks] == [1_001, 1_002, 1_003, 1_004, 1_005]


def test_shadow_digest_matches_and_detects_missing_event() -> None:
    connection = ConnectionId.new()
    bridge = update(95, 105, 94, connection=connection)
    second = update(106, 106, 105, connection=connection, bids=(level(100, 11),))
    snapshot = rest_snapshot()

    primary = PrimaryOrderBook()
    primary.load_snapshot(snapshot)
    primary.apply_bridge(bridge)
    primary.apply(second)

    assert ShadowRecoveryBook().replay(snapshot, (bridge, second)) == primary.state_digest()
    assert ShadowRecoveryBook().replay(snapshot, (bridge,)) != primary.state_digest()
