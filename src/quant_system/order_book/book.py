"""Primary and replay-only local order-book implementations."""

from __future__ import annotations

import hashlib
import heapq
from dataclasses import dataclass

from quant_system.domain import ConnectionId, EventId, EventMetadata, PriceTicks, QtyLots
from quant_system.market_data.depth import DepthLevel, DepthUpdateEvent, DepthUpdateId

from .errors import OrderBookSequenceError, OrderBookStateError
from .models import (
    DepthSnapshot,
    OrderBookImbalance,
    OrderBookSnapshot,
    OrderBookStatus,
    TickDistance,
)


@dataclass(frozen=True, slots=True)
class PrimaryOrderBookConfig:
    internal_depth: int = 1_000
    published_depth: int = 20
    imbalance_depth: int = 10

    def __post_init__(self) -> None:
        for name in ("internal_depth", "published_depth", "imbalance_depth"):
            value = getattr(self, name)
            if type(value) is not int or value <= 0:
                raise ValueError(f"{name} must be a positive integer")
        if self.published_depth > self.internal_depth:
            raise ValueError("published_depth must not exceed internal_depth")
        if self.imbalance_depth > self.internal_depth:
            raise ValueError("imbalance_depth must not exceed internal_depth")


class PrimaryOrderBook:
    """Mutable state owner that publishes only immutable READY snapshots."""

    def __init__(self, config: PrimaryOrderBookConfig | None = None) -> None:
        self._config = config or PrimaryOrderBookConfig()
        self._status = OrderBookStatus.SYNCING
        self._symbol: str | None = None
        self._last_update_id: int | None = None
        self._connection_id: ConnectionId | None = None
        self._bids: dict[int, int] = {}
        self._asks: dict[int, int] = {}
        self._bid_heap: list[int] = []
        self._ask_heap: list[int] = []

    @property
    def status(self) -> OrderBookStatus:
        return self._status

    @property
    def last_update_id(self) -> DepthUpdateId | None:
        return DepthUpdateId(self._last_update_id) if self._last_update_id is not None else None

    def load_snapshot(self, snapshot: DepthSnapshot) -> None:
        if not isinstance(snapshot, DepthSnapshot):
            raise TypeError("snapshot must be DepthSnapshot")
        self._symbol = snapshot.symbol
        self._last_update_id = snapshot.last_update_id.value
        self._connection_id = None
        self._bids = {level.price.value: level.quantity.value for level in snapshot.bids}
        self._asks = {level.price.value: level.quantity.value for level in snapshot.asks}
        self._trim(self._bids, reverse=True)
        self._trim(self._asks, reverse=False)
        self._rebuild_heaps()
        self._status = OrderBookStatus.SYNCING

    def apply_bridge(self, event: DepthUpdateEvent) -> None:
        if self._status is not OrderBookStatus.SYNCING or self._last_update_id is None:
            raise OrderBookStateError("book must contain a syncing snapshot")
        if not (event.first_update_id.value <= self._last_update_id <= event.final_update_id.value):
            self.invalidate()
            raise OrderBookSequenceError("event does not bridge the REST snapshot")
        self._apply_atomic(event, check_previous=False)
        self._connection_id = event.metadata.connection_id
        self._status = OrderBookStatus.READY

    def apply(self, event: DepthUpdateEvent) -> None:
        if self._status is not OrderBookStatus.READY or self._last_update_id is None:
            raise OrderBookStateError("book is not READY")
        if event.metadata.connection_id != self._connection_id:
            self.invalidate()
            raise OrderBookSequenceError("depth connection changed")
        if event.previous_final_update_id.value != self._last_update_id:
            self.invalidate()
            raise OrderBookSequenceError("depth sequence contains a gap")
        self._apply_atomic(event, check_previous=True)

    def invalidate(self) -> None:
        self._status = OrderBookStatus.INVALID

    def snapshot(self, event: DepthUpdateEvent) -> OrderBookSnapshot:
        if self._status is not OrderBookStatus.READY or self._last_update_id is None:
            raise OrderBookStateError("only a READY book can publish snapshots")
        bids = self._top_levels(self._bids, self._config.published_depth, reverse=True)
        asks = self._top_levels(self._asks, self._config.published_depth, reverse=False)
        self._clean_heaps()
        best_bid = PriceTicks(-self._bid_heap[0])
        best_ask = PriceTicks(self._ask_heap[0])
        imbalance_bids = self._top_levels(self._bids, self._config.imbalance_depth, reverse=True)
        imbalance_asks = self._top_levels(self._asks, self._config.imbalance_depth, reverse=False)
        metadata = EventMetadata(
            schema_version=1,
            event_id=EventId.new(),
            correlation_id=event.metadata.correlation_id,
            source="order_book.primary.snapshot",
            connection_id=event.metadata.connection_id,
            exchange_time=event.metadata.exchange_time,
            received_time=event.metadata.received_time,
            monotonic_time=event.metadata.monotonic_time,
        )
        return OrderBookSnapshot(
            metadata=metadata,
            status=OrderBookStatus.READY,
            symbol=self._require_symbol(),
            last_update_id=DepthUpdateId(self._last_update_id),
            bids=bids,
            asks=asks,
            best_bid=best_bid,
            best_ask=best_ask,
            spread=TickDistance(best_ask.value - best_bid.value),
            imbalance=OrderBookImbalance.from_totals(
                sum(level.quantity.value for level in imbalance_bids),
                sum(level.quantity.value for level in imbalance_asks),
            ),
        )

    def state_digest(self) -> str:
        """Return a deterministic digest for replay and shadow comparisons."""

        state = (
            self._symbol,
            self._last_update_id,
            tuple(sorted(self._bids.items(), reverse=True)),
            tuple(sorted(self._asks.items())),
        )
        return hashlib.blake2b(repr(state).encode(), digest_size=16).hexdigest()

    def _apply_atomic(self, event: DepthUpdateEvent, *, check_previous: bool) -> None:
        if event.symbol != self._require_symbol():
            self.invalidate()
            raise OrderBookStateError("depth event symbol doesn't match the book")
        if check_previous and event.final_update_id.value <= (self._last_update_id or -1):
            self.invalidate()
            raise OrderBookSequenceError("depth update ID did not advance")

        bids = self._bids.copy()
        asks = self._asks.copy()
        self._apply_levels(bids, event.bids)
        self._apply_levels(asks, event.asks)
        self._trim(bids, reverse=True)
        self._trim(asks, reverse=False)
        if not bids or not asks:
            self.invalidate()
            raise OrderBookStateError("order book must contain both sides")
        if max(bids) > min(asks):
            self.invalidate()
            raise OrderBookStateError("order book became crossed")

        old_bids = self._bids
        old_asks = self._asks
        self._bids = bids
        self._asks = asks
        for price in bids.keys() - old_bids.keys():
            heapq.heappush(self._bid_heap, -price)
        for price in asks.keys() - old_asks.keys():
            heapq.heappush(self._ask_heap, price)
        self._last_update_id = event.final_update_id.value
        self._compact_heaps_if_needed()
        self._clean_heaps()

    @staticmethod
    def _apply_levels(side: dict[int, int], levels: tuple[DepthLevel, ...]) -> None:
        for level in levels:
            if level.quantity.value == 0:
                side.pop(level.price.value, None)
            else:
                side[level.price.value] = level.quantity.value

    def _trim(self, side: dict[int, int], *, reverse: bool) -> None:
        if len(side) <= self._config.internal_depth:
            return
        keep = set(
            heapq.nlargest(self._config.internal_depth, side)
            if reverse
            else heapq.nsmallest(self._config.internal_depth, side)
        )
        for price in side.keys() - keep:
            del side[price]

    @staticmethod
    def _top_levels(
        side: dict[int, int],
        limit: int,
        *,
        reverse: bool,
    ) -> tuple[DepthLevel, ...]:
        prices = heapq.nlargest(limit, side) if reverse else heapq.nsmallest(limit, side)
        return tuple(DepthLevel(PriceTicks(price), QtyLots(side[price])) for price in prices)

    def _rebuild_heaps(self) -> None:
        self._bid_heap = [-price for price in self._bids]
        self._ask_heap = list(self._asks)
        heapq.heapify(self._bid_heap)
        heapq.heapify(self._ask_heap)

    def _compact_heaps_if_needed(self) -> None:
        if len(self._bid_heap) > max(1, len(self._bids) * 2) or len(self._ask_heap) > max(
            1, len(self._asks) * 2
        ):
            self._rebuild_heaps()

    def _clean_heaps(self) -> None:
        while self._bid_heap and -self._bid_heap[0] not in self._bids:
            heapq.heappop(self._bid_heap)
        while self._ask_heap and self._ask_heap[0] not in self._asks:
            heapq.heappop(self._ask_heap)

    def _require_symbol(self) -> str:
        if self._symbol is None:
            raise OrderBookStateError("book has no symbol")
        return self._symbol


class ShadowRecoveryBook:
    """Replay-only independent book used for deterministic comparisons."""

    def __init__(self, config: PrimaryOrderBookConfig | None = None) -> None:
        self._book = PrimaryOrderBook(config)

    def replay(
        self,
        snapshot: DepthSnapshot,
        events: tuple[DepthUpdateEvent, ...],
    ) -> str:
        if not events:
            raise ValueError("events must include a bridge event")
        self._book.load_snapshot(snapshot)
        self._book.apply_bridge(events[0])
        for event in events[1:]:
            self._book.apply(event)
        return self._book.state_digest()
