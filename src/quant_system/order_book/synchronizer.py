"""Snapshot alignment and automatic recovery for the primary order book."""

from __future__ import annotations

import asyncio
import logging
import random
from collections import deque
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import aclosing
from dataclasses import dataclass
from typing import Protocol

from quant_system.market_data import BookTickerRules, MarketDataError
from quant_system.market_data.depth import DepthUpdateDecoder, DepthUpdateEvent
from quant_system.market_infrastructure import RawFrame

from .book import PrimaryOrderBook, PrimaryOrderBookConfig
from .errors import OrderBookError, OrderBookSyncError
from .models import DepthSnapshot, OrderBookSnapshot, OrderBookStatus


class RawDepthStream(Protocol):
    def frames(self) -> AsyncGenerator[RawFrame]: ...


class SnapshotLoader(Protocol):
    async def load(self, symbol: str, rules: BookTickerRules) -> DepthSnapshot: ...


StreamFactory = Callable[[], RawDepthStream]
Sleeper = Callable[[float], Awaitable[None]]
RandomValue = Callable[[], float]


@dataclass(frozen=True, slots=True)
class OrderBookSynchronizerConfig:
    buffer_capacity: int = 2_048
    sync_timeout: float = 10.0
    initial_retry_delay: float = 1.0
    max_retry_delay: float = 30.0
    retry_jitter: float = 0.2
    max_snapshot_refreshes: int = 3

    def __post_init__(self) -> None:
        if type(self.buffer_capacity) is not int or self.buffer_capacity <= 0:
            raise ValueError("buffer_capacity must be a positive integer")
        for name in ("sync_timeout", "initial_retry_delay", "max_retry_delay"):
            value = getattr(self, name)
            if not isinstance(value, int | float) or isinstance(value, bool) or value <= 0:
                raise ValueError(f"{name} must be positive")
        if self.max_retry_delay < self.initial_retry_delay:
            raise ValueError("max_retry_delay must be at least initial_retry_delay")
        if not isinstance(self.retry_jitter, int | float) or not 0 <= self.retry_jitter <= 1:
            raise ValueError("retry_jitter must be between 0 and 1")
        if type(self.max_snapshot_refreshes) is not int or self.max_snapshot_refreshes < 0:
            raise ValueError("max_snapshot_refreshes must be a non-negative integer")

    def retry_delay(self, attempt: int) -> float:
        return min(float(self.initial_retry_delay * (2**attempt)), self.max_retry_delay)


@dataclass(frozen=True, slots=True)
class _Stop:
    pass


@dataclass(frozen=True, slots=True)
class _Failure:
    error: Exception


type _BufferItem = DepthUpdateEvent | _Stop | _Failure


class OrderBookSynchronizer:
    """Publish READY snapshots while transparently recovering invalid books."""

    def __init__(
        self,
        *,
        symbol: str,
        rules: BookTickerRules,
        stream_factory: StreamFactory,
        decoder: DepthUpdateDecoder,
        snapshot_loader: SnapshotLoader,
        config: OrderBookSynchronizerConfig | None = None,
        book_config: PrimaryOrderBookConfig | None = None,
        sleep: Sleeper = asyncio.sleep,
        random_value: RandomValue = random.random,
        logger: logging.Logger | None = None,
    ) -> None:
        self._symbol = symbol.strip().upper()
        if not self._symbol:
            raise ValueError("symbol must be non-empty")
        self._rules = rules
        self._stream_factory = stream_factory
        self._decoder = decoder
        self._snapshot_loader = snapshot_loader
        self._config = config or OrderBookSynchronizerConfig()
        self._book_config = book_config or PrimaryOrderBookConfig()
        self._sleep = sleep
        self._random_value = random_value
        self._logger = logger or logging.getLogger(__name__)
        self._status = OrderBookStatus.SYNCING
        self._book: PrimaryOrderBook | None = None

    @property
    def status(self) -> OrderBookStatus:
        return self._status

    async def snapshots(self) -> AsyncGenerator[OrderBookSnapshot]:
        """Continuously publish READY snapshots, resynchronizing on any gap."""

        retry_attempt = 0
        while True:
            try:
                async with aclosing(self.synchronize_once()) as cycle:
                    async for snapshot in cycle:
                        retry_attempt = 0
                        yield snapshot
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._status = OrderBookStatus.INVALID
                if self._book is not None:
                    self._book.invalidate()
                base_delay = self._config.retry_delay(retry_attempt)
                delay = base_delay * (1 + self._config.retry_jitter * self._random_value())
                retry_attempt += 1
                self._logger.warning(
                    "order book invalid error=%s reason=%s retry=%d delay=%.3f",
                    type(exc).__name__,
                    exc,
                    retry_attempt,
                    delay,
                )
                await self._sleep(delay)

    async def synchronize_once(self) -> AsyncGenerator[OrderBookSnapshot]:
        """Run one stream/snapshot synchronization cycle without retrying."""

        self._status = OrderBookStatus.SYNCING
        self._book = PrimaryOrderBook(self._book_config)
        buffer: asyncio.Queue[_BufferItem] = asyncio.Queue(self._config.buffer_capacity)
        receiver = asyncio.create_task(self._receive(buffer), name="order-book-depth-receiver")
        try:
            await asyncio.sleep(0)
            pending: deque[DepthUpdateEvent] = deque()
            rest_snapshot: DepthSnapshot | None = None
            bridge: DepthUpdateEvent | None = None
            for refresh in range(self._config.max_snapshot_refreshes + 1):
                rest_snapshot = await self._snapshot_loader.load(self._symbol, self._rules)
                bridge = await self._find_bridge(buffer, rest_snapshot, pending)
                if bridge is not None:
                    break
                self._logger.info(
                    "depth snapshot behind stream last_update_id=%s refresh=%d",
                    rest_snapshot.last_update_id.value,
                    refresh + 1,
                )
            if rest_snapshot is None or bridge is None:
                raise OrderBookSyncError("snapshot remained behind buffered depth events")
            self._book.load_snapshot(rest_snapshot)
            self._book.apply_bridge(bridge)
            self._status = OrderBookStatus.READY
            yield self._book.snapshot(bridge)

            while True:
                item = await buffer.get()
                event = self._event_or_raise(item)
                self._book.apply(event)
                yield self._book.snapshot(event)
        finally:
            receiver.cancel()
            await asyncio.gather(receiver, return_exceptions=True)

    async def _find_bridge(
        self,
        buffer: asyncio.Queue[_BufferItem],
        snapshot: DepthSnapshot,
        pending: deque[DepthUpdateEvent],
    ) -> DepthUpdateEvent | None:
        snapshot_id = snapshot.last_update_id.value
        try:
            async with asyncio.timeout(self._config.sync_timeout):
                while True:
                    event = (
                        pending.popleft()
                        if pending
                        else self._event_or_raise(await buffer.get())
                    )
                    if event.final_update_id.value < snapshot_id:
                        continue
                    if event.first_update_id.value <= snapshot_id <= event.final_update_id.value:
                        return event
                    if event.first_update_id.value > snapshot_id:
                        pending.appendleft(event)
                        return None
        except TimeoutError as exc:
            raise OrderBookSyncError("timed out waiting for a snapshot bridge") from exc

    async def _receive(self, buffer: asyncio.Queue[_BufferItem]) -> None:
        frames = self._stream_factory().frames()
        try:
            async for raw_frame in frames:
                try:
                    event = self._decoder.decode(raw_frame)
                except MarketDataError as exc:
                    await buffer.put(
                        _Failure(OrderBookSyncError(f"depth decode failed: {type(exc).__name__}"))
                    )
                    return
                await buffer.put(event)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            await buffer.put(_Failure(exc))
        else:
            await buffer.put(_Stop())
        finally:
            await frames.aclose()

    @staticmethod
    def _event_or_raise(item: _BufferItem) -> DepthUpdateEvent:
        if isinstance(item, DepthUpdateEvent):
            return item
        if isinstance(item, _Failure):
            if isinstance(item.error, OrderBookError):
                raise item.error
            raise OrderBookSyncError(type(item.error).__name__) from item.error
        raise OrderBookSyncError("depth stream ended")
