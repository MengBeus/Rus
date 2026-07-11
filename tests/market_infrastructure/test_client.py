from __future__ import annotations

import asyncio
from collections.abc import Awaitable
from contextlib import AbstractAsyncContextManager
from dataclasses import FrozenInstanceError

import pytest

from quant_system.domain import MonotonicNanos, UnixNanos
from quant_system.market_infrastructure import (
    MarketStreamClient,
    MarketStreamConfig,
    MarketStreamKind,
)


class Disconnected(Exception):
    pass


class FakeWebSocket:
    def __init__(self, messages: list[str | bytes | Exception]) -> None:
        self.messages = iter(messages)

    async def recv(self) -> str | bytes:
        message = next(self.messages, Disconnected("closed"))
        if isinstance(message, Exception):
            raise message
        return message


class FakeConnection(AbstractAsyncContextManager[FakeWebSocket]):
    def __init__(
        self,
        websocket: FakeWebSocket | None = None,
        error: BaseException | None = None,
    ) -> None:
        self.websocket = websocket
        self.error = error

    async def __aenter__(self) -> FakeWebSocket:
        if self.error is not None:
            raise self.error
        assert self.websocket is not None
        return self.websocket

    async def __aexit__(self, *args: object) -> None:
        return None


class FakeConnector:
    def __init__(self, connections: list[FakeConnection]) -> None:
        self.connections = iter(connections)
        self.calls: list[tuple[str, int, int, float]] = []

    def __call__(
        self,
        uri: str,
        *,
        max_size: int,
        max_queue: int,
        open_timeout: float,
    ) -> FakeConnection:
        self.calls.append((uri, max_size, max_queue, open_timeout))
        return next(self.connections)


class Clock:
    def __init__(self) -> None:
        self.calls = 0

    def __call__(self) -> tuple[UnixNanos, MonotonicNanos]:
        self.calls += 1
        return UnixNanos(100 + self.calls), MonotonicNanos(200 + self.calls)


def no_sleep(_: float) -> Awaitable[None]:
    return asyncio.sleep(0)


def test_raw_frames_have_fresh_metadata_and_share_connection_id() -> None:
    async def scenario() -> None:
        clock = Clock()
        connector = FakeConnector([FakeConnection(FakeWebSocket(['{"u":1}', '{"u":2}']))])
        client = MarketStreamClient(
            connector=connector,
            sleep=no_sleep,
            clock=clock,
            random_value=lambda: 0.0,
        )
        frames = client.frames()

        first = await anext(frames)
        second = await anext(frames)
        await frames.aclose()

        assert first.text == '{"u":1}'
        assert first.metadata.connection_id == second.metadata.connection_id
        assert first.metadata.event_id != second.metadata.event_id
        assert first.metadata.correlation_id != second.metadata.correlation_id
        assert first.metadata.exchange_time is None
        assert first.metadata.received_time == UnixNanos(101)
        assert first.metadata.monotonic_time == MonotonicNanos(201)
        assert clock.calls == 2
        assert not hasattr(first, "__dict__")
        with pytest.raises(FrozenInstanceError):
            first.text = "changed"  # type: ignore[misc]

    asyncio.run(scenario())


def test_depth_frames_use_depth_source() -> None:
    async def scenario() -> None:
        connector = FakeConnector([FakeConnection(FakeWebSocket(["depth"]))])
        client = MarketStreamClient(
            MarketStreamConfig(stream=MarketStreamKind.DEPTH_100MS),
            connector=connector,
        )
        frames = client.frames()

        frame = await anext(frames)
        await frames.aclose()

        assert frame.metadata.source == "binance.usdm.depth_100ms"
        assert connector.calls[0][0].endswith("btcusdt@depth@100ms")

    asyncio.run(scenario())


def test_reconnect_changes_connection_id_and_resets_backoff_after_text() -> None:
    async def scenario() -> None:
        delays: list[float] = []

        async def sleep(delay: float) -> None:
            delays.append(delay)

        connector = FakeConnector(
            [
                FakeConnection(FakeWebSocket(["one", Disconnected()])),
                FakeConnection(FakeWebSocket(["two"])),
            ]
        )
        client = MarketStreamClient(connector=connector, sleep=sleep, random_value=lambda: 0.0)
        frames = client.frames()

        first = await anext(frames)
        second = await anext(frames)
        await frames.aclose()

        assert first.metadata.connection_id != second.metadata.connection_id
        assert delays == [1.0]
        assert len(connector.calls) == 2

    asyncio.run(scenario())


@pytest.mark.parametrize("failure", [Disconnected("closed"), b"binary"])
def test_failures_reconnect_with_exponential_backoff(failure: Exception | bytes) -> None:
    async def scenario() -> None:
        delays: list[float] = []

        async def sleep(delay: float) -> None:
            delays.append(delay)

        first = (
            FakeConnection(error=failure)
            if isinstance(failure, Exception)
            else FakeConnection(FakeWebSocket([failure]))
        )
        connector = FakeConnector(
            [
                first,
                FakeConnection(error=Disconnected("again")),
                FakeConnection(FakeWebSocket(["ok"])),
            ]
        )
        client = MarketStreamClient(connector=connector, sleep=sleep, random_value=lambda: 0.0)

        frame = await anext(client.frames())

        assert frame.text == "ok"
        assert delays == [1.0, 2.0]

    asyncio.run(scenario())


def test_jitter_and_retry_cap_are_applied() -> None:
    async def scenario() -> None:
        delays: list[float] = []

        async def sleep(delay: float) -> None:
            delays.append(delay)

        failures = [FakeConnection(error=Disconnected()) for _ in range(7)]
        connector = FakeConnector([*failures, FakeConnection(FakeWebSocket(["ok"]))])
        client = MarketStreamClient(connector=connector, sleep=sleep, random_value=lambda: 1.0)

        await anext(client.frames())

        assert delays == [1.2, 2.4, 4.8, 9.6, 19.2, 36.0, 36.0]

    asyncio.run(scenario())


def test_receive_timeout_reconnects() -> None:
    class WaitingWebSocket:
        async def recv(self) -> str:
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

    async def scenario() -> None:
        delays: list[float] = []

        async def sleep(delay: float) -> None:
            delays.append(delay)

        connector = FakeConnector(
            [FakeConnection(WaitingWebSocket()), FakeConnection(FakeWebSocket(["ok"]))]  # type: ignore[arg-type]
        )
        config = MarketStreamConfig(receive_timeout=0.001)
        client = MarketStreamClient(
            config, connector=connector, sleep=sleep, random_value=lambda: 0.0
        )

        assert (await anext(client.frames())).text == "ok"
        assert delays == [1.0]

    asyncio.run(scenario())


def test_cancellation_is_not_retried() -> None:
    async def scenario() -> None:
        slept = False

        async def sleep(_: float) -> None:
            nonlocal slept
            slept = True

        connector = FakeConnector([FakeConnection(error=asyncio.CancelledError())])
        frames = MarketStreamClient(connector=connector, sleep=sleep).frames()

        with pytest.raises(asyncio.CancelledError):
            await anext(frames)
        assert slept is False

    asyncio.run(scenario())
