"""Configuration for Binance public market streams."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from urllib.parse import urlparse


class MarketStreamKind(StrEnum):
    """Supported Binance public raw streams."""

    BOOK_TICKER = "book_ticker"
    DEPTH_100MS = "depth_100ms"

    @property
    def stream_suffix(self) -> str:
        if self is MarketStreamKind.BOOK_TICKER:
            return "bookTicker"
        return "depth@100ms"

    @property
    def source(self) -> str:
        if self is MarketStreamKind.BOOK_TICKER:
            return "binance.usdm.book_ticker"
        return "binance.usdm.depth_100ms"


@dataclass(frozen=True, slots=True)
class MarketStreamConfig:
    """Validated settings for one Binance raw WebSocket stream."""

    symbol: str = "btcusdt"
    stream: MarketStreamKind = MarketStreamKind.BOOK_TICKER
    endpoint: str = "wss://fstream.binance.com/public/ws"
    receive_timeout: float = 15.0
    open_timeout: float = 10.0
    max_message_size: int = 1_048_576
    max_queue: int = 32
    initial_retry_delay: float = 1.0
    max_retry_delay: float = 30.0
    retry_jitter: float = 0.2

    def __post_init__(self) -> None:
        if not isinstance(self.symbol, str) or not self.symbol.strip():
            raise ValueError("symbol must be a non-empty string")
        normalized_symbol = self.symbol.strip().lower()
        if not normalized_symbol.isalnum():
            raise ValueError("symbol must contain only letters and digits")
        object.__setattr__(self, "symbol", normalized_symbol)
        if not isinstance(self.stream, MarketStreamKind):
            raise ValueError("stream must be a MarketStreamKind")

        if not isinstance(self.endpoint, str):
            raise ValueError("endpoint must be a WebSocket URL")
        normalized_endpoint = self.endpoint.rstrip("/")
        parsed = urlparse(normalized_endpoint)
        if parsed.scheme not in {"ws", "wss"} or not parsed.netloc:
            raise ValueError("endpoint must be a valid ws:// or wss:// URL")
        object.__setattr__(self, "endpoint", normalized_endpoint)

        self._require_positive(self.receive_timeout, "receive_timeout")
        self._require_positive(self.open_timeout, "open_timeout")
        if type(self.max_message_size) is not int or self.max_message_size <= 0:
            raise ValueError("max_message_size must be a positive integer")
        if type(self.max_queue) is not int or self.max_queue <= 0:
            raise ValueError("max_queue must be a positive integer")
        self._require_positive(self.initial_retry_delay, "initial_retry_delay")
        self._require_positive(self.max_retry_delay, "max_retry_delay")
        if self.max_retry_delay < self.initial_retry_delay:
            raise ValueError("max_retry_delay must be at least initial_retry_delay")
        if not isinstance(self.retry_jitter, int | float) or not 0 <= self.retry_jitter <= 1:
            raise ValueError("retry_jitter must be between 0 and 1")

    @staticmethod
    def _require_positive(value: object, name: str) -> None:
        if not isinstance(value, int | float) or isinstance(value, bool) or value <= 0:
            raise ValueError(f"{name} must be positive")

    @property
    def stream_url(self) -> str:
        """Return the configured raw public stream URL."""

        return f"{self.endpoint}/{self.symbol}@{self.stream.stream_suffix}"

    @property
    def source(self) -> str:
        return self.stream.source

    def retry_delay(self, attempt: int) -> float:
        """Return the capped exponential delay before jitter."""

        if type(attempt) is not int or attempt < 0:
            raise ValueError("attempt must be a non-negative integer")
        exponential_delay = float(self.initial_retry_delay * (2**attempt))
        return min(exponential_delay, self.max_retry_delay)
