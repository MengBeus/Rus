"""Stateful quality checks for normalized book-ticker events."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum

from quant_system.domain import ConnectionId, MonotonicNanos

from .models import BookTickerEvent


class FeedHealth(StrEnum):
    """Whether normalized market data is currently safe for downstream use."""

    HEALTHY = "healthy"
    DEGRADED = "degraded"


class QualityIssue(StrEnum):
    """Reason why an input frame or event wasn't accepted."""

    DUPLICATE = "duplicate"
    OUT_OF_ORDER = "out_of_order"
    TIME_REGRESSION = "time_regression"
    CROSSED_BOOK = "crossed_book"
    STALE = "stale"
    PARSE_FAILURE = "parse_failure"


@dataclass(frozen=True, slots=True)
class QualityDecision:
    """Result of evaluating one normalized book-ticker event."""

    accepted: bool
    issue: QualityIssue | None
    event: BookTickerEvent

    def __post_init__(self) -> None:
        if not isinstance(self.event, BookTickerEvent):
            raise TypeError("event must be BookTickerEvent")
        if self.accepted != (self.issue is None):
            raise ValueError("accepted must be true exactly when issue is None")


@dataclass(frozen=True, slots=True)
class BookTickerQualityConfig:
    """Timing threshold applied at the normalization boundary."""

    max_processing_age_ns: int = 1_000_000_000

    def __post_init__(self) -> None:
        if type(self.max_processing_age_ns) is not int or self.max_processing_age_ns <= 0:
            raise ValueError("max_processing_age_ns must be a positive integer")


MonotonicClock = Callable[[], MonotonicNanos]


class BookTickerQualityGate:
    """Reject unsafe events and track the current feed health."""

    def __init__(
        self,
        config: BookTickerQualityConfig | None = None,
        *,
        clock: MonotonicClock = MonotonicNanos.now,
    ) -> None:
        self._config = config or BookTickerQualityConfig()
        self._clock = clock
        self._health = FeedHealth.DEGRADED
        self._last_issue: QualityIssue | None = None
        self._connection_id: ConnectionId | None = None
        self._last_update_id: int | None = None
        self._last_event_time: int | None = None
        self._last_transaction_time: int | None = None

    @property
    def health(self) -> FeedHealth:
        return self._health

    @property
    def last_issue(self) -> QualityIssue | None:
        return self._last_issue

    def mark_parse_failure(self) -> None:
        """Record a malformed raw frame that couldn't become an event."""

        self._reject(QualityIssue.PARSE_FAILURE)

    def evaluate(self, event: BookTickerEvent) -> QualityDecision:
        """Evaluate an event, updating sequence baselines only when accepted."""

        if not isinstance(event, BookTickerEvent):
            raise TypeError("event must be BookTickerEvent")
        connection_id = event.metadata.connection_id
        if connection_id != self._connection_id:
            self._reset_baseline(connection_id)

        issue = self._find_issue(event)
        if issue is not None:
            self._reject(issue)
            return QualityDecision(accepted=False, issue=issue, event=event)

        exchange_time = event.metadata.exchange_time
        assert exchange_time is not None
        self._last_update_id = event.update_id.value
        self._last_event_time = exchange_time.value
        self._last_transaction_time = event.transaction_time.value
        self._health = FeedHealth.HEALTHY
        return QualityDecision(accepted=True, issue=None, event=event)

    def _find_issue(self, event: BookTickerEvent) -> QualityIssue | None:
        update_id = event.update_id.value
        if self._last_update_id is not None:
            if update_id == self._last_update_id:
                return QualityIssue.DUPLICATE
            if update_id < self._last_update_id:
                return QualityIssue.OUT_OF_ORDER

        exchange_time = event.metadata.exchange_time
        if exchange_time is None:
            return QualityIssue.TIME_REGRESSION
        if self._last_event_time is not None and exchange_time.value < self._last_event_time:
            return QualityIssue.TIME_REGRESSION
        if (
            self._last_transaction_time is not None
            and event.transaction_time.value < self._last_transaction_time
        ):
            return QualityIssue.TIME_REGRESSION
        if event.bid_price.value > event.ask_price.value:
            return QualityIssue.CROSSED_BOOK

        age = self._clock().value - event.metadata.monotonic_time.value
        if age < 0 or age > self._config.max_processing_age_ns:
            return QualityIssue.STALE
        return None

    def _reject(self, issue: QualityIssue) -> None:
        self._health = FeedHealth.DEGRADED
        self._last_issue = issue

    def _reset_baseline(self, connection_id: ConnectionId | None) -> None:
        self._connection_id = connection_id
        self._last_update_id = None
        self._last_event_time = None
        self._last_transaction_time = None
