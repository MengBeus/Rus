"""Connection-local sequence and timing checks for depth updates."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum

from quant_system.domain import ConnectionId, MonotonicNanos

from ..quality import FeedHealth
from .models import DepthUpdateEvent


class DepthQualityIssue(StrEnum):
    DUPLICATE = "duplicate"
    OUT_OF_ORDER = "out_of_order"
    GAP = "gap"
    TIME_REGRESSION = "time_regression"
    STALE = "stale"


@dataclass(frozen=True, slots=True)
class DepthQualityDecision:
    accepted: bool
    issue: DepthQualityIssue | None
    event: DepthUpdateEvent

    def __post_init__(self) -> None:
        if not isinstance(self.event, DepthUpdateEvent):
            raise TypeError("event must be DepthUpdateEvent")
        if self.accepted != (self.issue is None):
            raise ValueError("accepted must be true exactly when issue is None")


@dataclass(frozen=True, slots=True)
class DepthSequenceConfig:
    max_processing_age_ns: int = 1_000_000_000

    def __post_init__(self) -> None:
        if type(self.max_processing_age_ns) is not int or self.max_processing_age_ns <= 0:
            raise ValueError("max_processing_age_ns must be a positive integer")


MonotonicClock = Callable[[], MonotonicNanos]


class DepthSequenceGate:
    """Track depth continuity and latch gaps until explicit resynchronization."""

    def __init__(
        self,
        config: DepthSequenceConfig | None = None,
        *,
        clock: MonotonicClock = MonotonicNanos.now,
    ) -> None:
        self._config = config or DepthSequenceConfig()
        self._clock = clock
        self._health = FeedHealth.DEGRADED
        self._last_issue: DepthQualityIssue | None = None
        self._connection_id: ConnectionId | None = None
        self._last_final_update_id: int | None = None
        self._last_event_time: int | None = None
        self._last_transaction_time: int | None = None
        self._gap_latched = False

    @property
    def health(self) -> FeedHealth:
        return self._health

    @property
    def last_issue(self) -> DepthQualityIssue | None:
        return self._last_issue

    def reset(self) -> None:
        """Clear a latched gap after the caller starts a fresh synchronization cycle."""

        self._health = FeedHealth.DEGRADED
        self._last_issue = None
        self._connection_id = None
        self._last_final_update_id = None
        self._last_event_time = None
        self._last_transaction_time = None
        self._gap_latched = False

    def evaluate(self, event: DepthUpdateEvent) -> DepthQualityDecision:
        if not isinstance(event, DepthUpdateEvent):
            raise TypeError("event must be DepthUpdateEvent")
        if self._gap_latched:
            return self._reject(event, DepthQualityIssue.GAP, latch_gap=True)
        if event.metadata.connection_id != self._connection_id:
            self._connection_id = event.metadata.connection_id
            self._clear_baseline()

        issue = self._find_issue(event)
        if issue is not None:
            return self._reject(event, issue, latch_gap=issue is DepthQualityIssue.GAP)

        exchange_time = event.metadata.exchange_time
        assert exchange_time is not None
        self._last_final_update_id = event.final_update_id.value
        self._last_event_time = exchange_time.value
        self._last_transaction_time = event.transaction_time.value
        self._health = FeedHealth.HEALTHY
        return DepthQualityDecision(accepted=True, issue=None, event=event)

    def _find_issue(self, event: DepthUpdateEvent) -> DepthQualityIssue | None:
        final_update_id = event.final_update_id.value
        if self._last_final_update_id is not None:
            if final_update_id == self._last_final_update_id:
                return DepthQualityIssue.DUPLICATE
            if final_update_id < self._last_final_update_id:
                return DepthQualityIssue.OUT_OF_ORDER
            if event.previous_final_update_id.value != self._last_final_update_id:
                return DepthQualityIssue.GAP

        exchange_time = event.metadata.exchange_time
        if exchange_time is None:
            return DepthQualityIssue.TIME_REGRESSION
        if self._last_event_time is not None and exchange_time.value < self._last_event_time:
            return DepthQualityIssue.TIME_REGRESSION
        if (
            self._last_transaction_time is not None
            and event.transaction_time.value < self._last_transaction_time
        ):
            return DepthQualityIssue.TIME_REGRESSION
        age = self._clock().value - event.metadata.monotonic_time.value
        if age < 0 or age > self._config.max_processing_age_ns:
            return DepthQualityIssue.STALE
        return None

    def _reject(
        self,
        event: DepthUpdateEvent,
        issue: DepthQualityIssue,
        *,
        latch_gap: bool,
    ) -> DepthQualityDecision:
        self._health = FeedHealth.DEGRADED
        self._last_issue = issue
        self._gap_latched = self._gap_latched or latch_gap
        return DepthQualityDecision(accepted=False, issue=issue, event=event)

    def _clear_baseline(self) -> None:
        self._last_final_update_id = None
        self._last_event_time = None
        self._last_transaction_time = None
