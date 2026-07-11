"""Typed failures for snapshot loading and local order-book maintenance."""


class OrderBookError(RuntimeError):
    """Base class for local order-book failures."""


class DepthSnapshotTransportError(OrderBookError):
    """Raised when Binance doesn't return a depth snapshot."""


class DepthSnapshotPayloadError(OrderBookError):
    """Raised when a depth snapshot is malformed or inconsistent."""


class OrderBookSequenceError(OrderBookError):
    """Raised when a depth event cannot follow the current book state."""


class OrderBookStateError(OrderBookError):
    """Raised when applying data would create an invalid book."""


class OrderBookSyncError(OrderBookError):
    """Raised when a snapshot and buffered stream cannot be synchronized."""
