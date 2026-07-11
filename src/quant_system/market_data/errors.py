"""Typed failures raised while normalizing market-data payloads."""


class MarketDataError(ValueError):
    """Base class for market-data decoding failures."""


class InvalidPayloadError(MarketDataError):
    """Raised when a payload is malformed or contains invalid field values."""


class UnexpectedStreamEventError(MarketDataError):
    """Raised when a valid payload belongs to an unexpected stream or instrument."""
