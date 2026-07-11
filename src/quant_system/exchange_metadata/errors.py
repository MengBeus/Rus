"""Typed failures raised while loading exchange metadata."""


class ExchangeMetadataError(RuntimeError):
    """Base class for exchange-metadata loading failures."""


class ExchangeInfoTransportError(ExchangeMetadataError):
    """Raised when the Binance SDK cannot return exchange information."""


class ExchangeInfoPayloadError(ExchangeMetadataError):
    """Raised when exchange information is malformed or incomplete."""


class SymbolNotFoundError(ExchangeMetadataError):
    """Raised when the requested symbol isn't present exactly once."""


class SymbolNotTradableError(ExchangeMetadataError):
    """Raised when the requested symbol isn't a trading perpetual contract."""
