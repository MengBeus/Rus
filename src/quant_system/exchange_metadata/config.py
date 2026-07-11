"""Configuration for the Binance exchange-information request."""

from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import urlparse


@dataclass(frozen=True, slots=True)
class ExchangeInfoConfig:
    """Validated SDK transport settings for public exchange information."""

    base_url: str = "https://fapi.binance.com"
    timeout_ms: int = 3_000
    retries: int = 3
    backoff_ms: int = 1_000

    def __post_init__(self) -> None:
        if not isinstance(self.base_url, str):
            raise ValueError("base_url must be an HTTPS URL")
        normalized_url = self.base_url.rstrip("/")
        parsed = urlparse(normalized_url)
        if parsed.scheme != "https" or not parsed.netloc:
            raise ValueError("base_url must be a valid HTTPS URL")
        object.__setattr__(self, "base_url", normalized_url)
        if type(self.timeout_ms) is not int or self.timeout_ms <= 0:
            raise ValueError("timeout_ms must be a positive integer")
        if type(self.retries) is not int or self.retries < 0:
            raise ValueError("retries must be a non-negative integer")
        if type(self.backoff_ms) is not int or self.backoff_ms < 0:
            raise ValueError("backoff_ms must be a non-negative integer")
