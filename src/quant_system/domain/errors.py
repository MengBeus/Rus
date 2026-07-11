"""Stable domain error hierarchy."""


class DomainError(ValueError):
    """Base class for invalid domain values and operations."""


class InvalidValueError(DomainError):
    """Raised when a value violates a domain invariant."""


class PrecisionError(DomainError):
    """Raised when a decimal value cannot be represented exactly."""


class InvalidIdentifierError(DomainError):
    """Raised when an identifier is malformed or has an unsupported UUID version."""


class InvalidTimestampError(DomainError):
    """Raised when a timestamp is invalid for its clock domain."""
