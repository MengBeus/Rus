"""Raw values emitted at the network ingestion boundary."""

from __future__ import annotations

from dataclasses import dataclass

from quant_system.domain import EventMetadata


@dataclass(frozen=True, slots=True)
class RawFrame:
    """One unparsed text frame and the metadata sampled when it arrived."""

    text: str
    metadata: EventMetadata

    def __post_init__(self) -> None:
        if not isinstance(self.text, str):
            raise TypeError("text must be a str")
        if not isinstance(self.metadata, EventMetadata):
            raise TypeError("metadata must be EventMetadata")
