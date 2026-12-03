"""Data model for the multi-source service catalog.

A Record is the delivered, per-instance view of the catalog. Consumers only
ever receive Records (inside Snapshot / Delta / CatchUp messages); they never
see raw probe reports or admin commands.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional, Union

AVAILABLE = "available"
UNAVAILABLE = "unavailable"
UNKNOWN = "unknown"  # no probe has ever reported for this instance


@dataclass(frozen=True)
class OverrideInfo:
    """A temporary, admin-set override on one instance."""

    status: str
    reason: str
    set_by: str
    expires_at: float

    def is_expired(self, now: float) -> bool:
        return self.expires_at <= now


@dataclass(frozen=True)
class Record:
    """Effective state of one instance at a given catalog version."""

    instance_id: str
    effective: str  # what consumers should use for routing
    base: Optional[str]  # latest probe-reported status (None = never reported)
    override: Optional[OverrideInfo]  # active override, if any
    version: int  # catalog version that produced this record

    def to_dict(self) -> dict:
        return {
            "id": self.instance_id,
            "effective": self.effective,
            "base": self.base,
            "override": None
            if self.override is None
            else {
                "status": self.override.status,
                "reason": self.override.reason,
                "set_by": self.override.set_by,
                "expires_at": self.override.expires_at,
            },
            "v": self.version,
        }


# --- subscription messages (server -> consumer) -----------------------------


@dataclass(frozen=True)
class Snapshot:
    """Full catalog state at `version`. Sent on first subscribe and whenever
    the consumer's resume token fell behind the truncated log."""

    version: int
    records: tuple[Record, ...]


@dataclass(frozen=True)
class Delta:
    """Live increment: records changed since the previous message, in version
    order. Intermediate states are preserved (a live consumer sees an override
    appear and later expire)."""

    version: int  # consumer is up to date through this version after applying
    records: tuple[Record, ...]


@dataclass(frozen=True)
class CatchUp:
    """Coalesced replay on resume: at most one record per instance — the
    latest one. Because it is computed *after* sweeping expired overrides, a
    CatchUp can never resurrect an override that expired while the consumer
    was away."""

    version: int  # consumer is up to date through this version after applying
    records: tuple[Record, ...]


Message = Union[Snapshot, Delta, CatchUp]


def message_to_dict(msg: Message) -> dict:
    return {
        "type": type(msg).__name__,
        "version": msg.version,
        "records": [r.to_dict() for r in msg.records],
    }
