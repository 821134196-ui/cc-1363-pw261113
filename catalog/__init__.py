"""Multi-source service catalog: probe-reported base state + temporary admin
overrides, delivered to consumers as snapshot + versioned increments."""

from .clock import ManualClock
from .consumer import Consumer
from .models import (
    AVAILABLE,
    UNKNOWN,
    UNAVAILABLE,
    CatchUp,
    Delta,
    OverrideInfo,
    Record,
    Snapshot,
    message_to_dict,
)
from .server import CatalogServer
from .store import CatalogStore

__all__ = [
    "AVAILABLE",
    "UNAVAILABLE",
    "UNKNOWN",
    "CatchUp",
    "CatalogServer",
    "CatalogStore",
    "Consumer",
    "Delta",
    "ManualClock",
    "OverrideInfo",
    "Record",
    "Snapshot",
    "message_to_dict",
]
