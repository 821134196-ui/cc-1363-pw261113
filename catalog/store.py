"""CatalogStore: source of truth for the multi-source service catalog.

Two input sources converge here:

* remote probes keep reporting per-instance base status (latest report wins);
* local admins set temporary overrides (e.g. mark an instance unavailable for
  the duration of a deploy) with a TTL, or revoke them early.

The effective state of an instance is the active override if one exists,
otherwise the latest base report. Every change to the *delivered* record is
appended to a versioned event log; consumers subscribe to that log.

Expiry is enforced twice, on purpose:

* lazily — records are always built against `now`, so no read path can ever
  serve an expired override, even if nobody has swept yet;
* eagerly — `sweep()` turns expiries into log events so connected consumers
  are pushed back to the latest base state.

`truncate()` compacts the log into a snapshot watermark; resume tokens older
than the watermark are answered with a full snapshot instead of a replay.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Callable, Optional

from .models import AVAILABLE, UNKNOWN, OverrideInfo, Record


@dataclass
class _BaseReport:
    status: str
    reporter: str
    reported_at: float


@dataclass
class _Override:
    status: str
    reason: str
    set_by: str
    expires_at: float


@dataclass(frozen=True)
class Event:
    version: int
    record: Record


class CatalogStore:
    def __init__(self, clock: Callable[[], float] = time.time):
        self._clock = clock
        self.base: dict[str, _BaseReport] = {}
        self.overrides: dict[str, _Override] = {}
        self.records: dict[str, Record] = {}  # current delivered record per instance
        self.log: list[Event] = []  # only events with version > snapshot_version
        self.version: int = 0
        self.snapshot_version: int = 0  # everything <= this is compacted away

    # ------------------------------------------------------------------ reads

    def _active_override(self, instance_id: str, now: float) -> Optional[_Override]:
        ov = self.overrides.get(instance_id)
        if ov is not None and ov.expires_at > now:
            return ov
        return None

    def _build_record(self, instance_id: str, now: float) -> Record:
        """Effective record right now. Expired overrides are invisible here,
        which is what makes every read path lazy-expiry-safe."""
        base = self.base.get(instance_id)
        ov = self._active_override(instance_id, now)
        if ov is not None:
            effective = ov.status
            info = OverrideInfo(ov.status, ov.reason, ov.set_by, ov.expires_at)
        else:
            effective = base.status if base is not None else UNKNOWN
            info = None
        return Record(
            instance_id=instance_id,
            effective=effective,
            base=base.status if base is not None else None,
            override=info,
            version=0,  # stamped by _emit_if_changed
        )

    def snapshot_records(self) -> list[Record]:
        """Current effective records. Caller must sweep() first if the clock
        may have moved; all server read paths do."""
        return list(self.records.values())

    def events_after(self, token: int) -> Optional[list[Event]]:
        """Events with version > token, or None if the token is older than the
        truncation watermark and the log can no longer answer faithfully."""
        if token < self.snapshot_version:
            return None
        return [e for e in self.log if e.version > token]

    # --------------------------------------------------------------- mutation

    def _emit_if_changed(self, instance_id: str) -> Optional[Event]:
        now = self._clock()
        rec = self._build_record(instance_id, now)
        cur = self.records.get(instance_id)
        if cur is not None and (cur.effective, cur.base, cur.override) == (
            rec.effective,
            rec.base,
            rec.override,
        ):
            return None
        self.version += 1
        rec = Record(rec.instance_id, rec.effective, rec.base, rec.override, self.version)
        self.records[instance_id] = rec
        event = Event(self.version, rec)
        self.log.append(event)
        return event

    def probe_report(
        self, instance_id: str, status: str, reporter: str = "probe"
    ) -> Optional[Event]:
        """Ingest a remote probe report. Overrides (if active) keep winning for
        the effective state, but the base state stays fresh so expiry/revoke
        falls back to the *latest* base, not a stale one."""
        self.base[instance_id] = _BaseReport(status, reporter, self._clock())
        return self._emit_if_changed(instance_id)

    def set_override(
        self,
        instance_id: str,
        ttl: float,
        status: str = "unavailable",
        reason: str = "",
        by: str = "admin",
    ) -> Optional[Event]:
        """Temporarily override an instance's effective status. Replaces any
        existing override (extends/shortens TTL)."""
        if ttl <= 0:
            raise ValueError("override ttl must be positive")
        now = self._clock()
        self.overrides[instance_id] = _Override(status, reason, by, now + ttl)
        return self._emit_if_changed(instance_id)

    def revoke_override(self, instance_id: str) -> Optional[Event]:
        """Withdraw an override early; effective state returns to latest base."""
        if instance_id not in self.overrides:
            return None
        del self.overrides[instance_id]
        return self._emit_if_changed(instance_id)

    def sweep(self) -> list[Event]:
        """Expire due overrides, emitting one event per instance whose
        delivered record changes (i.e. reverts to its latest base state)."""
        now = self._clock()
        due = [iid for iid, ov in self.overrides.items() if ov.expires_at <= now]
        events = []
        for iid in due:
            del self.overrides[iid]
            event = self._emit_if_changed(iid)
            if event is not None:
                events.append(event)
        return events

    def truncate(self) -> int:
        """Compact the log: everything up to the current version is folded
        into the snapshot watermark and dropped. Returns the watermark."""
        self.log.clear()
        self.snapshot_version = self.version
        return self.snapshot_version
