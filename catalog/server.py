"""CatalogServer: subscription and replay protocol on top of CatalogStore.

Protocol (in-process here, but maps 1:1 onto a wire protocol):

* `subscribe()`        -> (sub_id, Snapshot)   consumer starts from a full view
* `poll(sub_id)`       -> [Delta, ...]         live increments, in version order
* `unsubscribe(sub_id)`                        consumer keeps its acked version
* `resume(token)`      -> (sub_id, CatchUp | Snapshot)
    - token >= snapshot watermark: coalesced CatchUp — one latest record per
      instance changed since the token. Computed after sweeping, so expired
      overrides are never resurrected and no effective-state change is missed
      (coalescing preserves the final state of every instance).
    - token <  snapshot watermark: full Snapshot — the log no longer reaches
      that far back.

Every message carries the version the consumer is caught up to after applying
it; the consumer acks by using that version as its next resume token.
"""

from __future__ import annotations

import itertools
import time
from typing import Callable, Optional

from .models import CatchUp, Delta, Message, Snapshot
from .store import CatalogStore


class CatalogServer:
    def __init__(
        self,
        store: Optional[CatalogStore] = None,
        clock: Optional[Callable[[], float]] = None,
        on_send: Optional[Callable[[int, Message], None]] = None,
    ):
        self.store = store if store is not None else CatalogStore(clock or time.time)
        self._on_send = on_send
        self._subs: dict[int, list[Message]] = {}
        self._sub_ids = itertools.count(1)
        self._fanned_upto = self.store.version

    # ------------------------------------------------------- mutation + fanout

    def probe_report(self, instance_id: str, status: str, reporter: str = "probe") -> int:
        self.store.probe_report(instance_id, status, reporter)
        self._fanout()
        return self.store.version

    def set_override(
        self,
        instance_id: str,
        ttl: float,
        status: str = "unavailable",
        reason: str = "",
        by: str = "admin",
    ) -> int:
        self.store.set_override(instance_id, ttl, status, reason, by)
        self._fanout()
        return self.store.version

    def revoke_override(self, instance_id: str) -> int:
        self.store.revoke_override(instance_id)
        self._fanout()
        return self.store.version

    def tick(self) -> int:
        """Advance-driven housekeeping: expire due overrides and push the
        resulting events. A real deployment calls this from a timer."""
        expired = self.store.sweep()
        self._fanout()
        return len(expired)

    def truncate_log(self) -> int:
        # Fan out first: live subscribers must see every event up to the
        # watermark before it is compacted away.
        self.store.sweep()
        self._fanout()
        return self.store.truncate()

    @property
    def version(self) -> int:
        return self.store.version

    # -------------------------------------------------------------- subscribe

    def subscribe(self) -> tuple[int, Snapshot]:
        self.store.sweep()
        self._fanout()
        sub_id = self._open_sub()
        msg = Snapshot(self.store.version, tuple(self.store.snapshot_records()))
        self._send(sub_id, msg, queue=False)
        return sub_id, msg

    def unsubscribe(self, sub_id: int) -> None:
        self._subs.pop(sub_id, None)

    def resume(self, token: int) -> tuple[int, Message]:
        self.store.sweep()  # expired overrides are settled before replay
        self._fanout()
        sub_id = self._open_sub()
        events = self.store.events_after(token)
        if events is None:
            msg: Message = Snapshot(self.store.version, tuple(self.store.snapshot_records()))
        else:
            latest: dict[str, object] = {}
            for event in events:
                latest[event.record.instance_id] = event.record
            msg = CatchUp(self.store.version, tuple(latest.values()))
        self._send(sub_id, msg, queue=False)
        return sub_id, msg

    def poll(self, sub_id: int) -> list[Message]:
        if sub_id not in self._subs:
            raise KeyError(f"unknown subscription {sub_id}")
        msgs, self._subs[sub_id] = self._subs[sub_id], []
        return msgs

    # ----------------------------------------------------------------- intern

    def _open_sub(self) -> int:
        sub_id = next(self._sub_ids)
        self._subs[sub_id] = []
        return sub_id

    def _send(self, sub_id: int, msg: Message, queue: bool) -> None:
        if queue:
            self._subs[sub_id].append(msg)
        if self._on_send is not None:
            self._on_send(sub_id, msg)

    def _fanout(self) -> None:
        if self.store.version == self._fanned_upto:
            return
        if self._fanned_upto < self.store.snapshot_version:
            # truncate_log() fans out before compacting, so this is defensive.
            self._fanned_upto = self.store.snapshot_version
        events = [
            e for e in self.store.log if e.version > self._fanned_upto
        ]
        self._fanned_upto = self.store.version
        if not events:
            return
        msg = Delta(self.store.version, tuple(e.record for e in events))
        for sub_id in self._subs:
            self._send(sub_id, msg, queue=True)
