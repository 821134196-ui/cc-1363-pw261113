"""Consumer: maintains a local replica of the catalog via the subscription
protocol, acking versions by using them as resume tokens."""

from __future__ import annotations

from typing import Optional

from .models import CatchUp, Delta, Message, Record, Snapshot
from .server import CatalogServer


class Consumer:
    def __init__(self, server: CatalogServer, name: str = "consumer"):
        self.server = server
        self.name = name
        self.state: dict[str, Record] = {}
        self.acked: int = 0  # resume token: version we are caught up through
        self.sub_id: Optional[int] = None
        # (message kind, record) — instrumentation for tests/benchmarks
        self.history: list[tuple[str, Record]] = []

    @property
    def connected(self) -> bool:
        return self.sub_id is not None

    def connect(self) -> None:
        self.sub_id, msg = self.server.subscribe()
        self._apply(msg)

    def disconnect(self) -> None:
        if self.sub_id is not None:
            self.server.unsubscribe(self.sub_id)
            self.sub_id = None

    def resume(self) -> None:
        """Reconnect with the last acked version; the server answers with a
        coalesced CatchUp or, if the log was truncated past us, a Snapshot."""
        if self.connected:
            self.disconnect()
        self.sub_id, msg = self.server.resume(self.acked)
        self._apply(msg)

    def poll(self) -> int:
        """Drain live increments; returns how many messages were applied."""
        if self.sub_id is None:
            raise RuntimeError(f"{self.name}: not connected")
        msgs = self.server.poll(self.sub_id)
        for msg in msgs:
            self._apply(msg)
        return len(msgs)

    def _apply(self, msg: Message) -> None:
        kind = type(msg).__name__
        if isinstance(msg, Snapshot):
            self.state = {r.instance_id: r for r in msg.records}
            for r in msg.records:
                self.history.append((kind, r))
        else:
            assert isinstance(msg, (Delta, CatchUp))
            for r in msg.records:
                cur = self.state.get(r.instance_id)
                if cur is None or r.version > cur.version:
                    self.state[r.instance_id] = r
                    self.history.append((kind, r))
        # Ack the version this message caught us up to; never move backwards.
        self.acked = max(self.acked, msg.version)

    # convenience for tests -------------------------------------------------

    def record(self, instance_id: str) -> Optional[Record]:
        return self.state.get(instance_id)

    def catchup_records(self) -> list[Record]:
        return [r for kind, r in self.history if kind == "CatchUp"]
