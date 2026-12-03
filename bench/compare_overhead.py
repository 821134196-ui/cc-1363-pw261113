"""Benchmark: propagation overhead of "full snapshot on every change" vs.
"snapshot + increments" (with and without log truncation).

The same seeded workload runs against both strategies. We meter every message
the server hands to a consumer (JSON-encoded, as it would be on the wire) and
report messages / bytes / largest message / resync cost for the consumer that
disconnects and reconnects mid-run.

Run:  python3 bench/compare_overhead.py
"""

from __future__ import annotations

import json
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from catalog import (  # noqa: E402
    AVAILABLE,
    UNAVAILABLE,
    CatalogServer,
    CatalogStore,
    Consumer,
    ManualClock,
    Snapshot,
    message_to_dict,
)


class Meter:
    def __init__(self):
        self.messages = 0
        self.bytes = 0
        self.max_message_bytes = 0
        self.resync_messages = 0
        self.resync_bytes = 0

    def send(self, msg, resync: bool = False):
        size = len(json.dumps(message_to_dict(msg)))
        self.messages += 1
        self.bytes += size
        self.max_message_bytes = max(self.max_message_bytes, size)
        if resync:
            self.resync_messages += 1
            self.resync_bytes += size


def make_workload(seed: int, n_instances: int, n_ops: int):
    rng = random.Random(seed)
    ops = []
    for _ in range(n_ops):
        iid = f"i-{rng.randrange(n_instances)}"
        r = rng.random()
        if r < 0.70:
            ops.append(("probe", iid, rng.choice([AVAILABLE, UNAVAILABLE])))
        elif r < 0.82:
            ops.append(("override", iid, rng.choice([20.0, 60.0])))
        elif r < 0.90:
            ops.append(("revoke", iid))
        else:
            ops.append(("tick", rng.choice([5.0, 30.0])))
    return ops


def apply_op(target, clock, op):
    kind = op[0]
    if kind == "probe":
        target.probe_report(op[1], op[2])
    elif kind == "override":
        target.set_override(op[1], ttl=op[2], reason="deploy")
    elif kind == "revoke":
        target.revoke_override(op[1])
    elif kind == "tick":
        clock.advance(op[1])
        # Server.tick() sweeps + fans out; a raw store just sweeps.
        target.tick() if isinstance(target, CatalogServer) else target.sweep()
    else:  # pragma: no cover
        raise ValueError(op)


def canonical(records):
    return {
        iid: (r.effective, r.base, r.override.status if r.override else None)
        for iid, r in records.items()
    }


# ------------------------------------------------- strategy A: snapshot always


def run_snapshot_always(workload, n_consumers, dc_window):
    """Every version change -> full snapshot to every connected consumer."""
    clock = ManualClock()
    store = CatalogStore(clock)
    meter = Meter()
    replicas: list[dict] = [dict() for _ in range(n_consumers)]
    online = [True] * n_consumers

    def deliver(msg, idx, resync=False):
        meter.send(msg, resync=resync)
        replicas[idx] = {r.instance_id: r for r in msg.records}

    def snapshot_msg():
        return Snapshot(store.version, tuple(store.snapshot_records()))

    for i in range(n_consumers):  # initial subscribe
        deliver(snapshot_msg(), i)

    dc_start, dc_end = dc_window
    for step, op in enumerate(workload):
        if step == dc_start:
            online[0] = False
        if step == dc_end:
            online[0] = True
            deliver(snapshot_msg(), 0, resync=True)  # reconnect = full snapshot
        before = store.version
        apply_op(store, clock, op)
        if store.version != before:
            msg = snapshot_msg()
            for i in range(n_consumers):
                if online[i]:
                    deliver(msg, i)
    return meter, [canonical(r) for r in replicas]


# -------------------------------------- strategy B: snapshot + increments


def run_snapshot_plus_delta(workload, n_consumers, dc_window, truncate_at=None):
    clock = ManualClock()
    meter = Meter()
    resync_flag = {"active": False}

    def on_send(sub_id, msg):
        meter.send(msg, resync=resync_flag["active"])

    server = CatalogServer(clock=clock, on_send=on_send)
    consumers = [Consumer(server, f"c{i}") for i in range(n_consumers)]
    for c in consumers:
        c.connect()

    dc_start, dc_end = dc_window
    for step, op in enumerate(workload):
        if step == dc_start:
            consumers[0].disconnect()
        if step == dc_end:
            resync_flag["active"] = True
            consumers[0].resume()  # CatchUp, or Snapshot if log was truncated
            resync_flag["active"] = False
        if truncate_at is not None and step == truncate_at:
            server.truncate_log()
        apply_op(server, clock, op)
        for c in consumers:
            if c.connected:
                c.poll()
    return meter, [canonical(c.state) for c in consumers]


# ---------------------------------------------------------------------------


def fmt(n):
    return f"{n:,}"


def main():
    print("# Propagation overhead: full snapshot vs. snapshot + increments\n")
    print("| instances | strategy | messages | bytes | avg msg | max msg | resync bytes (1 consumer) |")
    print("|---:|---|---:|---:|---:|---:|---:|")
    for n_instances in (50, 200, 800):
        n_ops, n_consumers = 4000, 6
        workload = make_workload(seed=42, n_instances=n_instances, n_ops=n_ops)
        dc_window = (int(n_ops * 0.35), int(n_ops * 0.65))
        truncate_at = int(n_ops * 0.50)

        m_a, final_a = run_snapshot_always(workload, n_consumers, dc_window)
        m_b, final_b = run_snapshot_plus_delta(workload, n_consumers, dc_window)
        m_t, final_t = run_snapshot_plus_delta(
            workload, n_consumers, dc_window, truncate_at=truncate_at
        )

        # Correctness: all strategies and all consumers converge identically.
        assert final_a == final_b == final_t, "strategies diverged!"
        assert all(s == final_a[0] for s in final_a), "consumers diverged!"

        rows = [
            ("snapshot every change", m_a),
            ("snapshot + increments", m_b),
            ("snapshot + increments (log truncated)", m_t),
        ]
        if n_instances != 50:
            print(header := "| instances | strategy | messages | bytes | avg msg | max msg | resync bytes (1 consumer) |")
            print("|---:|---|---:|---:|---:|---:|---:|")
        for name, m in rows:
            avg = m.bytes // max(m.messages, 1)
            print(
                f"| {n_instances} | {name} | {fmt(m.messages)} | {fmt(m.bytes)} "
                f"| {fmt(avg)} | {fmt(m.max_message_bytes)} | {fmt(m.resync_bytes)} |"
            )
        ratio = m_a.bytes / max(m_b.bytes, 1)
        print(
            f"\n**{n_instances} instances:** snapshot+increments cuts bytes "
            f"{ratio:.1f}x vs. snapshot-every-change.\n"
        )


if __name__ == "__main__":
    main()
