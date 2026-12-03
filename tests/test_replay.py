"""Replay on subscription disconnect/resume: no missed updates, and expired
overrides must never be resurrected by a replay."""

import unittest

from catalog import (
    AVAILABLE,
    UNAVAILABLE,
    CatchUp,
    CatalogServer,
    Consumer,
    Delta,
    ManualClock,
)


def assert_converged(testcase, consumer, server):
    """Consumer state equals server state on every instance, and the consumer
    has acked exactly the server version."""
    server_records = server.store.records
    testcase.assertEqual(set(consumer.state), set(server_records))
    for iid, rec in server_records.items():
        got = consumer.state[iid]
        testcase.assertEqual(
            (got.effective, got.base, got.override),
            (rec.effective, rec.base, rec.override),
            f"instance {iid}",
        )
    testcase.assertEqual(consumer.acked, server.version)


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.clock = ManualClock()
        self.server = CatalogServer(clock=self.clock)
        for i in range(5):
            self.server.probe_report(f"i-{i}", AVAILABLE)

    def test_resume_catches_up_every_missed_update(self):
        c = Consumer(self.server)
        c.connect()
        c.disconnect()
        # While away: flaps, an override, and its revocation.
        self.server.probe_report("i-0", UNAVAILABLE)
        self.server.probe_report("i-1", UNAVAILABLE)
        self.server.set_override("i-2", ttl=500, reason="deploy")
        self.server.probe_report("i-1", AVAILABLE)
        self.server.revoke_override("i-2")
        self.server.probe_report("i-3", UNAVAILABLE)
        c.resume()
        assert_converged(self, c, self.server)

    def test_resume_never_resurrects_expired_override(self):
        c = Consumer(self.server)
        c.connect()
        c.disconnect()
        # Override is set AND expires entirely while the consumer is away.
        self.server.set_override("i-0", ttl=30, reason="deploy")
        self.server.set_override("i-1", ttl=30, reason="deploy")
        self.clock.advance(31)
        self.server.tick()  # sweeper expires both while c is disconnected
        c.resume()
        # The replay must not contain any record carrying an override that is
        # already expired at resume time — it must never even transiently
        # re-activate.
        for rec in c.catchup_records():
            if rec.override is not None:
                self.assertGreater(
                    rec.override.expires_at,
                    self.clock.now,
                    f"resurrected expired override on {rec.instance_id}",
                )
        self.assertIsNone(c.record("i-0").override)
        self.assertIsNone(c.record("i-1").override)
        self.assertEqual(c.record("i-0").effective, AVAILABLE)
        assert_converged(self, c, self.server)

    def test_catchup_is_coalesced_per_instance(self):
        c = Consumer(self.server)
        c.connect()
        c.disconnect()
        # Many changes to the same instance while away...
        for _ in range(4):
            self.server.probe_report("i-0", UNAVAILABLE)
            self.server.probe_report("i-0", AVAILABLE)
        self.server.probe_report("i-0", UNAVAILABLE)
        c.resume()
        replayed = [r for r in c.catchup_records() if r.instance_id == "i-0"]
        # ...collapse into exactly one record: the latest.
        self.assertEqual(len(replayed), 1)
        self.assertEqual(replayed[0].effective, UNAVAILABLE)
        self.assertEqual(replayed[0].version, c.acked)

    def test_live_consumer_does_see_override_lifecycle(self):
        # Contrast with replay: a *connected* consumer sees the override appear
        # and then expire — that is correct live behavior, not resurrection.
        c = Consumer(self.server)
        c.connect()
        self.server.set_override("i-0", ttl=30, reason="deploy")
        c.poll()
        self.assertIsNotNone(c.record("i-0").override)
        self.clock.advance(31)
        self.server.tick()
        c.poll()
        rec = c.record("i-0")
        self.assertIsNone(rec.override)
        self.assertEqual(rec.effective, AVAILABLE)

    def test_resume_without_changes_is_empty(self):
        c = Consumer(self.server)
        c.connect()
        c.disconnect()
        c.resume()
        self.assertEqual(c.catchup_records(), [])
        self.assertEqual(c.acked, self.server.version)

    def test_consumers_track_independent_versions(self):
        c1, c2 = Consumer(self.server, "c1"), Consumer(self.server, "c2")
        c1.connect()
        self.server.probe_report("i-0", UNAVAILABLE)
        c2.connect()  # joins later, at a later version
        c2.disconnect()
        self.server.probe_report("i-1", UNAVAILABLE)
        self.server.set_override("i-2", ttl=100, reason="x")
        c1.poll()
        c2.resume()
        assert_converged(self, c1, self.server)
        assert_converged(self, c2, self.server)

    def test_acked_versions_are_monotonic_across_reconnects(self):
        c = Consumer(self.server)
        c.connect()
        seen = [c.acked]
        for round_ in range(3):
            c.disconnect()
            self.server.probe_report("i-0", UNAVAILABLE if round_ % 2 else AVAILABLE)
            c.resume()
            seen.append(c.acked)
        self.assertEqual(seen, sorted(seen))
        self.assertEqual(seen[-1], self.server.version)

    def test_updates_after_resume_flow_live_again(self):
        c = Consumer(self.server)
        c.connect()
        c.disconnect()
        self.server.probe_report("i-0", UNAVAILABLE)
        c.resume()
        # Back on live delivery: new updates arrive as Deltas, not CatchUps.
        self.server.probe_report("i-1", UNAVAILABLE)
        msgs = c.poll()
        self.assertEqual(msgs, 1)
        self.assertEqual(c.history[-1][0], "Delta")
        assert_converged(self, c, self.server)


if __name__ == "__main__":
    unittest.main()
