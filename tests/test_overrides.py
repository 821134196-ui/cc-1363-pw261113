"""Override semantics: temporary admin overrides vs. continuously reported
probe base state."""

import unittest

from catalog import (
    AVAILABLE,
    UNAVAILABLE,
    CatalogServer,
    Consumer,
    ManualClock,
    Snapshot,
)


class OverrideTests(unittest.TestCase):
    def setUp(self):
        self.clock = ManualClock()
        self.server = CatalogServer(clock=self.clock)
        self.consumer = Consumer(self.server, "c1")

    def test_probe_report_establishes_base_state(self):
        self.server.probe_report("i-1", AVAILABLE, reporter="probe-eu")
        self.consumer.connect()
        rec = self.consumer.record("i-1")
        self.assertEqual(rec.effective, AVAILABLE)
        self.assertEqual(rec.base, AVAILABLE)
        self.assertIsNone(rec.override)

    def test_override_marks_instance_unavailable(self):
        self.server.probe_report("i-1", AVAILABLE)
        self.consumer.connect()
        self.server.set_override("i-1", ttl=60, reason="deploy", by="ops")
        self.consumer.poll()
        rec = self.consumer.record("i-1")
        self.assertEqual(rec.effective, UNAVAILABLE)
        self.assertEqual(rec.base, AVAILABLE)  # base untouched
        self.assertEqual(rec.override.reason, "deploy")
        self.assertEqual(rec.override.set_by, "ops")

    def test_probes_keep_reporting_during_override(self):
        self.server.probe_report("i-1", AVAILABLE)
        self.consumer.connect()
        self.server.set_override("i-1", ttl=60, reason="deploy")
        self.consumer.poll()
        # Remote probe keeps reporting; base must stay fresh even though the
        # effective state is still pinned by the override.
        self.server.probe_report("i-1", UNAVAILABLE)
        self.consumer.poll()
        rec = self.consumer.record("i-1")
        self.assertEqual(rec.effective, UNAVAILABLE)  # still the override
        self.assertEqual(rec.base, UNAVAILABLE)  # but base moved on
        self.assertIsNotNone(rec.override)

    def test_expiry_reverts_to_latest_base_not_stale_base(self):
        self.server.probe_report("i-1", AVAILABLE)
        self.consumer.connect()
        self.server.set_override("i-1", ttl=30, reason="deploy")
        # Real outage starts (and is reported) while the override is active.
        self.server.probe_report("i-1", UNAVAILABLE)
        self.consumer.poll()
        self.clock.advance(31)
        self.server.tick()  # sweeper runs
        self.consumer.poll()
        rec = self.consumer.record("i-1")
        # The override is gone; effective must reflect the *latest* base
        # (unavailable), not the base from when the override was set.
        self.assertIsNone(rec.override)
        self.assertEqual(rec.effective, UNAVAILABLE)
        self.assertEqual(rec.base, UNAVAILABLE)
        # Probe reports the instance healthy again -> normal flow resumes.
        self.server.probe_report("i-1", AVAILABLE)
        self.consumer.poll()
        self.assertEqual(self.consumer.record("i-1").effective, AVAILABLE)

    def test_revoke_reverts_to_latest_base_immediately(self):
        self.server.probe_report("i-1", AVAILABLE)
        self.consumer.connect()
        self.server.set_override("i-1", ttl=300, reason="deploy")
        self.server.probe_report("i-1", UNAVAILABLE)  # base moved under override
        self.consumer.poll()
        self.server.revoke_override("i-1")
        self.consumer.poll()
        rec = self.consumer.record("i-1")
        self.assertIsNone(rec.override)
        self.assertEqual(rec.effective, UNAVAILABLE)  # latest base, not "available"

    def test_resetting_override_extends_ttl(self):
        self.server.probe_report("i-1", AVAILABLE)
        self.server.set_override("i-1", ttl=30, reason="deploy")
        self.clock.advance(20)
        self.server.set_override("i-1", ttl=100, reason="deploy extended")
        self.clock.advance(50)  # original TTL would have expired at t+30
        self.server.tick()
        rec = self.server.store.records["i-1"]
        self.assertIsNotNone(rec.override)
        self.assertEqual(rec.override.reason, "deploy extended")
        self.assertEqual(rec.effective, UNAVAILABLE)

    def test_expired_override_never_served(self):
        # Even with no sweeper run, a fresh subscriber must not see an
        # override whose TTL has already passed.
        self.server.probe_report("i-1", AVAILABLE)
        self.server.set_override("i-1", ttl=30, reason="deploy")
        self.clock.advance(3600)
        late = Consumer(self.server, "late")
        late.connect()
        rec = late.record("i-1")
        self.assertIsNone(rec.override)
        self.assertEqual(rec.effective, AVAILABLE)

    def test_revoke_without_override_is_noop(self):
        self.server.probe_report("i-1", AVAILABLE)
        version = self.server.version
        self.server.revoke_override("i-1")
        self.assertEqual(self.server.version, version)  # no event emitted

    def test_override_on_unknown_instance(self):
        # Admin may pre-mark an instance no probe has reported yet.
        self.server.set_override("i-9", ttl=60, reason="quarantine")
        self.consumer.connect()
        rec = self.consumer.record("i-9")
        self.assertEqual(rec.effective, UNAVAILABLE)
        self.assertIsNone(rec.base)
        self.clock.advance(61)
        self.server.tick()
        self.consumer.poll()
        self.assertEqual(self.consumer.record("i-9").effective, "unknown")


if __name__ == "__main__":
    unittest.main()
