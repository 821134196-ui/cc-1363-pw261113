"""Log truncation: when the event log is compacted, stale resume tokens fall
back to a full snapshot; recent tokens still get a coalesced CatchUp."""

import unittest

from catalog import (
    AVAILABLE,
    UNAVAILABLE,
    CatalogServer,
    Consumer,
    ManualClock,
    Snapshot,
)
from catalog.models import CatchUp

from tests.test_replay import assert_converged


class TruncationTests(unittest.TestCase):
    def setUp(self):
        self.clock = ManualClock()
        self.server = CatalogServer(clock=self.clock)
        for i in range(4):
            self.server.probe_report(f"i-{i}", AVAILABLE)

    def test_stale_consumer_gets_full_snapshot_after_truncate(self):
        c = Consumer(self.server)
        c.connect()
        c.disconnect()
        # Changes happen, then the log is compacted past the consumer's token.
        self.server.probe_report("i-0", UNAVAILABLE)
        self.server.set_override("i-1", ttl=500, reason="deploy")
        self.server.truncate_log()
        self.assertLess(c.acked, self.server.store.snapshot_version)
        # More changes after truncation.
        self.server.probe_report("i-2", UNAVAILABLE)
        c.resume()
        # Last applied message must be a Snapshot, and state must converge.
        self.assertEqual(c.history[-1][0], "Snapshot")
        assert_converged(self, c, self.server)

    def test_recent_consumer_still_gets_catchup_after_truncate(self):
        c = Consumer(self.server)
        c.connect()
        self.server.probe_report("i-0", UNAVAILABLE)
        c.poll()  # ack everything so far: token == current version
        c.disconnect()
        self.server.truncate_log()  # watermark == token, nothing lost for c
        self.server.probe_report("i-1", UNAVAILABLE)
        c.resume()
        # The resume itself was a coalesced CatchUp, not a snapshot resync:
        # i-1's post-truncate change arrived via replay.
        self.assertEqual(c.history[-1][0], "CatchUp")
        self.assertEqual(c.history[-1][1].instance_id, "i-1")
        assert_converged(self, c, self.server)

    def test_truncation_preserves_version_continuity(self):
        c = Consumer(self.server)
        c.connect()
        before = self.server.version
        self.server.truncate_log()
        self.server.probe_report("i-0", UNAVAILABLE)
        self.assertEqual(self.server.version, before + 1)  # no reset, no gap
        c.poll()
        self.assertEqual(c.acked, before + 1)
        assert_converged(self, c, self.server)

    def test_snapshot_after_truncate_carries_no_expired_override(self):
        c = Consumer(self.server)
        c.connect()
        c.disconnect()
        self.server.set_override("i-0", ttl=30, reason="deploy")
        self.clock.advance(31)
        # Truncation sweeps first: the expired override is settled, then the
        # log (including its expiry event) is compacted into the watermark.
        self.server.truncate_log()
        c.resume()
        self.assertEqual(c.history[-1][0], "Snapshot")
        rec = c.record("i-0")
        self.assertIsNone(rec.override)
        self.assertEqual(rec.effective, AVAILABLE)
        assert_converged(self, c, self.server)

    def test_live_subscribers_unaffected_by_truncation(self):
        c = Consumer(self.server)
        c.connect()
        self.server.probe_report("i-0", UNAVAILABLE)
        self.server.truncate_log()
        self.server.probe_report("i-1", UNAVAILABLE)
        c.poll()  # every event was fanned out before/after compaction
        assert_converged(self, c, self.server)

    def test_repeated_truncation_and_resumes(self):
        c = Consumer(self.server)
        c.connect()
        for round_ in range(3):
            c.disconnect()
            self.server.probe_report("i-0", UNAVAILABLE if round_ % 2 else AVAILABLE)
            self.server.truncate_log()
            self.server.probe_report("i-1", UNAVAILABLE if round_ % 2 else AVAILABLE)
            c.resume()
            assert_converged(self, c, self.server)


if __name__ == "__main__":
    unittest.main()
