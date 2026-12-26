"""WAL and state-machine invariants without child processes."""
import json
import sys
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from two_phase_commit import Coordinator, Participant, append_wal, read_wal  # noqa: E402


class StateMachineUnitTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="2pc_unit_")
        self.wal = Path(self.temp.name)
        self.ports = {"P1": 1, "P2": 2, "P3": 3}

    def tearDown(self):
        self.temp.cleanup()

    def test_wal_order_and_idempotent_decision(self):
        p = Participant("P1", self.wal, 4)
        self.assertEqual(p.vote("A")["vote"], "VOTE_COMMIT")
        self.assertEqual(p.decide("A", "GLOBAL_COMMIT")["ack"], "ACK")
        self.assertEqual(p.decide("A", "GLOBAL_COMMIT")["ack"], "ACK")
        self.assertEqual([r["event"] for r in read_wal(self.wal, "P1")],
                         ["INIT", "VOTE_COMMIT", "GLOBAL_COMMIT", "ACK", "ACK"])

    def test_conflicting_decision_rejected(self):
        p = Participant("P1", self.wal, 4)
        p.vote("A")
        p.decide("A", "GLOBAL_COMMIT")
        self.assertIn("error", p.decide("A", "GLOBAL_ABORT"))
        self.assertEqual(p.states["A"], "GLOBAL_COMMIT")

    def test_init_recovery_aborts_locally(self):
        append_wal(self.wal, "P1", "A", "INIT")
        p = Participant("P1", self.wal, 4)
        self.assertEqual(p.states["A"], "ABORTED")
        self.assertEqual(read_wal(self.wal, "P1")[-1]["event"], "LOCAL_ABORT")

    def test_ready_recovery_remains_blocked(self):
        append_wal(self.wal, "P1", "A", "INIT")
        append_wal(self.wal, "P1", "A", "VOTE_COMMIT")
        p = Participant("P1", self.wal, 4)
        self.assertEqual(p.states["A"], "READY")

    def test_coordinator_wait_recovery_aborts(self):
        append_wal(self.wal, "COORD", "A", "START_2PC")
        c = Coordinator(self.wal, self.ports)
        self.assertEqual(c.decisions["A"], "GLOBAL_ABORT")
        self.assertEqual(read_wal(self.wal, "COORD")[-1]["event"], "GLOBAL_ABORT")

    def test_coordinator_keeps_durable_commit(self):
        append_wal(self.wal, "COORD", "A", "START_2PC")
        append_wal(self.wal, "COORD", "A", "GLOBAL_COMMIT")
        c = Coordinator(self.wal, self.ports)
        self.assertEqual(c.decisions["A"], "GLOBAL_COMMIT")
        self.assertEqual(len([r for r in read_wal(self.wal, "COORD") if r["event"] in ("GLOBAL_COMMIT", "GLOBAL_ABORT")]), 1)

    def test_torn_final_wal_line_ignored(self):
        append_wal(self.wal, "P1", "A", "INIT")
        with (self.wal / "P1.jsonl").open("ab") as stream:
            stream.write(b'{"tx":"unfinished"')
        self.assertEqual(len(read_wal(self.wal, "P1")), 1)
        append_wal(self.wal, "P1", "A", "LOCAL_ABORT")
        self.assertEqual([r["event"] for r in read_wal(self.wal, "P1")], ["INIT", "LOCAL_ABORT"])


    def test_commit_requires_ready(self):
        p = Participant("P1", self.wal, 4)
        self.assertIn("error", p.decide("A", "GLOBAL_COMMIT"))
        self.assertFalse(read_wal(self.wal, "P1"))

    def test_lock_survives_reboot_and_releases_on_abort(self):
        p = Participant("P1", self.wal, 4)
        p.vote("A")
        p = Participant("P1", self.wal, 4)
        self.assertEqual(p.vote("B")["vote"], "VOTE_ABORT")
        self.assertIn("error", p.decide("B", "GLOBAL_COMMIT"))
        p.decide("A", "GLOBAL_ABORT")
        self.assertEqual(p.value, 0)
        self.assertEqual(p.vote("C")["vote"], "VOTE_COMMIT")

    def test_commit_applied_once_across_reboot(self):
        p = Participant("P1", self.wal, 4)
        p.vote("A")
        self.assertEqual(p.value, 0)
        p.decide("A", "GLOBAL_COMMIT")
        p = Participant("P1", self.wal, 4)
        p.decide("A", "GLOBAL_COMMIT")
        self.assertEqual(p.value, 1)

    def test_fsync_before_vote_and_ack(self):
        p = Participant("P1", self.wal, 4)
        with patch("two_phase_commit.os.fsync") as sync:
            self.assertEqual(p.vote("A")["vote"], "VOTE_COMMIT")
            self.assertEqual(sync.call_count, 2)
            self.assertEqual(p.decide("A", "GLOBAL_COMMIT")["ack"], "ACK")
            self.assertEqual(sync.call_count, 4)

    def test_sync_failure_prevents_positive_vote(self):
        p = Participant("P1", self.wal, 4)
        with patch("two_phase_commit.os.fsync", side_effect=[None, OSError("sync failed")]):
            with self.assertRaises(OSError):
                p.vote("A")
        self.assertNotIn("A", p.votes)

    def test_wrong_transaction_query_does_not_unblock(self):
        p = Participant("P1", self.wal, 4)
        p.vote("A")
        p = Participant("P1", self.wal, 4)
        with patch("two_phase_commit.rpc", return_value={"tx": "B", "decision": "GLOBAL_COMMIT"}):
            p.recover_ready()
        self.assertEqual(p.states["A"], "READY")

    def test_query_obeys_same_crash_boundary_as_direct_decision(self):
        p = Participant("P1", self.wal, 4)
        p.vote("A")
        p = Participant("P1", self.wal, 4, "before_decision_log")
        with patch("two_phase_commit.rpc", return_value={"tx": "A", "decision": "GLOBAL_COMMIT"}), \
             patch("two_phase_commit.os._exit", side_effect=SystemExit(70)):
            with self.assertRaises(SystemExit):
                p.recover_ready()
        self.assertEqual(p.states["A"], "READY")
        self.assertEqual(read_wal(self.wal, "P1")[-1]["event"], "VOTE_COMMIT")

    def test_cannot_transmit_unlogged_decision(self):
        c = Coordinator(self.wal, self.ports)
        with self.assertRaises(ValueError):
            c.deliver("A", "GLOBAL_COMMIT")

    def test_corrupt_complete_record_rejected(self):
        (self.wal / "P1.jsonl").write_bytes(b'not json\n')
        with self.assertRaises(json.JSONDecodeError):
            Participant("P1", self.wal, 4)


if __name__ == "__main__":
    unittest.main()
