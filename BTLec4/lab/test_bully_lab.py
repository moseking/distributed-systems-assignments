"""Tests for Lecture 04. Run from lab/ with python -B -m unittest discover -s . -v."""

from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import unittest

from bully_lab import (
    Bully, Cluster, Trace, demonstrate, MEMBERS, HEARTBEAT, FAILURE_TIMEOUT,
    OK_TIMEOUT, COORD_TIMEOUT,
)


class ProtocolTests(unittest.TestCase):
    """Drive the same protocol code with a controlled monotonic clock."""

    def setUp(self):
        self.sent = []
        self.log = []

    def node(self, pid):
        return Bully(pid, lambda *packet: self.sent.append(packet), self.log.append)

    def test_heartbeat_resets_timeout(self):
        p = self.node(2)
        p.receive(5, "HEARTBEAT", 5, 0)
        p.receive(5, "HEARTBEAT", 5, HEARTBEAT)
        p.tick(FAILURE_TIMEOUT)
        self.assertEqual(p.phase, "FOLLOWER")
        self.assertFalse(self.sent)
        p.tick(HEARTBEAT + FAILURE_TIMEOUT)
        self.assertEqual(p.phase, "SUSPECT")
        p.tick(p.deadline)
        self.assertEqual(self.sent, [(3, "ELECTION", 5), (4, "ELECTION", 5),
                                     (5, "ELECTION", 5)])

    def test_late_heartbeat_cancels_suspicion(self):
        p = self.node(2)
        p.receive(5, "HEARTBEAT", 5, 0)
        p.tick(FAILURE_TIMEOUT)
        self.assertEqual(p.phase, "SUSPECT")
        p.receive(5, "HEARTBEAT", 5, FAILURE_TIMEOUT + 0.02)
        p.tick(FAILURE_TIMEOUT + 0.15)
        self.assertEqual(p.phase, "FOLLOWER")
        self.assertFalse(self.sent)

    def test_only_current_leader_resets_detector(self):
        p = self.node(1)
        p.receive(5, "HEARTBEAT", 5, 0)
        p.receive(3, "HEARTBEAT", 3, 0.3)
        p.tick(FAILURE_TIMEOUT)
        self.assertEqual(p.phase, "SUSPECT")

    def test_reply_then_take_over_without_duplicate_round(self):
        p = self.node(3)
        p.receive(2, "ELECTION", 5, 1)
        p.receive(1, "ELECTION", 5, 1.01)
        self.assertEqual(self.sent, [(2, "OK", 5), (4, "ELECTION", 5),
                                     (5, "ELECTION", 5), (1, "OK", 5)])
        self.assertEqual(p.deadline, 1 + OK_TIMEOUT)

    def test_ok_blocks_self_promotion(self):
        p = self.node(2)
        p.start_election(0)
        p.receive(3, "OK", 5, 0.01)
        p.tick(OK_TIMEOUT)
        self.assertEqual(p.phase, "WAIT_COORDINATOR")
        self.assertFalse(any(kind == "COORDINATOR" for _, kind, _ in self.sent))
        p.receive(4, "COORDINATOR", 5, 0.3)
        self.assertEqual((p.leader, p.phase, p.beats), (4, "FOLLOWER", 0))

    def test_missing_announcement_retries(self):
        p = self.node(3)
        p.start_election(0)
        p.receive(4, "OK", 5, 0.1)
        self.sent.clear()
        p.tick(0.1 + COORD_TIMEOUT)
        self.assertEqual(self.sent, [(4, "ELECTION", 5), (5, "ELECTION", 5)])
        self.assertEqual(p.phase, "WAIT_OK")

    def test_timeout_then_victory_broadcast(self):
        p = self.node(4)
        p.start_election(0)
        p.tick(OK_TIMEOUT - 0.001)
        self.assertEqual(self.sent, [(5, "ELECTION", 5)])
        self.assertEqual(p.phase, "WAIT_OK")
        p.tick(OK_TIMEOUT)
        self.assertEqual((p.leader, p.phase), (4, "LEADER"))
        self.assertEqual(self.sent[1:], [(i, "COORDINATOR", 5) for i in (1, 2, 3)])

    def test_recover_lost_coordinator_by_retry(self):
        p = self.node(4)
        p.start_election(0)
        p.tick(OK_TIMEOUT)
        self.sent.clear()
        p.receive(2, "ELECTION", 5, 1.0)
        self.assertEqual(self.sent, [(2, "OK", 5), (2, "COORDINATOR", 5)])
        self.assertEqual(p.phase, "LEADER")

    def test_lower_ok_and_announcement_are_ignored(self):
        p = self.node(4)
        p.start_election(0)
        p.receive(2, "OK", 5, 0.05)
        p.receive(3, "COORDINATOR", 5, 0.06)
        self.assertEqual((p.leader, p.phase), (5, "WAIT_OK"))

    def test_stale_round_cannot_replace_winner(self):
        p = self.node(1)
        p.receive(4, "COORDINATOR", 5, 0.9)
        p.receive(3, "COORDINATOR", 5, 1)
        p.receive(5, "HEARTBEAT", 5, 1.02)
        p.receive(4, "HEARTBEAT", 4, 1.04)
        self.assertEqual((p.leader, p.beats), (4, 1))


class SocketTests(unittest.TestCase):
    """Use real threads, ephemeral UDP ports and the normal failure detector."""

    def test_healthy_cluster_and_cleanup(self):
        trace = Trace()
        with Cluster(trace) as group:
            self.assertEqual(len({node.address for node in group.nodes.values()}), 5)
            self.assertEqual(len({node.ident for node in group.nodes.values()}), 5)
            group.wait_for_leader(MEMBERS, 5)
            time.sleep(FAILURE_TIMEOUT + HEARTBEAT)
            views = group.wait_for_leader(MEMBERS, 5)
            self.assertTrue(all(views[i].heartbeats >= 3 for i in (1, 2, 3, 4)))
            self.assertFalse(any("ELECTION" in line for line in trace.lines))
        for node in group.nodes.values():
            self.assertFalse(node.is_alive())
            self.assertEqual(node.sock.fileno(), -1)
            self.assertIsNone(node.error)

    def test_default_trace_and_convergence(self):
        trace = Trace()
        views = demonstrate(trace)
        self.assertEqual({i: v.leader for i, v in views.items()}, {1: 4, 2: 4, 3: 4, 4: 4})
        lines = trace.lines
        text = "\n".join(lines)
        self.assertEqual(text.count("NEW LEADER!"), 1)
        self.assertIn("[P3] Recv ELECTION -> Reply OK to P2", text)
        self.assertIn("[P4] Recv ELECTION -> Reply OK to P2", text)
        for pid in (1, 2, 3):
            self.assertIn(f"[P{pid}] Recv COORDINATOR from P4", text)
            self.assertGreaterEqual(views[pid].heartbeats, 2)
        sequence = ["Active Leader P5 terminated", "[P2] Heartbeat timeout",
                    "[P2] Send ELECTION -> P3, P4, P5", "[P4] Send ELECTION -> P5",
                    "[P4] Timeout waiting for P5 -> NEW LEADER!",
                    "[P4] Broadcast COORDINATOR victory to P1, P2, P3", "[VERIFY] PASS"]
        positions = [next(i for i, line in enumerate(lines) if key in line) for key in sequence]
        self.assertEqual(positions, sorted(positions))

    def test_different_initiators_same_winner(self):
        for first in (1, 3, 4):
            with self.subTest(first=first):
                trace = Trace()
                result = demonstrate(trace, first)
                self.assertEqual(result[4].phase, "LEADER")
                election = next(line for line in trace.lines if "Send ELECTION" in line)
                self.assertIn(f"[P{first}]", election)
                self.assertEqual(sum("NEW LEADER!" in line for line in trace.lines), 1)

    def test_second_crash_elects_next_highest(self):
        with Cluster(Trace()) as group:
            group.wait_for_leader(MEMBERS, 5)
            for leader in (5, 4):
                group.crash(leader)
                self.assertFalse(group.nodes[leader].is_alive())
                self.assertEqual(group.nodes[leader].sock.fileno(), -1)
                survivors = tuple(range(1, leader))
                views = group.wait_for_leader(survivors, leader - 1)
                self.assertEqual([i for i, v in views.items() if v.phase == "LEADER"],
                                 [leader - 1])

    def test_cli_log_matches_console(self):
        script = Path(__file__).with_name("bully_lab.py")
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "demo.log"
            proc = subprocess.run([sys.executable, "-B", str(script), "--log", str(log)],
                                  text=True, capture_output=True, check=True, timeout=20)
            text = log.read_text(encoding="utf-8")
            self.assertEqual(proc.stdout, text)
            times = [float(t) for t in re.findall(r"^\s*(\d+\.\d+)s ", text, re.M)]
            self.assertEqual(len(times), len(text.splitlines()))
            self.assertEqual(times, sorted(times))
            self.assertIn("[VERIFY] PASS", text)


if __name__ == "__main__":
    unittest.main()
