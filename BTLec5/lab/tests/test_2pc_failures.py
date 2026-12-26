"""Process-level failure matrix. Run with python -m unittest discover -s tests -v."""
from __future__ import annotations

import socket
import subprocess
import sys
import tempfile
import time
import unittest
import json
import os
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from two_phase_commit import FINAL, NAMES, read_wal, rpc  # noqa: E402


def free_ports(count: int) -> list[int]:
    sockets = [socket.socket() for _ in range(count)]
    try:
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


class ProcessLab(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="2pc_test_")
        self.wal = Path(self.temp.name)
        numbers = free_ports(4)
        self.ports = dict(zip(NAMES, numbers[:3]))
        self.coord_port = numbers[3]
        self.processes = {}
        self.history = []
        self.base = [sys.executable, "-B", str(ROOT / "two_phase_commit.py"),
                     "--wal-dir", str(self.wal), "--ports",
                     ",".join(str(self.ports[n]) for n in NAMES),
                     "--coord-port", str(self.coord_port)]

    def tearDown(self):
        try:
            for process in self.processes.values():
                if process.poll() is None:
                    process.terminate()
            for process in self.processes.values():
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=3)
                self.assertIsNotNone(process.poll(), "child process leaked")
            self.assert_consistent()
        finally:
            evidence_root = os.environ.get("TWO_PC_EVIDENCE_DIR")
            if evidence_root:
                destination = Path(evidence_root) / self._testMethodName
                destination.mkdir(parents=True, exist_ok=False)
                for path in self.wal.iterdir():
                    if path.is_file():
                        shutil.copy2(path, destination / path.name)
                processes = [{"node": name, "hook": hook, "drop_decision": drop,
                              "pid": proc.pid, "exit_code": proc.poll()}
                             for name, hook, drop, proc in self.history]
                (destination / "processes.json").write_text(
                    json.dumps(processes, indent=2), encoding="utf-8")
            self.temp.cleanup()

    def launch(self, name: str, hook: str = "none", drop: str = "none"):
        if name == "COORD":
            args = ["coordinator", "--hook", hook, "--drop-decision", drop]
            port = self.coord_port
        else:
            args = ["participant", "--name", name, "--hook", hook]
            port = self.ports[name]
        log = (self.wal / f"{name}.process.log").open("ab")
        proc = subprocess.Popen(self.base + args, stdout=log, stderr=subprocess.STDOUT)
        log.close()
        self.processes[name] = proc
        self.history.append((name, hook, drop, proc))
        self.wait_until(lambda: rpc(port, {"action": "PING"}, 0.1).get("ok"), f"{name} listen")
        return proc

    def nodes(self, hooks=None, coord_hook="none", drop="none", missing=()):
        hooks = hooks or {}
        for name in NAMES:
            if name not in missing:
                self.launch(name, hooks.get(name, "none"))
        self.launch("COORD", coord_hook, drop)

    def stop(self, name: str, kill: bool = True):
        proc = self.processes[name]
        if proc.poll() is None:
            proc.kill() if kill else proc.terminate()
        proc.wait(timeout=3)

    def restart(self, name: str, hook="none", drop="none"):
        self.stop(name)
        return self.launch(name, hook, drop)

    def wait_until(self, predicate, label: str, timeout=12):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                if predicate():
                    return
            except (OSError, ValueError, ConnectionError) as exc:
                last = exc
            time.sleep(0.02)
        self.fail(f"timed out waiting for {label}; last={last}")

    def event(self, node: str, tx: str, event: str):
        return any(r.get("tx") == tx and r.get("event") == event for r in read_wal(self.wal, node))

    def wait_event(self, node: str, tx: str, event: str):
        self.wait_until(lambda: self.event(node, tx, event), f"{node} {tx} {event}")

    def start(self, tx="T1"):
        return rpc(self.coord_port, {"action": "START_2PC", "tx": tx}, 5)

    def replay(self, tx="T1"):
        return rpc(self.coord_port, {"action": "REPLAY", "tx": tx}, 5)

    def decision(self, tx="T1"):
        return rpc(self.coord_port, {"action": "QUERY_DECISION", "tx": tx}, 3)["decision"]

    def state(self, name, tx="T1"):
        return rpc(self.ports[name], {"action": "STATUS"}, 3)["states"].get(tx)

    def assert_final(self, tx, decision):
        self.assertEqual(self.decision(tx), decision)
        self.wait_until(lambda: all(self.event(n, tx, decision) for n in NAMES), f"all {decision}")
        self.wait_until(lambda: all(self.event(n, tx, "ACK") for n in NAMES), f"all participant ACKs", timeout=8)
        self.wait_until(lambda: all(any(r.get("tx") == tx and r.get("event") == "ACK_RECEIVED"
                                        and r.get("target") == n for r in read_wal(self.wal, "COORD"))
                                    for n in NAMES), f"coordinator ACKs from all participants", timeout=8)
        self.assert_consistent()

    def assert_consistent(self):
        outcomes = {}
        for node in ("COORD", *NAMES):
            for row in read_wal(self.wal, node):
                tx, event = row["tx"], row["event"]
                if event in FINAL:
                    outcomes.setdefault(tx, set()).add(event)
                if node != "COORD" and event == "ACK":
                    self.assertTrue(self.event(node, tx, row["decision"]))
        for tx, values in outcomes.items():
            self.assertLessEqual(len(values), 1, f"contradictory outcome for {tx}")

    def test_01_all_commit(self):
        self.nodes()
        self.assertEqual(self.start()["decision"], "GLOBAL_COMMIT")
        self.assert_final("T1", "GLOBAL_COMMIT")

    def test_02_one_abort_vote(self):
        self.nodes({"P2": "vote_abort"})
        self.assertEqual(self.start()["decision"], "GLOBAL_ABORT")
        self.assert_final("T1", "GLOBAL_ABORT")

    def test_03_crash_before_vote(self):
        self.nodes({"P2": "before_vote"})
        self.assertEqual(self.start()["decision"], "GLOBAL_ABORT")
        self.wait_event("P2", "T1", "INIT")
        self.assertFalse(self.event("P2", "T1", "VOTE_COMMIT"))
        self.restart("P2")
        self.wait_event("P2", "T1", "LOCAL_ABORT")
        self.replay()
        self.assert_final("T1", "GLOBAL_ABORT")

    def test_04_crash_after_vote_log(self):
        self.nodes({"P2": "after_vote_log"})
        self.assertEqual(self.start()["decision"], "GLOBAL_ABORT")
        self.wait_event("P2", "T1", "VOTE_COMMIT")
        self.restart("P2")
        self.assert_final("T1", "GLOBAL_ABORT")

    def test_04b_crash_after_vote_send(self):
        self.nodes({"P2": "after_vote_send"})
        result = self.start()
        self.assertEqual(result["votes"]["P2"], "VOTE_COMMIT")
        self.assertEqual(self.processes["P2"].wait(timeout=5), 70)
        self.assertFalse(result["acks"]["P2"])
        self.assertFalse(self.event("P2", "T1", "GLOBAL_COMMIT"))
        self.wait_event("P2", "T1", "VOTE_COMMIT")
        self.restart("P2")
        self.replay()
        self.assert_final("T1", "GLOBAL_COMMIT")

    def crash_coordinator(self, hook, durable):
        self.nodes(coord_hook=hook)
        with self.assertRaises((OSError, ConnectionError)):
            self.start()
        self.processes["COORD"].wait(timeout=3)
        self.assertEqual(self.event("COORD", "T1", "GLOBAL_COMMIT"), durable == "GLOBAL_COMMIT")
        self.restart("COORD")
        self.assert_final("T1", durable)

    def test_05_coordinator_crash_after_start(self):
        self.crash_coordinator("after_start", "GLOBAL_ABORT")

    def test_06_coordinator_crash_after_requests(self):
        self.crash_coordinator("after_vote_requests", "GLOBAL_ABORT")

    def test_07_coordinator_crash_after_votes(self):
        self.crash_coordinator("after_votes", "GLOBAL_ABORT")

    def test_08_coordinator_crash_after_commit_log(self):
        self.crash_coordinator("after_decision_log", "GLOBAL_COMMIT")

    def test_09_coordinator_crash_after_abort_log(self):
        self.nodes({"P2": "vote_abort"}, coord_hook="after_decision_log")
        with self.assertRaises((OSError, ConnectionError)):
            self.start()
        self.processes["COORD"].wait(timeout=3)
        self.wait_event("COORD", "T1", "GLOBAL_ABORT")
        self.restart("COORD")
        self.assert_final("T1", "GLOBAL_ABORT")

    def test_10_participant_crash_before_decision_log(self):
        self.nodes({"P2": "before_decision_log"})
        self.assertEqual(self.start()["decision"], "GLOBAL_COMMIT")
        self.assertEqual(self.processes["P2"].wait(timeout=5), 70)
        self.assertFalse(self.event("P2", "T1", "GLOBAL_COMMIT"))
        self.restart("P2")
        self.assert_final("T1", "GLOBAL_COMMIT")

    def test_11_participant_crash_after_decision_log(self):
        self.nodes({"P2": "after_decision_log"})
        self.assertEqual(self.start()["decision"], "GLOBAL_COMMIT")
        self.assertEqual(self.processes["P2"].wait(timeout=5), 70)
        self.wait_event("P2", "T1", "GLOBAL_COMMIT")
        self.restart("P2")
        self.replay()
        self.assert_final("T1", "GLOBAL_COMMIT")
        self.assertTrue(self.event("P2", "T1", "ACK"))

    def test_12_participant_crash_after_ack(self):
        self.nodes({"P2": "after_ack_send"})
        self.assertEqual(self.start()["decision"], "GLOBAL_COMMIT")
        self.processes["P2"].wait(timeout=3)
        self.restart("P2")
        self.assert_final("T1", "GLOBAL_COMMIT")

    def lost_decision(self, target):
        self.nodes(drop=target)
        result = self.start()
        self.assertEqual(result["decision"], "GLOBAL_COMMIT")
        self.assertFalse(result["acks"][target])  # READY may query before the next assertion.
        self.restart("COORD")
        self.assert_final("T1", "GLOBAL_COMMIT")

    def test_13_lost_decision_P1(self):
        self.lost_decision("P1")

    def test_13_lost_decision_P2(self):
        self.lost_decision("P2")

    def test_13_lost_decision_P3(self):
        self.lost_decision("P3")

    def test_14_lost_ack(self):
        self.nodes({"P2": "drop_ack"})
        result = self.start()
        self.assertEqual(result["decision"], "GLOBAL_COMMIT")
        self.assertFalse(result["acks"]["P2"])
        self.restart("P2")
        self.replay()
        self.assert_final("T1", "GLOBAL_COMMIT")

    def test_15_unresponsive_participant_timeout(self):
        self.nodes({"P2": "drop_vote"})
        self.assertEqual(self.start()["decision"], "GLOBAL_ABORT")
        self.assert_final("T1", "GLOBAL_ABORT")

    def test_16_ready_restart_blocks_until_decision(self):
        self.nodes(coord_hook="after_votes")
        with self.assertRaises((OSError, ConnectionError)):
            self.start()
        self.processes["COORD"].wait(timeout=3)
        self.restart("P2")
        self.assertEqual(self.state("P2"), "READY")
        self.restart("COORD")
        self.assert_final("T1", "GLOBAL_ABORT")

    def test_17_final_state_restart(self):
        self.nodes()
        self.start()
        self.restart("P2")
        self.assertEqual(self.state("P2"), "GLOBAL_COMMIT")
        self.assert_final("T1", "GLOBAL_COMMIT")

    def test_18_coordinator_replay_durable_decision(self):
        self.nodes(drop="P2")
        self.start()
        self.restart("COORD")
        self.assert_final("T1", "GLOBAL_COMMIT")

    def test_19_duplicate_vote_request(self):
        self.nodes()
        first = rpc(self.ports["P1"], {"action": "VOTE_REQUEST", "tx": "T1"})
        second = rpc(self.ports["P1"], {"action": "VOTE_REQUEST", "tx": "T1"})
        self.assertEqual(first, second)
        self.assertEqual(sum(r["event"] == "VOTE_COMMIT" for r in read_wal(self.wal, "P1")), 1)
        self.assert_final_after_start()

    def assert_final_after_start(self):
        self.assertEqual(self.start()["decision"], "GLOBAL_COMMIT")
        self.assert_final("T1", "GLOBAL_COMMIT")

    def test_20_duplicate_decision(self):
        self.nodes()
        self.assert_final_after_start()
        self.replay()
        self.replay()
        self.assertEqual(sum(r["event"] == "GLOBAL_COMMIT" and r["tx"] == "T1"
                             for r in read_wal(self.wal, "P2")), 1)

    def test_20b_duplicate_abort(self):
        self.nodes({"P2": "vote_abort"})
        self.assertEqual(self.start()["decision"], "GLOBAL_ABORT")
        self.replay()
        self.replay()
        self.assert_final("T1", "GLOBAL_ABORT")
        self.assertEqual(sum(r["event"] == "GLOBAL_ABORT" and r["tx"] == "T1"
                             for r in read_wal(self.wal, "P2")), 1)

    def test_21_decision_after_completion(self):
        self.nodes()
        self.assert_final_after_start()
        reply = rpc(self.ports["P2"], {"action": "GLOBAL_ABORT", "tx": "T1"})
        self.assertIn("error", reply)
        self.assertEqual(self.state("P2"), "GLOBAL_COMMIT")

    def test_22_temporary_disconnection(self):
        self.nodes(missing=("P2",))
        self.assertEqual(self.start()["decision"], "GLOBAL_ABORT")
        self.launch("P2")
        self.assert_final("T1", "GLOBAL_ABORT")

    def test_23_malformed_response(self):
        self.nodes({"P2": "malformed_vote"})
        self.assertEqual(self.start()["decision"], "GLOBAL_ABORT")
        self.assert_final("T1", "GLOBAL_ABORT")

    def test_23b_partial_response(self):
        self.nodes({"P2": "partial_vote"})
        self.assertEqual(self.start()["decision"], "GLOBAL_ABORT")
        self.assert_final("T1", "GLOBAL_ABORT")

    def test_24_only_some_ready(self):
        self.nodes(missing=("P3",))
        self.assertEqual(self.start()["decision"], "GLOBAL_ABORT")
        self.assertEqual(self.state("P1"), "GLOBAL_ABORT")
        self.assertEqual(self.state("P2"), "GLOBAL_ABORT")
        self.launch("P3")
        self.assert_final("T1", "GLOBAL_ABORT")

    def test_multiple_transaction_ids(self):
        self.nodes()
        for tx in ("A", "B", "C"):
            self.assertEqual(self.start(tx)["decision"], "GLOBAL_COMMIT")
            self.assert_final(tx, "GLOBAL_COMMIT")
        self.assertEqual(len({r["tx"] for r in read_wal(self.wal, "COORD") if r["event"] == "START_2PC"}), 3)


    def test_slide_54_abort_and_reboot(self):
        self.nodes({"P3": "vote_abort"})
        result = self.start("101")
        self.assertEqual(result["votes"], {"P1": "VOTE_COMMIT", "P2": "VOTE_COMMIT",
                                           "P3": "VOTE_ABORT"})
        self.assert_final("101", "GLOBAL_ABORT")
        for name in NAMES:
            self.restart(name)
            snapshot = rpc(self.ports[name], {"action": "STATUS"})
            self.assertEqual(snapshot["states"]["101"], "GLOBAL_ABORT")
            self.assertEqual(snapshot["value"], 0)

    def test_slide_33_two_crashes_and_blocking(self):
        self.nodes({"P2": "after_vote_send"}, coord_hook="after_votes")
        with self.assertRaises(OSError):
            self.start()
        for name in ("P2", "COORD"):
            self.assertEqual(self.processes[name].wait(timeout=5), 70)
        for name in NAMES:
            self.assertTrue(self.event(name, "T1", "VOTE_COMMIT"))
        self.assertFalse(self.event("COORD", "T1", "GLOBAL_COMMIT"))
        self.assertFalse(self.event("COORD", "T1", "GLOBAL_ABORT"))
        self.restart("P2")
        time.sleep(1.2)
        for name in NAMES:
            self.assertEqual(self.state(name), "READY")
        self.restart("COORD")
        self.assert_final("T1", "GLOBAL_ABORT")


if __name__ == "__main__":
    unittest.main()
