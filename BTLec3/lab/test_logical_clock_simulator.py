"""Run from lab/ with python -B -m unittest discover -s . -v."""

from collections import deque
from pathlib import Path
from queue import Queue
import subprocess
import sys
import tempfile
import unittest

from logical_clock_simulator import (
    Clock, Event, N, Stamp, Worker, format_event, simulate,
    summary, vector_leq, vectors_are_concurrent,
)


class VectorTests(unittest.TestCase):
    def test_slide_51_precedence(self):
        a, b = (2, 1, 3), (3, 1, 4)
        self.assertTrue(vector_leq(a, b))
        self.assertFalse(vector_leq(b, a))
        self.assertFalse(vectors_are_concurrent(a, b))
        self.assertFalse(vectors_are_concurrent(b, a))

    def test_slide_51_concurrent_both_ways(self):
        a, c = (2, 1, 3), (2, 2, 2)
        self.assertTrue(vectors_are_concurrent(a, c))
        self.assertTrue(vectors_are_concurrent(c, a))

    def test_equal_vectors_are_not_concurrent(self):
        v = (1, 2, 3)
        self.assertTrue(vector_leq(v, v))
        self.assertFalse(vectors_are_concurrent(v, v))

    def test_dimensions_cannot_be_truncated(self):
        for other in ((1,), (1, 2), (1, 2, 3, 4)):
            with self.subTest(other=other), self.assertRaises(ValueError):
                vector_leq((1, 2, 3), other)


class ClockTests(unittest.TestCase):
    def test_zero_and_three_private_registers(self):
        clocks = [Clock(i) for i in range(N)]
        self.assertEqual([c.snapshot() for c in clocks], [Stamp(0, (0, 0, 0))] * 3)
        self.assertEqual(clocks[1].tick(), Stamp(1, (0, 1, 0)))
        self.assertEqual(clocks[0].snapshot(), Stamp(0, (0, 0, 0)))
        self.assertEqual(clocks[2].snapshot(), Stamp(0, (0, 0, 0)))

    def test_remote_lamport_larger(self):
        c = Clock(1)
        self.assertEqual(c.receive(Stamp(2, (2, 0, 0))), (Stamp(3, (2, 1, 0)), False))

    def test_local_lamport_larger(self):
        c = Clock(2)
        for _ in range(4):
            c.tick()
        self.assertEqual(c.receive(Stamp(1, (1, 0, 0))), (Stamp(5, (1, 0, 5)), True))

    def test_lamport_tie_increments_once(self):
        c = Clock(0)
        c.tick()
        self.assertEqual(c.receive(Stamp(1, (0, 1, 0))), (Stamp(2, (2, 1, 0)), True))

    def test_componentwise_max_retains_information_from_both_sides(self):
        c = Clock(1)
        c.receive(Stamp(5, (5, 0, 0)))
        after, conflict = c.receive(Stamp(4, (1, 0, 3)))
        self.assertEqual(after, Stamp(7, (5, 2, 3)))
        self.assertTrue(conflict)

    def test_conflict_uses_pre_merge_vector(self):
        c = Clock(2)
        before = c.tick()
        incoming = Stamp(4, (2, 2, 0))
        after, conflict = c.receive(incoming)
        self.assertTrue(conflict)
        self.assertTrue(vector_leq(before.vector, after.vector))
        self.assertTrue(vector_leq(incoming.vector, after.vector))
        self.assertFalse(vectors_are_concurrent(incoming.vector, after.vector))

    def test_send_piggybacks_frozen_stamp(self):
        queues = tuple(Queue() for _ in range(N))
        output = Queue()
        worker = Worker(0, queues, output, 1, 1, 0, False)
        worker.local()
        worker.send(2)
        worker.local()
        msg = queues[2].get_nowait()
        self.assertEqual(msg.stamp, Stamp(2, (2, 0, 0)))
        self.assertEqual(msg.mid, "P0#2")
        self.assertEqual(worker.clock.snapshot(), Stamp(3, (3, 0, 0)))


class IntegrationTests(unittest.TestCase):
    def check_trace(self, trace: list[Event]):
        """Reconstruct both clocks from the actions, without Clock or vector_leq."""
        local = [0] * 3
        vectors = [[0, 0, 0] for _ in range(3)]
        sent = set()
        pending = {(i, j): deque() for i in range(3) for j in range(3) if i != j}
        for e in trace:
            i, msg = e.pid, e.message
            v = vectors[i]
            self.assertEqual(e.before, Stamp(local[i], tuple(v)))
            conflict = False
            if e.kind == "RECV":
                self.assertEqual(msg.target, i)
                channel = pending[msg.sender, i]
                self.assertTrue(channel, "RECV without an earlier matching SEND")
                self.assertEqual(msg, channel.popleft())
                other = msg.stamp.vector
                differences = [v[j] - other[j] for j in range(3)]
                conflict = min(differences) < 0 < max(differences)
                local[i] = max(local[i], msg.stamp.lamport)
                for j in range(3):
                    if v[j] < other[j]:
                        v[j] = other[j]
            local[i] += 1
            v[i] += 1
            self.assertEqual(e.after, Stamp(local[i], tuple(v)))
            self.assertEqual(e.conflict, conflict)
            self.assertEqual("CONFLICT DETECTED" in format_event(e), conflict)
            if e.kind == "SEND":
                self.assertEqual(msg.sender, i)
                self.assertNotEqual(msg.target, i)
                self.assertEqual(msg.stamp, e.after)
                self.assertEqual(msg.mid, e.eid)
                self.assertNotIn(msg.mid, sent)
                sent.add(msg.mid)
                pending[i, msg.target].append(msg)
            elif e.kind == "LOCAL":
                self.assertIsNone(msg)
            else:
                self.assertEqual(e.kind, "RECV")
        self.assertFalse(any(pending.values()), "A message was lost during start or shutdown")
        self.assertEqual({e.pid for e in trace}, {0, 1, 2})

    def test_demo_clocks_and_warning(self):
        trace = simulate(demo=True)
        self.check_trace(trace)
        self.assertEqual([e.after.lamport for e in trace], [1, 2, 3, 1, 4, 5, 6, 7])
        self.assertEqual([e.after.vector for e in trace], [
            (1, 0, 0), (2, 0, 0), (2, 1, 0), (0, 0, 1),
            (2, 2, 0), (2, 2, 2), (2, 2, 3), (2, 3, 3)])
        self.assertEqual([e.eid for e in trace if e.conflict], ["P2#2"])
        self.assertIn("CONFLICT DETECTED with P1! Vector [0, 0, 1] || [2, 2, 0]",
                      format_event(trace[5]))
        self.assertIn("sent=3 | received=3 | conflicts=1", summary(trace))

    def test_random_schedules(self):
        for seed in (1, 9, 42, 2026):
            with self.subTest(seed=seed):
                trace = simulate(20, seed, 0.001)
                self.check_trace(trace)
                self.assertEqual({e.kind for e in trace}, {"LOCAL", "SEND", "RECV"})
                for pid in range(3):
                    kinds = [e.kind for e in trace if e.pid == pid]
                    self.assertGreaterEqual(len(kinds), 20)
                    self.assertTrue(all(k == "RECV" for k in kinds[20:]))

    def test_zero_delay_startup_and_drain(self):
        for seed in range(20):
            with self.subTest(seed=seed):
                self.check_trace(simulate(1, seed, 0))

    def test_stress_1000_steps_per_worker(self):
        trace = simulate(1000, 2026, 0)
        self.assertGreaterEqual(len(trace), 3000)
        self.check_trace(trace)

    def test_cli_log_and_quiet_summary(self):
        script = Path(__file__).with_name("logical_clock_simulator.py")
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "demo.log"
            result = subprocess.run(
                [sys.executable, "-B", str(script), "--demo", "--log", str(log), "--quiet"],
                capture_output=True, text=True, timeout=10, check=True)
            lines = log.read_text(encoding="utf-8").splitlines()
            self.assertEqual(result.stdout.strip(), lines[-1])
            self.assertTrue(lines[1].startswith("[P0] LOCAL EVENT | Lamport: 1 | Vector: [1, 0, 0]"))
            self.assertTrue(lines[2].startswith("[P0] SEND MSG to P1 | Lamport: 2"))
            self.assertTrue(lines[3].startswith("[P1] RECV MSG fr P0 | Lamport: 3"))
            self.assertEqual(sum("CONFLICT DETECTED" in line for line in lines), 1)


if __name__ == "__main__":
    unittest.main()
