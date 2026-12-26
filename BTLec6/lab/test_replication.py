"""Run from BTLec6/lab using python -B -m unittest discover -s . -v."""
from decimal import Decimal
from itertools import combinations, permutations
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from demo import balance, barrier_read, respects, sequential
from replication import Cluster, Quorum, Replica, Session, Unavailable, covers, join


class TraceTests(unittest.TestCase):
    def test_slide08_witness(self):
        programs = (("Wa",), ("Wb",), ("Rb", "Ra"), ("Rb", "Ra"))
        order = sequential(programs)
        self.assertEqual(len(order), 6)
        value = None
        seen = [[] for _ in programs]
        for item in order:
            pid, op = item.split(":")
            seen[int(pid[1:]) - 1].append(op)
            if op[0] == "W":
                value = op[1]
            else:
                self.assertEqual(op[1], value)
        self.assertEqual(tuple(map(tuple, seen)), programs)

    def test_slide08_incompatible_orders(self):
        self.assertIsNone(sequential((("Wa",), ("Wb",), ("Rb", "Ra"), ("Ra", "Rb"))))

    def test_slide10_independent_writes(self):
        self.assertTrue(respects((("Wa",), ("Wb",)), ("ab", "ba"), causal=True))

    def test_slide12_causal_vs_fifo(self):
        writers = (("Wa",), ("Ra", "Wb"))
        self.assertTrue(respects(writers, ("ab", "ab"), causal=True))
        self.assertFalse(respects(writers, ("ba", "ab"), causal=True))
        self.assertTrue(respects(writers, ("ba", "ab"), causal=False))

    def test_same_writer_cannot_reverse_fifo(self):
        self.assertFalse(respects((("Wa", "Wb"),), ("ba",), causal=False))

    def test_slide12_balance(self):
        self.assertEqual(balance("DI"), Decimal("132"))
        self.assertEqual(balance("ID"), Decimal("130"))

    def test_slide14_barrier(self):
        self.assertEqual(barrier_read(("S", "R")), "b")
        self.assertEqual(barrier_read(("R", "S")), "a")


class LocalRuleTests(unittest.TestCase):
    def test_vector_dominance_is_componentwise(self):
        self.assertFalse(covers((2, 0), (1, 1)))
        self.assertTrue(covers((2, 2), (1, 2)))
        self.assertEqual(join((1, 3), (2, 0)), (2, 3))

    def test_wrong_vector_size(self):
        for other in [(1,), (2,), (1, 2, 3)]:
            with self.subTest(other=other), self.assertRaises(ValueError):
                covers((1, 2), other)

    def test_repeat_delivery_has_no_effect(self):
        node = Replica(0, 1)
        event = node.write("x", "a")
        self.assertEqual(node.receive(event), [])
        self.assertEqual(node.clock, (1,))

    def test_threshold_limits(self):
        for args in [(0, 1, 1), (5, 6, 1), (5, 1, -1), (5, 2.5, 3)]:
            with self.subTest(args=args), self.assertRaises(ValueError):
                Quorum(*args)

    def test_strict_quorum_inequalities(self):
        self.assertFalse(Quorum(5, 2, 3).valid)  # R + W = N
        self.assertFalse(Quorum(4, 3, 2).valid)  # 2W = N

    def test_slide38_minimum_intersections(self):
        for params, result in [((1, 5), (1, 5)), ((3, 3), (1, 1)), ((2, 2), (0, 0))]:
            self.assertEqual(Quorum(5, *params).intersections(), result)

    def test_exhaustive_gifford_check(self):
        for n in range(1, 8):
            for r in range(1, n + 1):
                for w in range(1, n + 1):
                    q = Quorum(n, r, w)
                    self.assertEqual(q.valid, min(q.intersections()) > 0, (n, r, w))


class IntegrationTests(unittest.TestCase):
    def setUp(self):
        self.group = Cluster()
        self.a, self.b, self.c, self.d, self.e = self.group.nodes
        self.client = Session(self.group)
        self.ids = tuple(range(5))

    def test_monotonic_reads(self):
        self.a.write("x", "v1")
        self.group.sync(self.a, self.b)
        self.a.write("x", "v2")
        self.assertEqual(self.client.read(self.a, "x"), "v2")
        self.assertEqual(self.b.read("x"), "v1")
        self.assertEqual(self.client.read(self.b, "x"), "v2")

    def test_monotonic_writes_and_buffer(self):
        first = self.client.write(self.a, "library", "1")
        second = self.client.write(self.b, "config", "2")
        self.assertEqual(self.c.receive(second), [])
        self.assertIsNone(self.c.read("config"))
        self.assertEqual(self.c.receive(first), [first, second])
        self.assertFalse(self.c.pending)

    def test_read_your_writes_after_move(self):
        self.client.write(self.a, "profile", "changed")
        self.assertIsNone(self.d.read("profile"))
        self.assertEqual(self.client.read(self.d, "profile"), "changed")

    def test_reply_waits_for_original_post(self):
        post = self.a.write("post", "text")
        self.client.read(self.a, "post")
        reply = self.client.write(self.b, "reply", "ok")
        self.e.receive(reply)
        self.assertIsNone(self.e.read("reply"))
        self.assertEqual(self.e.receive(post), [post, reply])

    def test_inaccessible_dependency_does_not_return_stale_value(self):
        self.client.write(self.a, "x", "v2")
        self.a.online = False
        with self.assertRaises(Unavailable):
            self.client.read(self.b, "x")
        with self.assertRaises(Unavailable):
            self.client.write(self.b, "x", "v3")
        self.assertFalse(self.b.history)
        self.a.online = True
        self.assertEqual(self.client.read(self.b, "x"), "v2")

    def test_push_and_pull_are_directional(self):
        self.a.write("x", "v1")
        self.b.write("y", "v2")
        self.assertEqual(self.group.sync(self.a, self.b, "push"), 1)
        self.assertIsNone(self.a.read("y"))
        self.assertEqual(self.group.sync(self.a, self.b, "pull"), 1)
        self.assertEqual(self.a.history, self.b.history)

    def test_reordered_delivery_with_retransmission(self):
        a = self.client.write(self.a, "x", "a")
        b = self.client.write(self.b, "x", "b")
        c = self.client.write(self.c, "x", "c")
        for order in permutations((a, b, c)):
            replica = Replica(3, 5)
            for update in order:
                replica.receive(update)
                replica.receive(update)
            self.assertEqual(list(replica.history.values()), [a, b, c])
            self.assertEqual(replica.read("x"), "c")

    def test_concurrent_writes_converge(self):
        for seed in range(25):
            group = Cluster()
            for node in group.nodes:
                node.write("x", node.name)
            group.gossip(seed)
            self.assertEqual({node.read("x") for node in group.nodes}, {"S5"})
            self.assertTrue(all(n.clock == (1, 1, 1, 1, 1) for n in group.nodes))

    def test_gossip_round_limit(self):
        self.a.write("x", "v1")
        with self.assertRaises(Unavailable):
            self.group.gossip(limit=0)

    def test_delete_survives_offline_replica(self):
        original = self.a.write("x", "old")
        self.group.gossip()
        self.e.online = False
        marker = self.b.write("x", None)
        self.group.gossip()
        self.e.online = True
        self.assertEqual(self.e.read("x"), "old")
        self.group.sync(self.e, self.a, "push")
        self.group.gossip()
        for node in self.group.nodes:
            node.receive(original)
            self.assertIsNone(node.read("x"))
            self.assertEqual(node.latest["x"], marker)

    def test_majority_every_read_pair(self):
        q = Quorum(5, 3, 3)
        for write_set in combinations(self.ids, 3):
            group = Cluster()
            update = q.write(group, write_set, "x", "v1")
            for read_set in combinations(self.ids, 3):
                self.assertEqual(q.read(group, read_set, "x"), update)

    def test_two_failures_then_three(self):
        q = Quorum(5, 3, 3)
        self.a.online = self.d.online = False
        event = q.write(self.group, self.ids, "x", "v1")
        self.assertEqual(q.read(self.group, self.ids, "x"), event)
        self.e.online = False
        with self.assertRaises(Unavailable):
            q.write(self.group, self.ids, "x", "v2")
        with self.assertRaises(Unavailable):
            q.read(self.group, self.ids, "x")
        self.assertEqual(self.b.read("x"), "v1")

    def test_read_one_write_all(self):
        q = Quorum(5, 1, 5)
        event = q.write(self.group, self.ids, "x", "v1")
        for node in self.group.nodes[:4]:
            node.online = False
        self.assertEqual(q.read(self.group, self.ids, "x"), event)
        with self.assertRaises(Unavailable):
            q.write(self.group, self.ids, "x", "v2")

    def test_reject_duplicate_votes(self):
        with self.assertRaises(ValueError):
            Quorum(5, 3, 3).write(self.group, (0, 0, 1), "x", "v1")

    def test_reject_unsafe_configuration(self):
        with self.assertRaises(ValueError):
            Quorum(5, 2, 2).write(self.group, self.ids, "x", "ignored")
        self.assertTrue(all(not n.history for n in self.group.nodes))

    def test_cli_output(self):
        with tempfile.TemporaryDirectory() as folder:
            target = Path(folder) / "example.log"
            cmd = [sys.executable, "-B", str(Path(__file__).with_name("demo.py")),
                   "--case", "all", "--seed", "6", "--log", str(target)]
            result = subprocess.run(cmd, capture_output=True, text=True, timeout=15, check=True)
            self.assertEqual(target.read_text(encoding="utf-8"), result.stdout)
            for item in ("delta=2.00 USD", "pending=1", "tombstones=5/5",
                         "min(RW)=0 min(WW)=0", "S3,S4=v1,v1 (stale)"):
                self.assertIn(item, result.stdout)


if __name__ == "__main__":
    unittest.main()
