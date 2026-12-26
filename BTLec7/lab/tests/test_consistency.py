"""Unit and integration cases for every required rubric behavior."""
import random
import time
import unittest
from dataclasses import replace
from models.vector_clock import VectorClock as V
from models.write_set import WriteSet
from services.replica import DependencyError
from services.network import Network, NetworkError
from services.synchronizer import SynchronizationError
from proxy.session_proxy import ConsistencyViolation, SessionProxy
from simulation.scenarios import build_system


def case(test_id, objective, inputs, expected):
    def decorate(fn):
        fn.spec = dict(id=test_id, objective=objective, input=inputs, expected=expected)
        return fn
    return decorate


class ConsistencyTests(unittest.TestCase):
    def setUp(self):
        self.p, self.rs, self.net, self.sync, self.trace = build_system(delay=0, echo=False)
        self.actual = {}

    def observed(self, **values):
        self.actual.update(values)

    @case("T01", "Vector initialization", "V()", "(0,0,0), immutable")
    def test_01_initialization(self):
        v = V()
        self.assertEqual(v.values, (0, 0, 0))
        self.assertEqual(v.increment(0).values, (1, 0, 0))
        self.assertEqual(v.values, (0, 0, 0))
        self.observed(initial=v.values, incremented=v.increment(0).values)

    @case("T02", "Componentwise comparison", "(4,1) vs (4,2); (5,3) vs (4,2)", "S1 false; S2 true; equality true")
    def test_02_comparison(self):
        a, b = V((4, 1)), V((5, 3))
        result = [a.dominates(V((4, 2))), b.dominates(V((4, 2))), b.dominates(b)]
        self.assertEqual(result, [False, True, True])
        self.observed(dominance=result)

    @case("T03", "Causal relation", "(2,0,1) -> (3,1,1)", "precedes true, reverse false")
    def test_03_causality(self):
        a, b = V((2, 0, 1)), V((3, 1, 1))
        self.assertTrue(a.precedes(b))
        self.assertFalse(b.precedes(a))
        self.observed(forward=a.precedes(b), reverse=b.precedes(a))

    @case("T04", "Concurrent events", "(2,0,1), (2,2,0)", "concurrent true; neither dominates")
    def test_04_concurrent(self):
        a, b = V((2, 0, 1)), V((2, 2, 0))
        self.assertTrue(a.concurrent(b))
        self.assertFalse(a.dominates(b))
        self.assertFalse(b.dominates(a))
        self.observed(concurrent=a.concurrent(b))

    @case("T05", "V_read updates after success", "external write S1; client reads S1", "V_read=(1,0,0); V_write=zero")
    def test_05_v_read(self):
        self.rs["S1"].create_write("B", "x", "a")
        self.p.read("S1", "x")
        self.assertEqual(self.p.session.v_read, V((1, 0, 0)))
        self.assertEqual(self.p.session.v_write, V())
        self.observed(v_read=self.p.session.v_read.values, v_write=self.p.session.v_write.values)

    @case("T06", "V_write updates after ACK", "write S1", "V_write=(1,0,0); V_read remains zero")
    def test_06_v_write(self):
        self.p.write("S1", "x", "a")
        self.assertEqual(self.p.session.v_write, V((1, 0, 0)))
        self.assertEqual(self.p.session.v_read, V())
        self.observed(v_write=self.p.session.v_write.values, v_read=self.p.session.v_read.values)

    @case("T07", "MR success without fetching", "read S1 twice after external write", "same value; MR true; zero transfers")
    def test_07_mr_success(self):
        self.rs["S1"].create_write("B", "x", "a")
        self.p.read("S1", "x")
        value = self.p.read("S1", "x")
        self.assertTrue(self.p.validate(self.rs["S1"]).monotonic_reads)
        self.assertEqual(value, "a")
        self.assertEqual(self.net.transfers, [])
        self.observed(value=value, transfers=len(self.net.transfers))

    @case("T08", "MR violation before sync", "external S1 write; read S1 then stale S2, no auto_sync", "MR false; RYW true; exception; no extra read")
    def test_08_mr_violation(self):
        self.rs["S1"].create_write("B", "x", "a")
        self.p.read("S1", "x")
        with self.assertRaises(ConsistencyViolation) as ctx:
            self.p.read("S2", "x", auto_sync=False)
        result = ctx.exception.validation
        self.assertFalse(result.monotonic_reads)
        self.assertTrue(result.read_your_writes)
        self.assertEqual(self.p.read_count, 1)
        self.observed(MR=result.monotonic_reads, RYW=result.read_your_writes, reads=self.p.read_count)

    @case("T09", "RYW immediate success", "client writes then reads S1", "Alice; RYW true; no transfer")
    def test_09_ryw_success(self):
        self.p.write("S1", "name", "Alice")
        value = self.p.read("S1", "name")
        self.assertEqual(value, "Alice")
        self.assertTrue(self.p.validate(self.rs["S1"]).read_your_writes)
        self.assertEqual(self.net.transfers, [])
        self.observed(value=value, RYW=True, transfers=len(self.net.transfers))

    @case("T10", "RYW violation before sync", "client writes S1; reads S2 without sync", "MR true; RYW false; no read")
    def test_10_ryw_violation(self):
        self.p.write("S1", "x", "a")
        with self.assertRaises(ConsistencyViolation) as ctx:
            self.p.read("S2", "x", auto_sync=False)
        result = ctx.exception.validation
        self.assertTrue(result.monotonic_reads)
        self.assertFalse(result.read_your_writes)
        self.assertEqual(self.p.read_count, 0)
        self.observed(MR=result.monotonic_reads, RYW=result.read_your_writes, reads=self.p.read_count)

    @case("T11", "Stale replica detection is relative to session", "write S1; validate S1, S2", "S1 allowed; S2 denied")
    def test_11_stale(self):
        self.p.write("S1", "x", "a")
        good, stale = self.p.validate(self.rs["S1"]), self.p.validate(self.rs["S2"])
        self.assertTrue(good.allowed)
        self.assertFalse(stale.allowed)
        self.observed(S1=good.allowed, S2=stale.allowed)

    @case("T12", "Fetch exact missing prefix", "S1:1 and S1:2; S2 holds S1:1", "only S1:2 transferred")
    def test_12_fetch_missing(self):
        a = self.p.write("S1", "x", "a")
        self.rs["S2"].apply(a)
        self.p.write("S1", "x", "b")
        missing = self.sync.missing_ids(self.rs["S2"], self.p.session.v_write)
        self.assertEqual(missing, ["S1:2"])
        self.p.read("S2", "x")
        self.assertEqual(self.net.transfers, [("S1", "S2", "S1:2")])
        self.observed(missing=missing, transfers=self.net.transfers)

    @case("T13", "Write-set application updates clock and data", "apply S1:1 to S2", "clock=(1,0,0), x=a, write retained")
    def test_13_application(self):
        w = self.p.write("S1", "x", "a")
        changed = self.rs["S2"].apply(w)
        self.assertTrue(changed)
        self.assertEqual(self.rs["S2"].clock, w.timestamp)
        self.assertEqual(self.rs["S2"].data["x"], "a")
        self.observed(changed=changed, state=self.rs["S2"].snapshot())

    @case("T14", "Prevent duplicate application", "apply same S1:1 twice", "second false; one record; clock unchanged")
    def test_14_duplicate(self):
        w = self.p.write("S1", "x", "a")
        r = self.rs["S2"]
        r.apply(w)
        second = r.apply(w)
        self.assertFalse(second)
        self.assertEqual(len(r.applied), 1)
        self.assertEqual(r.clock, V((1, 0, 0)))
        self.observed(second=second, records=len(r.applied), clock=r.clock.values)

    @case("T15", "Replica convergence", "concurrent S1 red/S2 blue; sync all", "all clocks (1,1,0); same blue value")
    def test_15_convergence(self):
        self.rs["S1"].create_write("A", "x", "red")
        self.rs["S2"].create_write("B", "x", "blue")
        for r in self.rs.values():
            self.sync.recover(r, V((1, 1, 0)))
        self.assertEqual({r.data["x"] for r in self.rs.values()}, {"blue"})
        self.assertTrue(all(r.clock == V((1, 1, 0)) for r in self.rs.values()))
        self.observed(states={k: r.snapshot() for k, r in self.rs.items()})

    @case("T16", "Real network delay", "one transfer with delay=0.02s", "elapsed >=0.02s; one actual transfer")
    def test_16_real_delay(self):
        w = self.p.write("S1", "x", "a")
        self.net.delay = 0.02
        start = time.monotonic()
        self.net.transfer(self.rs["S1"], self.rs["S2"], w.write_id)
        elapsed = time.monotonic() - start
        self.assertGreaterEqual(elapsed, 0.02)
        self.assertEqual(len(self.net.transfers), 1)
        self.observed(elapsed_seconds=elapsed, configured_seconds=0.02)

    @case("T17", "Multiple sequential reads", "read S1,S2,S3,S1,S2 after write", "all a; V_read never decreases; five reads")
    def test_17_multiple_reads(self):
        self.p.write("S1", "x", "a")
        history, values = [self.p.session.v_read], []
        for server in ("S1", "S2", "S3", "S1", "S2"):
            values.append(self.p.read(server, "x"))
            history.append(self.p.session.v_read)
        self.assertEqual(values, ["a"] * 5)
        self.assertTrue(all(b.dominates(a) for a, b in zip(history, history[1:])))
        self.observed(values=values, clocks=[v.values for v in history])

    @case("T18", "Multiple sequential writes", "three writes at S1", "IDs S1:1..3, V_write=(3,0,0); V_read zero")
    def test_18_multiple_writes(self):
        writes = [self.p.write("S1", "x", str(i)) for i in range(3)]
        self.assertEqual([w.write_id for w in writes], ["S1:1", "S1:2", "S1:3"])
        self.assertEqual(self.p.session.v_write, V((3, 0, 0)))
        self.assertEqual(self.p.session.v_read, V())
        self.observed(ids=[w.write_id for w in writes], v_write=self.p.session.v_write.values)

    @case("T19", "Client switching on writes", "write S1,S2,S3 then read S1", "causal contexts (1,0,0),(1,1,0),(1,1,1); final c")
    def test_19_switching(self):
        stamps = [self.p.write(s, "x", v).timestamp.values for s, v in zip(self.rs, "abc")]
        self.assertEqual(stamps, [(1, 0, 0), (1, 1, 0), (1, 1, 1)])
        self.assertEqual(self.p.read("S1", "x"), "c")
        self.observed(timestamps=stamps, final=self.rs["S1"].data["x"])

    @case("T20", "RYW recovery and revalidation", "S1 Alice then S2 stale", "S2 returns Alice; both checks true after repair")
    def test_20_ryw_recovery(self):
        self.p.write("S1", "name", "Alice")
        before = self.p.validate(self.rs["S2"])
        value = self.p.read("S2", "name")
        after = self.p.validate(self.rs["S2"])
        self.assertFalse(before.read_your_writes)
        self.assertTrue(after.allowed)
        self.assertEqual(value, "Alice")
        self.assertTrue(any("Re-validation" in x for x in self.trace.events))
        self.observed(before_RYW=before.read_your_writes, after_allowed=after.allowed, value=value)

    @case("T21", "MR-only recovery", "external write S1; read S1 then S3", "MR false before, true after; V_write zero")
    def test_21_mr_recovery(self):
        self.rs["S1"].create_write("B", "x", "a")
        self.p.read("S1", "x")
        before = self.p.validate(self.rs["S3"])
        self.assertFalse(before.monotonic_reads)
        self.assertTrue(before.read_your_writes)
        self.assertEqual(self.p.read("S3", "x"), "a")
        self.assertTrue(self.p.validate(self.rs["S3"]).allowed)
        self.assertEqual(self.p.session.v_write, V())
        self.observed(before_MR=False, after_MR=True, v_write=self.p.session.v_write.values)

    @case("T22", "Dependency rejection", "deliver S1:2 before S1:1", "DependencyError; S2 empty with zero clock")
    def test_22_dependency_gap(self):
        self.p.write("S1", "x", "a")
        second = self.p.write("S1", "x", "b")
        with self.assertRaises(DependencyError):
            self.rs["S2"].apply(second)
        self.assertEqual(self.rs["S2"].clock, V())
        self.assertEqual(self.rs["S2"].applied, {})
        self.observed(error="DependencyError", state=self.rs["S2"].snapshot())

    @case("T23", "Causal cross-origin recovery", "S2 response depends on S1 post; recover S3", "S1:1 applied before S2:1; clock=(1,1,0)")
    def test_23_cross_origin_dependency(self):
        self.p.write("S1", "post", "hello")
        w = self.p.write("S2", "reply", "yes")
        self.sync.recover(self.rs["S3"], w.timestamp)
        self.assertEqual(list(self.rs["S3"].applied), ["S1:1", "S2:1"])
        self.assertEqual(self.rs["S3"].clock, V((1, 1, 0)))
        self.observed(order=list(self.rs["S3"].applied), clock=self.rs["S3"].clock.values)

    @case("T24", "Synchronization failure blocks read", "block S1->S2 after client write", "SynchronizationError; V_read unchanged; zero reads")
    def test_24_partition(self):
        self.p.write("S1", "x", "a")
        before = self.p.session.v_read
        self.net.blocked.add(("S1", "S2"))
        with self.assertRaises(SynchronizationError):
            self.p.read("S2", "x")
        self.assertEqual(self.p.session.v_read, before)
        self.assertEqual(self.p.read_count, 0)
        self.assertEqual(self.rs["S2"].sync_status, "failed")
        self.observed(error="SynchronizationError", reads=self.p.read_count, v_read=self.p.session.v_read.values)

    @case("T25", "Retry after link restoration", "partition, failed read, restore, retry", "read a; sync_status=synced")
    def test_25_retry(self):
        self.p.write("S1", "x", "a")
        self.net.blocked.add(("S1", "S2"))
        with self.assertRaises(SynchronizationError):
            self.p.read("S2", "x")
        self.net.blocked.clear()
        value = self.p.read("S2", "x")
        self.assertEqual(value, "a")
        self.assertEqual(self.rs["S2"].sync_status, "synced")
        self.observed(value=value, status=self.rs["S2"].sync_status)

    @case("T26", "Timeout uses configured bound", "delay=0.2 timeout=0.1; injected sleeper", "wait 0.1, NetworkError, zero transfers")
    def test_26_timeout(self):
        w = self.p.write("S1", "x", "a")
        waits = []
        n = Network(self.trace, delay=0.2, timeout=0.1, sleeper=waits.append)
        with self.assertRaises(NetworkError):
            n.transfer(self.rs["S1"], self.rs["S2"], w.write_id)
        self.assertEqual(waits, [0.1])
        self.assertEqual(n.transfers, [])
        self.observed(wait_calls=waits, transfers=n.transfers, error="NetworkError")

    @case("T27", "Fallback donor", "S1 offline, S3 has S1:1, read S2", "fetch from S3 and return a")
    def test_27_alternative_donor(self):
        w = self.p.write("S1", "x", "a")
        self.rs["S3"].apply(w)
        self.rs["S1"].available = False
        self.assertEqual(self.p.read("S2", "x"), "a")
        self.assertEqual(self.net.transfers, [("S3", "S2", "S1:1")])
        self.observed(transfers=self.net.transfers, value=self.rs["S2"].data["x"])

    @case("T28", "Failed write does not update session", "S1 unavailable; write", "ConnectionError; both vectors zero")
    def test_28_failed_write(self):
        self.rs["S1"].available = False
        with self.assertRaises(ConnectionError):
            self.p.write("S1", "x", "a")
        self.assertEqual(self.p.session.v_write, V())
        self.assertEqual(self.p.session.v_read, V())
        self.observed(v_write=self.p.session.v_write.values, v_read=self.p.session.v_read.values)

    @case("T29", "No donor for required history", "recover S2 to (2,0,0), no writes exist", "SynchronizationError; clock stays zero")
    def test_29_missing_donor(self):
        with self.assertRaises(SynchronizationError):
            self.sync.recover(self.rs["S2"], V((2, 0, 0)))
        self.assertEqual(self.rs["S2"].clock, V())
        self.observed(error="SynchronizationError", clock=self.rs["S2"].clock.values)

    @case("T30", "Invalid vector inputs", "negative, bool component, unequal dimensions", "ValueError for all three")
    def test_30_invalid_vector(self):
        with self.assertRaises(ValueError): V((-1, 0, 0))
        with self.assertRaises(ValueError): V((True, 0, 0))
        with self.assertRaises(ValueError): V().dominates(V((1, 0)))
        self.observed(rejected=3)

    @case("T31", "Equal clocks are not concurrent or strict causal", "V=(1,2,3) compared with itself", "dominates true; precedes/concurrent false")
    def test_31_equality(self):
        a = V((1, 2, 3))
        result = (a.dominates(a), a.precedes(a), a.concurrent(a))
        self.assertEqual(result, (True, False, False))
        self.observed(result=result)

    @case("T32", "Concurrent replica fails dominance validation", "V_read=(1,0,0), S2=(0,1,0)", "MR false even though S2 has a local update")
    def test_32_incomparable_replica(self):
        self.rs["S1"].create_write("B", "x", "a")
        self.p.read("S1", "x")
        self.rs["S2"].create_write("C", "y", "b")
        v = self.p.validate(self.rs["S2"])
        self.assertFalse(v.monotonic_reads)
        self.assertTrue(self.rs["S2"].clock.concurrent(self.p.session.v_read))
        self.observed(MR=v.monotonic_reads, concurrent=True)

    @case("T33", "Tampered duplicate payload rejected", "same write ID, different value", "ValueError; original data preserved")
    def test_33_collision(self):
        w = self.p.write("S1", "x", "a")
        with self.assertRaises(ValueError):
            self.rs["S1"].apply(replace(w, value="tampered"))
        self.assertEqual(self.rs["S1"].data["x"], "a")
        self.observed(value=self.rs["S1"].data["x"], error="ValueError")

    @case("T34", "Malformed timestamp rejected", "timestamp increments non-origin component", "ValueError before application")
    def test_34_malformed_write(self):
        with self.assertRaises(ValueError):
            WriteSet("S1:1", "A", "S1", "x", "a", V((1, 1, 0)), V())
        self.observed(error="ValueError")

    @case("T35", "Read on offline replica does not update history", "S2 offline and zero session", "ConnectionError; zero V_read and read_count")
    def test_35_failed_read(self):
        self.rs["S2"].available = False
        with self.assertRaises(ConnectionError):
            self.p.read("S2", "x")
        self.assertEqual(self.p.session.v_read, V())
        self.assertEqual(self.p.read_count, 0)
        self.observed(v_read=self.p.session.v_read.values, reads=self.p.read_count)

    @case("T36", "Read does not claim client authored external writes", "external writes; successful read", "V_write unchanged at zero")
    def test_36_read_write_separation(self):
        for i in range(2): self.rs["S1"].create_write("B", "x", str(i))
        self.p.read("S1", "x")
        self.assertEqual(self.p.session.v_write, V())
        self.assertEqual(self.p.session.v_read, V((2, 0, 0)))
        self.observed(v_read=self.p.session.v_read.values, v_write=self.p.session.v_write.values)

    @case("T37", "Initial divergence is real", "write only S1, no propagation", "S1 a/(1,0,0); S2/S3 empty/zero")
    def test_37_divergence(self):
        self.p.write("S1", "x", "a")
        self.assertEqual(self.rs["S1"].data["x"], "a")
        self.assertEqual(self.rs["S2"].data, {})
        self.assertEqual(self.rs["S3"].clock, V())
        self.observed(states={k: r.snapshot() for k, r in self.rs.items()})

    @case("T38", "Causal successor wins deterministic conflict rule", "concurrent red/blue; merge then write green", "all replicas green after repair")
    def test_38_causal_winner(self):
        self.rs["S1"].create_write("A", "x", "red")
        self.rs["S2"].create_write("B", "x", "blue")
        self.sync.recover(self.rs["S1"], V((1, 1, 0)))
        w = self.rs["S1"].create_write("A", "x", "green")
        for r in self.rs.values(): self.sync.recover(r, w.timestamp)
        self.assertEqual({r.data["x"] for r in self.rs.values()}, {"green"})
        self.observed(values=[r.data["x"] for r in self.rs.values()], timestamp=w.timestamp.values)

    @case("T39", "Failed routed write repair keeps session unchanged", "write S1 then block S1->S2; write S2", "SynchronizationError; V_write unchanged; no S2 write")
    def test_39_failed_routed_write(self):
        self.p.write("S1", "x", "a")
        before = self.p.session.v_write
        self.net.blocked.add(("S1", "S2"))
        with self.assertRaises(SynchronizationError): self.p.write("S2", "x", "b")
        self.assertEqual(self.p.session.v_write, before)
        self.assertEqual(self.rs["S2"].applied, {})
        self.observed(v_write=self.p.session.v_write.values, S2_records=len(self.rs["S2"].applied))

    @case("T40", "Seeded mixed-history integration", "seed=7; 60 local writes/repairs across replicas", "all 60 unique writes converge, identical data/clocks")
    def test_40_seeded_histories(self):
        rng = random.Random(7)
        goal = V()
        for i in range(60):
            target = self.rs[rng.choice(list(self.rs))]
            if rng.random() < 0.45: self.sync.recover(target, goal)
            w = target.create_write(f"C{i % 4}", f"k{i % 5}", str(i))
            goal = goal.join(w.timestamp)
        for r in self.rs.values(): self.sync.recover(r, goal)
        self.assertEqual(len(self.rs["S1"].applied), 60)
        self.assertTrue(all(r.clock == goal for r in self.rs.values()))
        self.assertEqual(len({tuple(sorted(r.data.items())) for r in self.rs.values()}), 1)
        self.observed(records=60, goal=goal.values, values=self.rs["S1"].data)

    @case("T41", "Inbox refresh from slide 27", "S1 v2: five emails, S2 v1: three",
          "Block v1; fetch S1:2 only; return five; V_write zero")
    def test_41_refresh(self):
        s1, s2 = self.rs["S1"], self.rs["S2"]
        old = s1.create_write("B", "Inbox", "3 emails")
        s2.apply(old)
        s1.create_write("B", "Inbox", "5 emails")
        self.assertEqual(self.p.read("S1", "Inbox"), "5 emails")
        self.assertEqual(s2.data["Inbox"], "3 emails")
        with self.assertRaises(ConsistencyViolation):
            self.p.read("S2", "Inbox", auto_sync=False)
        self.assertEqual(self.p.read_count, 1)
        self.assertEqual(self.p.read("S2", "Inbox"), "5 emails")
        self.assertEqual(self.net.transfers, [("S1", "S2", "S1:2")])
        self.assertEqual(self.p.session.v_write, V())
        self.observed(transfers=self.net.transfers, inbox=s2.data["Inbox"],
                      v_write=self.p.session.v_write.values)

    @case("T42", "Independent sessions", "A writes S1, B reads untouched S2, A reads S2",
          "Only A requires repair; B's session remains at zero")
    def test_42_isolation(self):
        other = SessionProxy("B", self.rs, self.sync, self.trace)
        self.p.write("S1", "name", "Alice")
        self.assertFalse(self.p.validate(self.rs["S2"]).allowed)
        self.assertTrue(other.validate(self.rs["S2"]).allowed)
        self.assertIsNone(other.read("S2", "name"))
        self.assertEqual(self.net.transfers, [])
        self.assertEqual(self.p.read("S2", "name"), "Alice")
        self.assertEqual((other.session.v_read, other.session.v_write), (V(), V()))
        self.observed(a=self.p.session.v_read.values, b=other.session.v_read.values)

    @case("T43", "Both checks fail; one donor is unreachable",
          "A observes S1:1 and S2:1; S3 cannot fetch S2:1 from its only donor",
          "No stale read or session change; retry repairs both origins before reading")
    def test_43_both_guarantees(self):
        self.p.write("S1", "name", "Alice")
        self.rs["S2"].create_write("B", "inbox", "five")
        self.assertEqual(self.p.read("S2", "inbox"), "five")
        before = (self.p.session.v_read, self.p.session.v_write, self.p.read_count)
        self.assertEqual(before, (V((1, 1, 0)), V((1, 0, 0)), 1))
        verdict = self.p.validate(self.rs["S3"])
        self.assertFalse(verdict.monotonic_reads)
        self.assertFalse(verdict.read_your_writes)
        self.net.blocked.add(("S2", "S3"))
        with self.assertRaises(SynchronizationError):
            self.p.read("S3", "name")
        self.assertEqual(before, (self.p.session.v_read, self.p.session.v_write, self.p.read_count))
        self.assertEqual(self.rs["S3"].clock, V())
        self.net.blocked.clear()
        self.assertEqual(self.p.read("S3", "name"), "Alice")
        self.assertEqual(self.rs["S3"].clock, V((1, 1, 0)))
        self.assertTrue(self.p.validate(self.rs["S3"]).allowed)
        self.observed(successful_reads=self.p.read_count, recovered=self.rs["S3"].snapshot())

    @case("T44", "Repair must be revalidated", "Injected recovery returns without applying W1",
          "Reject stale read, keep V_read zero")
    def test_44_incomplete_repair(self):
        from unittest.mock import patch
        self.p.write("S1", "name", "Alice")
        with patch.object(self.sync, "recover", return_value=None) as repair:
            with self.assertRaises(ConsistencyViolation):
                self.p.read("S3", "name")
            repair.assert_called_once_with(self.rs["S3"], V((1, 0, 0)))
        self.assertEqual((self.p.read_count, self.p.session.v_read), (0, V()))
        self.observed(reads=self.p.read_count, v_read=self.p.session.v_read.values)

    @case("T45", "Invalid simulated durations", "NaN, infinity, negative delay, zero timeout",
          "ValueError before any wait")
    def test_45_network_parameters(self):
        values = [(float("nan"), 1), (0, float("inf")), (-1, 1), (0, 0)]
        for delay, timeout in values:
            with self.assertRaises(ValueError):
                Network(self.trace, delay=delay, timeout=timeout)
        self.observed(rejected=len(values))
