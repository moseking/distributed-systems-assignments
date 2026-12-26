"""All demo assertions use the same production objects as the tests."""
from config import REPLICA_IDS, DEFAULT_DELAY_SECONDS
from services.trace import Trace
from services.replica import Replica
from services.network import Network
from services.synchronizer import Synchronizer, SynchronizationError
from proxy.session_proxy import SessionProxy, ConsistencyViolation
from models.vector_clock import VectorClock


def check(condition, message):
    """Keep demo operations and their checks active even with python -O."""
    if not condition:
        raise AssertionError(message)


def build_system(delay=DEFAULT_DELAY_SECONDS, echo=True):
    trace = Trace(echo)
    replicas = {name: Replica(name, trace) for name in REPLICA_IDS}
    network = Network(trace, delay=delay)
    sync = Synchronizer(replicas, network, trace)
    proxy = SessionProxy("Client-A", replicas, sync, trace)
    trace.emit("SYSTEM", "Started: Client-A -> Session Proxy -> S1, S2, S3; clocks=(0, 0, 0)")
    return proxy, replicas, network, sync, trace


def snapshot(proxy, replicas):
    return {"V_read": proxy.session.v_read.values, "V_write": proxy.session.v_write.values,
            "replicas": {k: v.snapshot() for k, v in replicas.items()}}


def scenario_ryw(delay=DEFAULT_DELAY_SECONDS):
    p, rs, net, sync, trace = build_system(delay)
    w = p.write("S1", "Profile Name", "Alice")
    trace.emit("CHECK", f"W1 = {w.write_id}; S2 still at {rs['S2'].clock}")
    check(p.session.v_write == VectorClock((1, 0, 0)), "Wrong ACK clock")
    verdict = p.validate(rs["S2"])
    check(verdict.monotonic_reads and not verdict.read_your_writes, "Expected RYW-only gap")
    check(p.read("S2", "Profile Name") == "Alice", "Missing profile after repair")
    check(net.transfers == [("S1", "S2", w.write_id)] and p.validate(rs["S2"]).allowed,
          "S2 must receive W1 and pass both checks")
    trace.emit("CLIENT", "Read-Your-Writes Guarantee Preserved!")
    return p, rs, trace


def scenario_mr(delay=DEFAULT_DELAY_SECONDS):
    """Slide 27: S1 has five messages, while S2 still holds the three-message inbox."""
    p, rs, net, sync, trace = build_system(delay)
    first = rs["S1"].create_write("Client-B", "Inbox", "3 emails")
    sync.recover(rs["S2"], first.timestamp)
    newest = rs["S1"].create_write("Client-B", "Inbox", "5 emails")
    check(p.read("S1", "Inbox") == "5 emails", "First read should see version 2")
    check(p.session.v_write == VectorClock(), "Client-A issued no writes")
    trace.emit("CHECK", f"Before refresh: S2 stores {rs['S2'].data['Inbox']!r} at {rs['S2'].clock}")
    prior_transfers = len(net.transfers)
    try:
        p.read("S2", "Inbox", auto_sync=False)
    except ConsistencyViolation as error:
        check(not error.validation.monotonic_reads and error.validation.read_your_writes,
              "Expected MR-only gap")
        trace.emit("CHECK", "MR-only violation detected; RYW passes independently")
    else:
        raise AssertionError("Stale read was not blocked")
    check(p.read_count == 1, "Blocked read must not complete")
    check(p.read("S2", "Inbox") == "5 emails", "Inbox regressed after refresh")
    check(net.transfers[prior_transfers:] == [("S1", "S2", newest.write_id)],
          "Only version 2 should be fetched during refresh")
    trace.emit("CLIENT", "Monotonic Reads Guarantee Preserved!")
    return p, rs, trace


def scenario_sessions(delay=DEFAULT_DELAY_SECONDS):
    """Two independent sessions use the same three replicas and network."""
    a, rs, net, sync, trace = build_system(delay)
    b = SessionProxy("Client-B", rs, sync, trace)
    trace.emit("SYSTEM", "Client-A updates the profile on S1")
    a.write("S1", "Profile Name", "Alice")
    trace.emit("SYSTEM", "Client-B updates and reads Inbox on S2")
    b.write("S2", "Inbox", "5 emails")
    check(b.read("S2", "Inbox") == "5 emails", "Client-B cannot read its own update")
    check(not net.transfers, "Client-B inherited another session's history")
    trace.emit("SYSTEM", "Client-A reads Inbox on S2, then the profile on S3")
    check(a.read("S2", "Inbox") == "5 emails", "Client-A cannot read Inbox")
    check(a.session.v_read == VectorClock((1, 1, 0)) and
          a.session.v_write == VectorClock((1, 0, 0)), "Client-A lost session context")
    before = a.validate(rs["S3"])
    check(not before.monotonic_reads and not before.read_your_writes,
          "Both guarantees must fail before S3 catches up")
    check(a.read("S3", "Profile Name") == "Alice", "S3 missed the profile")
    check(rs["S3"].clock == VectorClock((1, 1, 0)) and
          b.session.v_read == b.session.v_write == VectorClock((0, 1, 0)),
          "S3 failed to recover or sessions leaked")
    trace.emit("CHECK", f"Client-B unchanged: V_read={b.session.v_read}, V_write={b.session.v_write}")
    trace.emit("CHECK", "Final session snapshot belongs to Client-A")
    return a, rs, trace


def scenario_failure(delay=DEFAULT_DELAY_SECONDS):
    p, rs, net, sync, trace = build_system(delay)
    p.write("S1", "Profile Name", "Alice")
    net.blocked.add(("S1", "S2"))
    before = p.session.v_read
    try:
        p.read("S2", "Profile Name")
    except SynchronizationError:
        check(p.session.v_read == before and p.read_count == 0, "Failed read changed history")
        trace.emit("CHECK", "Partition: read failed safely; V_read unchanged")
    else:
        raise AssertionError("Partition should prevent this read")
    net.blocked.clear()
    check(p.read("S2", "Profile Name") == "Alice", "Retry failed")
    trace.emit("CHECK", "Link restored; retry and recovery succeeded")
    return p, rs, trace


def scenario_convergence(delay=DEFAULT_DELAY_SECONDS):
    p, rs, net, sync, trace = build_system(delay)
    a = rs["S1"].create_write("A", "color", "red")
    b = rs["S2"].create_write("B", "color", "blue")
    check(a.timestamp.concurrent(b.timestamp), "Writes must be concurrent")
    goal = a.timestamp.join(b.timestamp)
    for r in rs.values():
        sync.recover(r, goal)
    check(all(r.clock == goal and r.data.get("color") == "blue" for r in rs.values()),
          "Mismatch after explicit synchronization")
    trace.emit("CHECK", "All replicas converged after explicit anti-entropy; concurrent conflict rule is deterministic")
    return p, rs, trace
