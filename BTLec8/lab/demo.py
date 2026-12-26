"""Reproduce slide 38 and check real periodic gossip in a separate TCP cluster."""
import argparse
import json
from pathlib import Path
import tempfile
import time

from config import IDS
from launcher import Cluster, ROOT

KEY = "user1"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def observe(cluster, name, result):
    """Snapshot the selected key and live counters via the coordinator socket."""
    status = cluster.request({"op": "status"})
    states = status["states"]
    require(all("pid" in s for s in states.values()), f"Missing replica during {name}")
    snapshot = {rid: {"record": s["records"].get(KEY), "gossip": s["gossip"],
                      "pid": s["pid"]} for rid, s in states.items()}
    result["observations"][name] = snapshot
    return snapshot


def controlled(c, result, log):
    """Freeze periodic rounds to observe the individual steps in the lecture."""
    write = result["write"] = c.request(dict(op="write", key=KEY, value="Bob"))
    require(write["committed"] and write["acks"] == ["S1", "S2", "S3"], "Missing write quorum")
    require(write["record"]["version_number"] == 1, "Unexpected initial version")
    log("CLIENT", f"Write {KEY}=Bob v1, ACKs={write['acks']}, {write['outcome']}")
    initial = observe(c, "after_write", result)
    require([s["record"] for s in initial.values()] == [write["record"]]*3+[None]*2,
            "Expected S4 and S5 to have no version")
    log("SYSTEM", "S4 and S5 still missing user1 (v0)")
    targets = ["S4", "S5", "S1"]
    read = result["read"] = c.request(dict(op="read", key=KEY, targets=targets))
    require(read["record"] == write["record"] and read["success"], "Wrong read winner")
    votes = [v["version_number"] if v else 0 for v in read["responses"].values()]
    log("READ", f"{targets} versions {votes} -> {read['record']['value']}")
    for phase in ("put", "delete"):
        if phase == "delete":
            deletion = result["delete"] = c.request(dict(op="delete", key=KEY))
            marker = deletion["record"]
            require(deletion["committed"] and marker["version_number"] == 2 and
                    marker["is_tombstone"] and marker["value"] is None, "Invalid DELETE")
            log("DELETE", f"Tombstone v2, ACKs={deletion['acks']}")
            mixed = result["mixed_read"] = c.request(dict(op="read", key=KEY, targets=targets))
            require(mixed["responses"]["S4"] == mixed["responses"]["S5"] == write["record"] and
                    mixed["record"] == marker and mixed["status"] == "DELETED", "Stale value revived")
            log("READ", "S4 and S5 have Bob v1, S1 has a tombstone v2 -> DELETED")
        for peer in ("S4", "S5"):
            transfer = c.node("S3", dict(op="gossip", peer=peer, mode="push-pull"))
            result[f"{phase}_S3_{peer}"] = transfer
            require(transfer["missing_push"] == [KEY] and transfer["sent"] == 1, "Missing transfer")
            log("GOSSIP", f"S3 <-> {peer}, push-pull: {transfer}")
        states = observe(c, f"after_{phase}_gossip", result)
        expected = result["write" if phase == "put" else "delete"]["record"]
        require(all(v["record"] == expected for v in states.values()), "Replicas disagree")
        log("SYSTEM", f"5/5 replicas now agree on v{expected['version_number']}")
    old = result["delayed_put"] = c.node("S5", dict(op="write", record=write["record"]))
    require(not old["ack"] and old["status"] == "stale", "Old value accepted")
    after = result["after_delete"] = c.request(dict(op="read", key=KEY, targets=targets))
    require(after["status"] == "DELETED" and after["record"] == result["delete"]["record"],
            "Read after late replay failed")
    log("TOMBSTONE", f"Delayed Bob v1 on S5 rejected as {old['status']}, read -> {after['status']}")
    for rid in ("S3", "S4", "S5"):
        c.stop_node(rid)
    failed = result["failed_write"] = c.request(dict(op="write", key="other", value="partial"))
    unavailable = result["failed_read"] = c.request(dict(op="read", key=KEY))
    require(not failed["committed"] and failed["outcome"] == "INDETERMINATE"
            and len(failed["acks"]) == 2 and unavailable["status"] == "QUORUM_UNAVAILABLE",
            "Unexpected success without a quorum")
    log("FAILURE", f"S3-S5 stopped. Write: {failed['outcome']} ({len(failed['acks'])}/3 ACKs). "
                   f"Read: {unavailable['status']}")


def periodic(c, result, log):
    """Only write, delete and inspect state. All exchanges originate in replica threads."""
    require(c.config.gossip_enabled and c.config.gossip_interval == 2.0, "Expected default gossip")
    for op in ("write", "delete"):
        baseline = observe(c, f"before_{op}", result)
        request = dict(op=op, key=KEY)
        if op == "write":
            request["value"] = "Bob"
        response = result[op] = c.request(request)
        require(response["committed"], "Quorum failed")
        log("CLIENT", f"{op.upper()} {KEY} v{response['record']['version_number']}, ACKs={response['acks']}")
        deadline = time.monotonic() + 25
        while True:
            states = observe(c, f"after_{op}", result)
            synced = all(s["record"] == response["record"] for s in states.values())
            rounds = {n: states[n]["gossip"]["successes"] - baseline[n]["gossip"]["successes"]
                      for n in IDS}
            if synced and min(rounds.values()) >= 1:
                break
            require(time.monotonic() < deadline, f"Timed out waiting for periodic {op}")
            time.sleep(0.15)
        result[f"{op}_rounds"] = rounds
        log("PERIODIC", f"5/5 replicas agree. Successful rounds initiated by each node: {rounds}")
    read = result["after_delete"] = c.request(dict(op="read", key=KEY))
    require(read["status"] == "DELETED", "Periodic delete not visible")
    log("READ", f"{KEY} -> {read['status']}")


def execute(name, output):
    events = []
    result = {"case": name, "events": events, "observations": {}}

    def log(actor, message):
        line = f"[{actor}] {message}"
        events.append(line)
        print(line, flush=True)

    with tempfile.TemporaryDirectory(prefix="int1405_quorum_") as tmp:
        with Cluster(run_dir=Path(tmp)/"cluster", gossip_enabled=name=="periodic") as c:
            cfg = c.config
            pids = {n: c.node(n, {"op": "ping"})["pid"] for n in IDS}
            require(len(set(pids.values())) == 5, "Need five different replica PIDs")
            result.update(pids=pids, coordinator_pid=c.processes["COORDINATOR"].pid,
                          endpoints=cfg.endpoints, nr=cfg.nr, nw=cfg.nw, rules=cfg.rules,
                          periodic=cfg.gossip_enabled, interval=cfg.gossip_interval)
            log("SYSTEM", f"{name}: replica PIDs {pids}, NR={cfg.nr}, NW={cfg.nw}, periodic={cfg.gossip_enabled}")
            (controlled if name == "slide38" else periodic)(c, result, log)
        result["exit_codes"] = {n:p.poll() for n,p in c.processes.items()}
        require(all(code == 0 for code in result["exit_codes"].values()), "Abnormal exit")
        log("SYSTEM", "All five replica processes and the coordinator exited normally")
        output.mkdir(parents=True, exist_ok=True)
        if name == "periodic":
            with (output/"periodic_peers.log").open("w", encoding="utf8") as stream:
                for n in IDS:
                    trace = next(c.run_dir.glob(f"{n}_*.log"))
                    stream.write(trace.read_text(encoding="utf8"))
    (output/f"{name}.json").write_text(json.dumps(result, indent=2), encoding="utf8")
    (output/f"{name}.log").write_text("\n".join(events)+"\n", encoding="utf8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=["slide38", "periodic", "all"], default="all")
    parser.add_argument("--output", type=Path, default=ROOT/"run")
    args = parser.parse_args()
    for name in (("slide38", "periodic") if args.case == "all" else (args.case,)):
        execute(name, args.output)


if __name__ == "__main__":
    main()
