"""Run four TCP server processes, inject failures, verify the result and retain WALs."""
from __future__ import annotations

import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

from two_phase_commit import FINAL, HOST, NAMES, read_wal, rpc

CASES = ("abort", "commit", "recovery", "blocking")
TX = "101"


def endpoints() -> dict[str, int]:
    with ExitStack() as stack:
        ports = {}
        for name in (*NAMES, "COORD"):
            sock = stack.enter_context(socket.socket())
            sock.bind((HOST, 0))
            ports[name] = sock.getsockname()[1]
        return ports


def require(ok: bool, message: str) -> None:
    if not ok:
        raise RuntimeError(message)


class Demo:
    def __init__(self, directory: Path, case: str, transcript):
        self.directory = directory
        self.case = case
        self.transcript = transcript
        self.ports = endpoints()
        self.jobs: dict[str, subprocess.Popen] = {}
        self.base = [sys.executable, "-B", str(Path(__file__).with_name("two_phase_commit.py")),
                     "--wal-dir", str(directory), "--coord-port", str(self.ports["COORD"]),
                     "--ports", ",".join(str(self.ports[n]) for n in NAMES)]

    def log(self, message: str) -> None:
        self.transcript.write(f"[SYSTEM] {message}\n".encode("utf-8"))

    def launch(self, name: str, hook: str = "none") -> None:
        args = ["coordinator"] if name == "COORD" else ["participant", "--name", name]
        old = self.jobs.get(name)
        require(old is None or old.poll() is not None, f"{name} still running")
        proc = subprocess.Popen(self.base + args + ["--hook", hook],
                                stdout=self.transcript, stderr=subprocess.STDOUT)
        self.jobs[name] = proc
        self.log(f"{'Reboot' if old else 'Start'} {name} pid={proc.pid} port={self.ports[name]} hook={hook}")

    def wait_online(self, name: str) -> None:
        end = time.monotonic() + 15
        while time.monotonic() < end:
            require(self.jobs[name].poll() is None, f"{name} stopped during boot")
            try:
                reply = rpc(self.ports[name], {"action": "PING"}, 0.25)
                if reply.get("node") == name:
                    return
            except OSError:
                time.sleep(0.04)
        raise TimeoutError(f"{name} failed to start")

    def snapshot(self) -> dict[str, dict]:
        return {n: rpc(self.ports[n], {"action": "STATUS"}, 3) for n in NAMES}

    def check_crash(self, name: str) -> None:
        code = self.jobs[name].wait(timeout=8)
        require(code == 70, f"unexpected exit code {name}: {code}")
        self.log(f"{name} stopped at injection point, exit={code}")

    def reboot(self) -> None:
        self.check_crash("COORD")
        events = [r["event"] for r in read_wal(self.directory, "COORD")]
        if self.case == "blocking":
            self.check_crash("P2")
            require("START_2PC" in events and FINAL.isdisjoint(events), "expected WAIT")
            self.launch("P2")
            self.wait_online("P2")
            time.sleep(1.1)
            states = self.snapshot()
            require(all(s["states"].get(TX) == "READY" and s["value"] == 0
                        for s in states.values()), f"unexpected state: {states}")
            self.log("COORD unavailable | P1=P2=P3=READY | value=0 | no local decision")
        else:
            require(events.count("GLOBAL_COMMIT") == 1, "expected a durable commit")
        self.launch("COORD")
        self.wait_online("COORD")

    def verify(self) -> None:
        target = "GLOBAL_ABORT" if self.case in ("abort", "blocking") else "GLOBAL_COMMIT"
        expected_value = int(target == "GLOBAL_COMMIT")
        end = time.monotonic() + 12
        while True:
            status = rpc(self.ports["COORD"], {"action": "STATUS"}, 3)
            acks = set(status["acks"].get(TX, []))
            if acks == set(NAMES) and status["decisions"].get(TX) == target:
                break
            if time.monotonic() > end:
                raise TimeoutError(f"missing ACK from {set(NAMES) - acks}")
            time.sleep(0.05)

        snapshots = self.snapshot()
        for name in ("COORD", *NAMES):
            wal = read_wal(self.directory, name)
            events = [r["event"] for r in wal if r["tx"] == TX]
            require([e for e in events if e in FINAL] == [target], f"{name}: conflicting outcome")
            if name == "COORD":
                require({r["target"] for r in wal if r["event"] == "ACK_RECEIVED"} == acks,
                        "missing ACK in coordinator WAL")
                require(events[0] == "START_2PC" and events.count("VOTE_REQUEST") == 3
                        and events.index(target) < events.index("ACK_RECEIVED"), "coordinator WAL order")
                continue
            vote = "VOTE_ABORT" if self.case == "abort" and name == "P3" else "VOTE_COMMIT"
            require(events[:3] == ["INIT", vote, target] and "ACK" in events[3:],
                    f"{name}: invalid WAL order {events}")
            actual = snapshots[name]
            require(actual["states"].get(TX) == target and actual["value"] == expected_value,
                    f"{name}: unexpected application state {actual}")
        self.log(f"PASS | Tx {TX} | {target} | ACK=3/3 | values={[snapshots[n]['value'] for n in NAMES]}")
        summary = {"case": self.case, "tx": TX, "decision": target, "acks": sorted(acks),
                   "participants": snapshots}
        (self.directory / "result.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")

    def run(self) -> None:
        self.log(f"case={self.case} | Tx {TX} | TCP {HOST}")
        for name in NAMES:
            hook = "none"
            if self.case == "abort" and name == "P3":
                hook = "vote_abort"
            if self.case == "blocking" and name == "P2":
                hook = "after_vote_send"
            self.launch(name, hook)
        self.launch("COORD", {"blocking": "after_votes",
                              "recovery": "after_decision_log"}.get(self.case, "none"))
        for name in self.jobs:
            self.wait_online(name)
        try:
            reply = rpc(self.ports["COORD"], {"action": "START_2PC", "tx": TX}, 10)
        except OSError:
            if self.case not in ("blocking", "recovery"):
                raise
            self.reboot()
        else:
            require(self.case in ("abort", "commit") and "decision" in reply, f"unexpected reply {reply}")
        self.verify()

    def close(self) -> None:
        for proc in self.jobs.values():
            if proc.poll() is None:
                proc.terminate()
        for proc in self.jobs.values():
            try:
                proc.wait(timeout=4)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=4)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=CASES, default="abort")
    parser.add_argument("--output", type=Path, help="new directory for this case only")
    args = parser.parse_args()
    directory = args.output
    if directory is None:
        parent = Path(__file__).resolve().parent / "runs"
        parent.mkdir(exist_ok=True)
        directory = Path(tempfile.mkdtemp(prefix=args.case + "_", dir=parent))
    else:
        directory.mkdir(parents=True, exist_ok=False)
    path = directory / "trace.log"
    try:
        with path.open("wb", buffering=0) as out:
            demo = Demo(directory, args.case, out)
            try:
                demo.run()
            except Exception as exc:
                demo.log(f"FAIL | {exc}")
                raise
            finally:
                demo.close()
    finally:
        print(path.read_text(encoding="utf-8", errors="replace"), end="")
        print(f"Evidence: {directory.resolve()}")


if __name__ == "__main__":
    main()
