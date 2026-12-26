#!/usr/bin/env python3
"""Process-isolated TCP Two-Phase Commit lab (Python standard library only).

Recovery policy: coordinator START_2PC without durable decision becomes
GLOBAL_ABORT. A READY participant never decides on its own.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack
import json
import os
import socket
import threading
import time
from pathlib import Path

HOST = "127.0.0.1"
NAMES = ("P1", "P2", "P3")
FINAL = {"GLOBAL_COMMIT", "GLOBAL_ABORT"}
TIMEOUT = 0.65
WAL_IO_LOCK = threading.RLock()


def trace(node: str, tx: str, text: str) -> None:
    print(f"[{node}] Tx {tx} | {text}", flush=True)


def append_wal(directory: Path, node: str, tx: str, event: str, **fields: object) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{node}.jsonl"
    record = {"node": node, "tx": tx, "event": event, **fields}
    payload = (json.dumps(record, separators=(",", ":")) + "\n").encode("utf-8")
    with WAL_IO_LOCK:
        with path.open("a+b") as stream:
            stream.seek(0, os.SEEK_END)
            length = stream.tell()
            if length:
                stream.seek(length - 1)
                if stream.read(1) != b"\n":
                    stream.seek(0)
                    previous = stream.read().rfind(b"\n")
                    stream.truncate(previous + 1)
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())


def read_wal(directory: Path, node: str) -> list[dict]:
    path = directory / f"{node}.jsonl"
    if not path.exists():
        return []
    data = path.read_bytes()
    lines = data.splitlines(keepends=True)
    rows = []
    for index, line in enumerate(lines):
        if not line.endswith(b"\n"):
            if index == len(lines) - 1:
                break  # A torn final append is not a durable record.
            raise ValueError(f"corrupt WAL: {path}")
        rows.append(json.loads(line))
    return rows


def send(sock: socket.socket, message: dict) -> None:
    sock.sendall((json.dumps(message, separators=(",", ":")) + "\n").encode("utf-8"))


def receive(sock: socket.socket) -> dict:
    data = bytearray()
    while len(data) < 65536:
        char = sock.recv(1)
        if not char:
            raise ConnectionError("connection closed before a complete message")
        if char == b"\n":
            obj = json.loads(data.decode("utf-8"))
            if not isinstance(obj, dict):
                raise ValueError("message must be an object")
            return obj
        data.extend(char)
    raise ValueError("message too large")


def rpc(port: int, message: dict, timeout: float = TIMEOUT) -> dict:
    with socket.create_connection((HOST, port), timeout=timeout) as sock:
        sock.settimeout(timeout)
        send(sock, message)
        return receive(sock)


def txid(message: dict) -> str:
    value = message.get("tx")
    if not isinstance(value, str) or not value or len(value) > 100:
        raise ValueError("invalid transaction ID")
    return value


def crash(hook: str, point: str) -> None:
    if hook == point:
        os._exit(70)  # This executable is a dedicated node process.


class Participant:
    def __init__(self, name: str, directory: Path, coord_port: int, hook: str = "none"):
        self.name, self.directory, self.coord_port, self.hook = name, directory, coord_port, hook
        self.lock = threading.RLock()
        self.states: dict[str, str] = {}
        self.votes: dict[str, str] = {}
        self.probe_after: dict[str, float] = {}
        # A YES vote reserves a local counter. Its +1 is visible only on commit.
        self.value = 0
        for row in read_wal(directory, name):
            tx, event = row["tx"], row["event"]
            if event in ("VOTE_COMMIT", "VOTE_ABORT"):
                if self.states.get(tx) != "INIT":
                    raise ValueError(f"unexpected vote in {name} WAL")
                self.votes[tx] = event
                self.states[tx] = "READY" if event == "VOTE_COMMIT" else "ABORTED"
            elif event in FINAL:
                if self.states.get(tx) in FINAL and self.states[tx] != event:
                    raise ValueError(f"conflicting decisions in {name} WAL")
                if event == "GLOBAL_COMMIT" and self.states.get(tx) != "READY":
                    raise ValueError(f"COMMIT without a prepared vote in {name} WAL")
                self.states[tx] = event
                if event == "GLOBAL_COMMIT":
                    self.value += 1
            elif event == "LOCAL_ABORT":
                self.states[tx] = "ABORTED"
            elif event == "INIT" and tx not in self.states:
                self.states[tx] = "INIT"
        for tx, state in list(self.states.items()):
            trace(name, tx, f"Recover WAL -> {state}, value={self.value}")
            if state == "INIT":
                append_wal(directory, name, tx, "LOCAL_ABORT", reason="restart_without_vote")
                self.states[tx] = "ABORTED"

    def recover_ready(self) -> None:
        with self.lock:
            now = time.monotonic()
            pending = [tx for tx, state in self.states.items()
                       if state == "READY" and self.probe_after.get(tx, 0) <= now]
        for tx in pending:
            try:
                reply = rpc(self.coord_port, {"action": "QUERY_DECISION", "tx": tx})
                decision = reply.get("decision")
                if reply.get("tx") == tx and decision in FINAL:
                    self.decide(tx, decision, recovery=True)
            except (OSError, ValueError, ConnectionError):
                pass  # READY blocks while coordinator is unavailable.

    def vote(self, tx: str) -> dict:
        with self.lock:
            if tx in self.votes:
                return {"vote": self.votes[tx], "tx": tx, "node": self.name}
            if self.states.get(tx) in FINAL or self.states.get(tx) == "ABORTED":
                return {"vote": "VOTE_ABORT", "tx": tx, "node": self.name}
            if tx not in self.states:
                append_wal(self.directory, self.name, tx, "INIT")
                self.states[tx] = "INIT"
            crash(self.hook, "before_vote")
            busy = self.hook == "vote_abort" or "READY" in self.states.values()
            vote = "VOTE_ABORT" if busy else "VOTE_COMMIT"
            details = {"reason": "lock_conflict"} if busy else {"delta": 1}
            append_wal(self.directory, self.name, tx, vote, **details)
            self.votes[tx] = vote
            self.states[tx] = "ABORTED" if vote == "VOTE_ABORT" else "READY"
            if not busy:
                # Give normal phase 2 a chance. Recovered READY records query immediately.
                self.probe_after[tx] = time.monotonic() + TIMEOUT
            reason = "Lock conflict -> " if busy else ""
            trace(self.name, tx, f"{reason}Log {vote} | {self.states[tx]}")
            crash(self.hook, "after_vote_log")
            return {"vote": vote, "tx": tx, "node": self.name}

    def decide(self, tx: str, decision: str, recovery: bool = False) -> dict:
        with self.lock:
            current = self.states.get(tx)
            if current in FINAL and current != decision:
                return {"error": "conflicting durable decision", "tx": tx, "node": self.name}
            if decision not in FINAL:
                return {"error": "unknown decision", "tx": tx, "node": self.name}
            if decision == "GLOBAL_COMMIT" and current not in ("READY", "GLOBAL_COMMIT"):
                return {"error": "commit without READY", "tx": tx, "node": self.name}
            if current not in FINAL:
                # The crash boundary applies to both direct and queried decisions.
                crash(self.hook, "before_decision_log")
                append_wal(self.directory, self.name, tx, decision)
                self.states[tx] = decision
                self.probe_after.pop(tx, None)
                if decision == "GLOBAL_COMMIT":
                    self.value += 1
                    effect = "Apply +1"
                else:
                    effect = "Rollback" if current == "READY" else "Abort"
                source = "Query" if recovery else "Recv"
                trace(self.name, tx, f"{source} {decision} -> WAL -> {effect}, value={self.value}")
                crash(self.hook, "after_decision_log")
            if recovery:
                # A query learned the decision. A later direct delivery elicits an ACK.
                return {"tx": tx, "decision": decision, "node": self.name}
            append_wal(self.directory, self.name, tx, "ACK", decision=decision)
            return {"ack": "ACK", "tx": tx, "node": self.name, "decision": decision}

    def handle(self, sock: socket.socket) -> None:
        with sock:
            sock.settimeout(TIMEOUT * 2)
            try:
                message = receive(sock)
                action = message.get("action")
                if action == "PING":
                    send(sock, {"ok": True, "node": self.name})
                elif action == "STATUS":
                    with self.lock:
                        send(sock, {"states": dict(self.states), "value": self.value, "node": self.name})
                elif action == "VOTE_REQUEST":
                    tx = txid(message)
                    reply = self.vote(tx)
                    if self.hook == "malformed_vote":
                        sock.sendall(b'{bad json\n')
                    elif self.hook == "partial_vote":
                        sock.sendall(b'{"vote":')
                    elif self.hook == "drop_vote":
                        time.sleep(TIMEOUT * 2)
                    elif self.hook == "after_vote_send":
                        # A hard exit can reset TCP before the coordinator reads the vote.
                        # Block phase 2 until the simulated crash. The socket timeout
                        # bounds the wait for the coordinator to close its connection.
                        with self.lock:
                            send(sock, reply)
                            try:
                                sock.shutdown(socket.SHUT_WR)
                                sock.recv(1)
                            finally:
                                crash(self.hook, "after_vote_send")
                    else:
                        send(sock, reply)
                elif action in FINAL:
                    tx = txid(message)
                    if self.hook == "drop_decision":
                        return
                    reply = self.decide(tx, action)
                    if self.hook != "drop_ack":
                        send(sock, reply)
                    crash(self.hook, "after_ack_send")
                else:
                    send(sock, {"error": "unknown action"})
            except (OSError, ValueError, ConnectionError, json.JSONDecodeError) as exc:
                print(f"[{self.name}] request error: {exc}", flush=True)


class Coordinator:
    def __init__(self, directory: Path, ports: dict[str, int], hook: str = "none", drop: str = "none"):
        self.directory, self.ports, self.hook, self.drop = directory, ports, hook, drop
        self.lock = threading.RLock()
        self.started: set[str] = set()
        self.decisions: dict[str, str] = {}
        self.acknowledged: dict[str, set[str]] = {}
        self.in_flight: set[str] = set()
        for row in read_wal(directory, "COORD"):
            tx, event = row["tx"], row["event"]
            if event == "START_2PC":
                self.started.add(tx)
            elif event in FINAL:
                if tx in self.decisions and self.decisions[tx] != event:
                    raise ValueError("conflicting coordinator WAL decisions")
                self.decisions[tx] = event
            elif event == "ACK_RECEIVED":
                self.acknowledged.setdefault(tx, set()).add(row["target"])
        for tx, outcome in self.decisions.items():
            trace("COORD", tx, f"Recover WAL -> keep {outcome}")
        for tx in sorted(self.started - self.decisions.keys()):
            trace("COORD", tx, "Recover WAL -> WAIT without a decision")
            self.log_decision(tx, "GLOBAL_ABORT", reason="recovery_without_decision")

    def log_decision(self, tx: str, decision: str, **fields: object) -> None:
        if tx in self.decisions:
            if self.decisions[tx] != decision:
                raise ValueError("attempt to change durable decision")
            return
        append_wal(self.directory, "COORD", tx, decision, **fields)
        self.decisions[tx] = decision
        trace("COORD", tx, f"Log {decision}")

    def deliver(self, tx: str, decision: str, only_missing: bool = False) -> dict[str, bool]:
        with self.lock:
            if self.decisions.get(tx) != decision:
                raise ValueError("decision not durable")
            known = set(self.acknowledged.get(tx, set()))
        acknowledgements = {}
        trace("COORD", tx, f"{'Replay pending' if only_missing else 'Multicast'} {decision}")
        for name, port in self.ports.items():
            if only_missing and name in known:
                acknowledgements[name] = True
                continue
            if self.drop == name:
                acknowledgements[name] = False
                continue
            try:
                reply = rpc(port, {"action": decision, "tx": tx})
                valid = (reply.get("ack") == "ACK" and reply.get("tx") == tx
                         and reply.get("node") == name and reply.get("decision") == decision)
                acknowledgements[name] = valid
                if valid:
                    with self.lock:
                        if name not in self.acknowledged.get(tx, set()):
                            append_wal(self.directory, "COORD", tx, "ACK_RECEIVED", target=name)
                            self.acknowledged.setdefault(tx, set()).add(name)
                            trace("COORD", tx, f"Recv ACK from {name}")
            except (OSError, ValueError, ConnectionError, json.JSONDecodeError):
                acknowledgements[name] = False
        return acknowledgements

    def replay_pending(self) -> None:
        with self.lock:
            pending = [(tx, decision) for tx, decision in self.decisions.items()
                       if tx not in self.in_flight and len(self.acknowledged.get(tx, set())) < len(NAMES)]
        # Never hold the coordinator state lock across network I/O: a READY
        # participant may query this same coordinator while receiving a replay.
        for tx, decision in pending:
            self.deliver(tx, decision, only_missing=True)

    def collect_votes(self, tx: str) -> dict[str, str]:
        """Send PREPARE to every participant before collecting the responses."""
        votes = {}
        trace("COORD", tx, "Multicast VOTE_REQUEST")
        with ExitStack() as stack:
            connections = {}
            for name, port in self.ports.items():
                append_wal(self.directory, "COORD", tx, "VOTE_REQUEST", target=name)
                try:
                    sock = stack.enter_context(socket.create_connection((HOST, port), TIMEOUT))
                    send(sock, {"action": "VOTE_REQUEST", "tx": tx})
                    connections[name] = sock
                except OSError:
                    votes[name] = "MISSING"
            crash(self.hook, "after_vote_requests")
            for name, sock in connections.items():
                try:
                    reply = receive(sock)
                    valid = (reply.get("tx") == tx and reply.get("node") == name and
                             reply.get("vote") in ("VOTE_COMMIT", "VOTE_ABORT"))
                    votes[name] = reply["vote"] if valid else "INVALID"
                except (OSError, ValueError):
                    votes[name] = "MISSING"
                trace("COORD", tx, f"Recv {votes[name]} from {name}")
        return votes

    def start(self, tx: str) -> dict:
        with self.lock:
            decision = self.decisions.get(tx)
            if not decision:
                if tx in self.started:
                    raise ValueError("transaction already in progress")
                append_wal(self.directory, "COORD", tx, "START_2PC")
                self.started.add(tx)
                trace("COORD", tx, "Started -> Log START_2PC | WAIT")
        if decision:
            return {"tx": tx, "decision": decision, "acks": self.deliver(tx, decision)}
        crash(self.hook, "after_start")
        votes = self.collect_votes(tx)
        crash(self.hook, "after_votes")
        unanimous = all(votes.get(name) == "VOTE_COMMIT" for name in NAMES)
        decision = "GLOBAL_COMMIT" if unanimous else "GLOBAL_ABORT"
        with self.lock:
            self.log_decision(tx, decision, votes=votes)
            self.in_flight.add(tx)
            crash(self.hook, "after_decision_log")
        try:
            return {"tx": tx, "decision": decision, "votes": votes, "acks": self.deliver(tx, decision)}
        finally:
            with self.lock:
                self.in_flight.discard(tx)

    def handle(self, sock: socket.socket) -> None:
        with sock:
            sock.settimeout(8)
            try:
                message = receive(sock)
                action = message.get("action")
                if action == "PING":
                    send(sock, {"ok": True, "node": "COORD"})
                elif action == "START_2PC":
                    send(sock, self.start(txid(message)))
                elif action == "QUERY_DECISION":
                    tx = txid(message)
                    with self.lock:
                        send(sock, {"tx": tx, "decision": self.decisions.get(tx)})
                elif action == "REPLAY":
                    tx = txid(message)
                    with self.lock:
                        decision = self.decisions.get(tx)
                    acks = self.deliver(tx, decision) if decision else {}
                    send(sock, {"tx": tx, "decision": decision, "acks": acks})
                elif action == "STATUS":
                    with self.lock:
                        send(sock, {"decisions": dict(self.decisions),
                                    "acks": {tx: sorted(nodes) for tx, nodes in self.acknowledged.items()}})
                else:
                    send(sock, {"error": "unknown action"})
            except (OSError, ValueError, ConnectionError, json.JSONDecodeError) as exc:
                try:
                    send(sock, {"error": str(exc)})
                except OSError:
                    pass


def serve(port: int, handler, on_tick=None) -> None:
    with socket.socket() as server:
        if os.name != "nt":
            server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((HOST, port))
        server.listen()
        print(f"LISTEN {port}", flush=True)
        # A query to an offline coordinator must not stall the TCP accept loop.
        def maintain():
            while True:
                time.sleep(0.4)
                on_tick()

        if on_tick:
            threading.Thread(target=maintain, daemon=True).start()
        while True:
            sock, _ = server.accept()
            threading.Thread(target=handler, args=(sock,), daemon=True).start()


def ports_arg(value: str) -> dict[str, int]:
    try:
        values = [int(item) for item in value.split(",")]
    except ValueError as exc:
        raise argparse.ArgumentTypeError("invalid port") from exc
    if len(values) != 3 or len(set(values)) != 3 or any(not 1 <= x <= 65535 for x in values):
        raise argparse.ArgumentTypeError("--ports requires three distinct TCP ports")
    return dict(zip(NAMES, values))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wal-dir", type=Path, default=Path(__file__).parent / "two_pc_runtime" / "wal")
    parser.add_argument("--ports", type=ports_arg, default=ports_arg("9411,9412,9413"))
    parser.add_argument("--coord-port", type=int, default=9410)
    commands = parser.add_subparsers(dest="command", required=True)
    participant = commands.add_parser("participant")
    participant.add_argument("--name", choices=NAMES, required=True)
    participant.add_argument("--hook", default="none", choices=("none", "vote_abort", "before_vote", "after_vote_log",
        "after_vote_send", "before_decision_log", "after_decision_log", "after_ack_send", "drop_vote",
        "drop_decision", "drop_ack", "malformed_vote", "partial_vote"))
    coordinator = commands.add_parser("coordinator")
    coordinator.add_argument("--hook", default="none", choices=("none", "after_start", "after_vote_requests",
        "after_votes", "after_decision_log"))
    coordinator.add_argument("--drop-decision", choices=("none", *NAMES), default="none")
    client = commands.add_parser("client")
    client.add_argument("--action", choices=("START_2PC", "QUERY_DECISION", "REPLAY", "STATUS"), required=True)
    client.add_argument("--tx", default="T1")
    args = parser.parse_args()
    if args.command == "client":
        print(json.dumps(rpc(args.coord_port, {"action": args.action, "tx": args.tx}, 8), indent=2))
    elif args.command == "participant":
        node = Participant(args.name, args.wal_dir, args.coord_port, args.hook)
        serve(args.ports[args.name], node.handle, node.recover_ready)
    else:
        node = Coordinator(args.wal_dir, args.ports, args.hook, args.drop_decision)
        serve(args.coord_port, node.handle, node.replay_pending)


if __name__ == "__main__":
    main()
