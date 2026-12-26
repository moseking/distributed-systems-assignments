"""INT1405 Lecture 04. Bully election with five independent UDP workers."""

from __future__ import annotations

import argparse
import socket
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

MEMBERS = (1, 2, 3, 4, 5)
INITIAL = max(MEMBERS)
HOST = "127.0.0.1"
HEARTBEAT = 0.10
FAILURE_TIMEOUT = 0.50
OK_TIMEOUT = 0.25
COORD_TIMEOUT = 0.80


def names(ids) -> str:
    return ", ".join(f"P{i}" for i in ids)


class Trace:
    """Serialize the console and the saved log in the same order."""

    def __init__(self, echo: bool = False):
        self.echo = echo
        self.lines: list[str] = []
        self.start = time.monotonic()
        self.lock = threading.Lock()

    def write(self, actor: str, text: str) -> None:
        with self.lock:
            line = f"{time.monotonic() - self.start:7.3f}s [{actor}] {text}"
            self.lines.append(line)
            if self.echo:
                print(line, flush=True)

    def save(self, path: Path) -> None:
        path.write_text("\n".join(self.lines) + "\n", encoding="utf-8")


@dataclass(frozen=True)
class View:
    leader: int
    phase: str
    heartbeats: int


class Bully:
    """Local state machine. No access to other nodes or the crash controller."""

    def __init__(self, pid: int, send: Callable[[int, str, int], None],
                 log: Callable[[str], None], first: int = 2):
        self.pid = pid
        self.send = send
        self.log = log
        self.higher = tuple(i for i in MEMBERS if i > pid)
        self.lower = tuple(i for i in MEMBERS if i < pid)
        # Stagger initiators only. Every node has the same failure detector.
        self.backoff = 0.08 if pid == first else 0.55
        self.leader = INITIAL
        self.phase = "LEADER" if pid == INITIAL else "FOLLOWER"
        self.beats = 0
        self.deadline = 0.0 if pid == INITIAL else float("inf")

    def view(self) -> View:
        return View(self.leader, self.phase, self.beats)

    def start_election(self, now: float) -> None:
        self.phase = "WAIT_OK"
        self.deadline = now + OK_TIMEOUT
        self.log(f"Send ELECTION -> {names(self.higher)}")
        for peer in self.higher:
            self.send(peer, "ELECTION", self.leader)

    def win(self, now: float) -> None:
        previous = self.leader
        self.leader = self.pid
        self.phase = "LEADER"
        self.beats = 0
        self.deadline = now
        self.log(f"Timeout waiting for {names(self.higher)} -> NEW LEADER!")
        self.log(f"Broadcast COORDINATOR victory to {names(self.lower)}")
        for peer in self.lower:
            self.send(peer, "COORDINATOR", previous)

    def tick(self, now: float) -> None:
        if now < self.deadline:
            return
        if self.phase == "LEADER":
            for peer in self.lower:
                self.send(peer, "HEARTBEAT", self.pid)
            self.deadline = now + HEARTBEAT
        elif self.phase == "FOLLOWER":
            self.log(f"Heartbeat timeout for P{self.leader} ({FAILURE_TIMEOUT:.2f}s)")
            self.phase = "SUSPECT"
            self.deadline = now + self.backoff
        elif self.phase == "SUSPECT":
            self.log("Timeout detected! Initiating Election...")
            self.start_election(now)
        elif self.phase == "WAIT_OK":
            self.win(now)
        elif self.phase == "WAIT_COORDINATOR":
            self.log("Timeout waiting for COORDINATOR -> retry")
            self.start_election(now)

    def receive(self, sender: int, kind: str, reference: int, now: float) -> None:
        """Reference identifies the old leader during the fail-stop election."""
        if kind == "HEARTBEAT":
            if sender == self.leader == reference and sender > self.pid:
                self.beats += 1
                if self.beats == 1:
                    self.log(f"Recv HEARTBEAT from P{sender}")
                self.phase = "FOLLOWER"
                self.deadline = now + FAILURE_TIMEOUT
            return

        if kind == "ELECTION" and sender in self.lower:
            if self.phase == "LEADER":
                # A retry can reach the winner after a lost announcement.
                self.log(f"Recv ELECTION -> Reply OK to P{sender}")
                self.send(sender, "OK", reference)
                self.log(f"Re-send COORDINATOR to P{sender}")
                self.send(sender, "COORDINATOR", reference)
                return
            if reference != self.leader:
                return
            self.log(f"Recv ELECTION -> Reply OK to P{sender}")
            self.send(sender, "OK", reference)
            if self.phase in ("FOLLOWER", "SUSPECT"):
                self.start_election(now)
            return

        if sender not in self.higher or reference != self.leader:
            return
        if kind == "OK" and self.phase in ("WAIT_OK", "WAIT_COORDINATOR"):
            self.log(f"Recv OK from P{sender} -> wait for COORDINATOR")
            if self.phase == "WAIT_OK":
                self.phase = "WAIT_COORDINATOR"
                self.deadline = now + COORD_TIMEOUT
        elif kind == "COORDINATOR":
            self.leader = sender
            self.beats = 0
            self.phase = "FOLLOWER"
            self.deadline = now + FAILURE_TIMEOUT
            self.log(f"Recv COORDINATOR from P{sender} -> leader=P{sender}")


class Node(threading.Thread):
    """One loopback socket and one event loop per simulated process."""

    def __init__(self, pid: int, trace: Trace, first: int):
        super().__init__(name=f"P{pid}")
        self.pid = pid
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind((HOST, 0))
        self.sock.settimeout(0.01)
        self.address = self.sock.getsockname()
        self.peers: dict[int, tuple[str, int]] = {}
        self.quit = threading.Event()
        self.error: Exception | None = None
        self.lock = threading.Lock()
        self.protocol = Bully(pid, self.send, lambda msg: trace.write(self.name, msg), first)

    def view(self) -> View:
        with self.lock:
            return self.protocol.view()

    def send(self, peer: int, kind: str, reference: int) -> None:
        self.sock.sendto(f"{kind} {reference}".encode("ascii"), self.peers[peer])

    def run(self) -> None:
        # Identity is inferred from the bound source endpoint, not the payload.
        sources = {addr: i for i, addr in self.peers.items() if i != self.pid}
        try:
            with self.lock:
                if self.protocol.phase == "FOLLOWER":
                    self.protocol.deadline = time.monotonic() + FAILURE_TIMEOUT
            while not self.quit.is_set():
                try:
                    packet, addr = self.sock.recvfrom(128)
                except (socket.timeout, ConnectionResetError):
                    # Windows can report ICMP port unreachable on the next
                    # UDP recvfrom. Only the protocol timer decides a timeout.
                    packet, addr = b"", None
                if self.quit.is_set():
                    break
                now = time.monotonic()
                with self.lock:
                    if addr in sources:
                        kind, _, ref = packet.partition(b" ")
                        if ref in (b"1", b"2", b"3", b"4", b"5"):
                            self.protocol.receive(sources[addr], kind.decode("ascii", "ignore"),
                                                  int(ref), now)
                    self.protocol.tick(now)
        except Exception as error:
            self.error = error
        finally:
            self.sock.close()


class Cluster:
    """Harness for startup, failure injection and observation only."""

    def __init__(self, trace: Trace, first: int = 2):
        self.trace = trace
        self.first = first
        self.nodes: dict[int, Node] = {}

    def __enter__(self):
        try:
            for i in MEMBERS:
                self.nodes[i] = Node(i, self.trace, self.first)
            endpoints = {i: node.address for i, node in self.nodes.items()}
            ports = " ".join(f"P{i}={addr[1]}" for i, addr in endpoints.items())
            self.trace.write("SYSTEM", f"UDP {HOST} | {ports} | initial leader=P{INITIAL}")
            for node in self.nodes.values():
                node.peers = endpoints.copy()
                node.start()
            return self
        except BaseException:
            self.close()
            raise

    def __exit__(self, *args):
        self.close()

    def close(self) -> None:
        for node in self.nodes.values():
            node.quit.set()
        for node in self.nodes.values():
            if node.ident is not None:
                node.join()
            else:
                node.sock.close()

    def wait_for_leader(self, ids: tuple[int, ...], expected: int,
                        timeout: float = 5.0) -> dict[int, View]:
        """Require agreement AND two fresh heartbeats at every follower."""
        end = time.monotonic() + timeout
        while True:
            for i in ids:
                if not self.nodes[i].is_alive():
                    raise RuntimeError(f"P{i} stopped unexpectedly") from self.nodes[i].error
            views = {i: self.nodes[i].view() for i in ids}
            if all(v.leader == expected and
                   (v.phase == "LEADER" if i == expected else
                    v.phase == "FOLLOWER" and v.heartbeats >= 2)
                   for i, v in views.items()):
                return views
            if time.monotonic() >= end:
                raise TimeoutError(f"No agreement on P{expected}: {views}")
            time.sleep(0.01)

    def crash(self, pid: int) -> None:
        # No messages are sent to any survivor. They detect failure locally.
        node = self.nodes[pid]
        node.quit.set()
        node.join()
        if node.error or node.sock.fileno() != -1:
            raise RuntimeError(f"P{pid} did not shut down normally") from node.error
        self.trace.write("SYSTEM", f"Active Leader P{pid} terminated. Thread stopped, socket closed.")


def demonstrate(trace: Trace, first: int = 2) -> dict[int, View]:
    with Cluster(trace, first) as cluster:
        cluster.wait_for_leader(MEMBERS, INITIAL)
        trace.write("VERIFY", "P1..P4 each received at least 2 heartbeats from P5.")
        cluster.crash(INITIAL)
        survivors = tuple(i for i in MEMBERS if i != INITIAL)
        expected = max(survivors)  # Used by the observer only, never assigned to a node.
        views = cluster.wait_for_leader(survivors, expected)
        result = ", ".join(f"P{i}->P{v.leader}" for i, v in views.items())
        trace.write("VERIFY", result)
        trace.write("VERIFY", f"PASS: P{expected} elected. All followers confirmed 2+ new heartbeats.")
        return views


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log", type=Path, default=Path("bully_run.log"))
    parser.add_argument("--first", type=int, choices=MEMBERS[:-1], default=2,
                        help="shorter election backoff for this follower (default: P2)")
    args = parser.parse_args()
    trace = Trace(echo=True)
    try:
        demonstrate(trace, args.first)
    except (OSError, RuntimeError) as error:
        trace.write("VERIFY", f"FAIL: {error}")
        return 1
    finally:
        trace.save(args.log)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
