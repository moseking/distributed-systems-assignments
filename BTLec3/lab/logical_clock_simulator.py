"""INT1405, Lecture 03. Three private logical clocks connected by FIFO queues."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from math import isfinite
from pathlib import Path
from queue import Empty, Queue
from random import Random
from threading import Thread
from time import sleep
from typing import Literal

N = 3
Vector = tuple[int, ...]


def vector_leq(left: Vector, right: Vector) -> bool:
    """Componentwise order. Python's tuple comparison is lexicographic."""
    if len(left) != N or len(right) != N:
        raise ValueError("Each vector must have three components")
    return all(a <= b for a, b in zip(left, right))


def vectors_are_concurrent(left: Vector, right: Vector) -> bool:
    return not vector_leq(left, right) and not vector_leq(right, left)


@dataclass(frozen=True)
class Stamp:
    lamport: int
    vector: Vector


class Clock:
    """Only the owning worker updates these two registers."""

    def __init__(self, pid: int):
        self.pid = pid
        self.lamport = 0
        self.vector = [0] * N

    def snapshot(self) -> Stamp:
        return Stamp(self.lamport, tuple(self.vector))

    def tick(self) -> Stamp:
        """One LOCAL, one SEND, or the final increment of a RECV."""
        self.lamport += 1
        self.vector[self.pid] += 1
        return self.snapshot()

    def receive(self, incoming: Stamp) -> tuple[Stamp, bool]:
        # The previous local event may be concurrent with the remote SEND.
        # The matching RECV always follows that SEND, so compare BEFORE merging.
        conflict = vectors_are_concurrent(tuple(self.vector), incoming.vector)
        self.lamport = max(self.lamport, incoming.lamport)
        for k in range(N):
            self.vector[k] = max(self.vector[k], incoming.vector[k])
        return self.tick(), conflict


@dataclass(frozen=True)
class Message:
    sender: int
    target: int
    stamp: Stamp

    @property
    def mid(self) -> str:
        # The sender's own component counts all its events, including this SEND.
        return f"P{self.sender}#{self.stamp.vector[self.sender]}"


@dataclass(frozen=True)
class Command:
    kind: Literal["START", "LOCAL", "SEND", "DRAIN"]
    target: int | None = None


@dataclass(frozen=True)
class Event:
    pid: int
    kind: Literal["LOCAL", "SEND", "RECV"]
    before: Stamp
    after: Stamp
    message: Message | None = None
    conflict: bool = False

    @property
    def eid(self) -> str:
        return f"P{self.pid}#{self.after.vector[self.pid]}"


@dataclass(frozen=True)
class Status:
    pid: int
    kind: Literal["READY", "DONE", "ERROR"]
    error: str = ""


# Demonstrate the same worker operations in a repeatable order. Each SEND
# is acknowledged by the RECV event of the destination, never a synthetic tick.
DEMO = (
    (0, Command("LOCAL")),
    (0, Command("SEND", 1)),
    (2, Command("LOCAL")),
    (1, Command("SEND", 2)),
    (2, Command("SEND", 1)),
)


class Worker(Thread):
    def __init__(self, pid: int, inboxes: tuple[Queue, ...], output: Queue,
                 events: int, seed: int, delay_max: float, demo: bool):
        super().__init__(name=f"P{pid}")
        self.pid = pid
        self.inboxes = inboxes
        self.inbox = inboxes[pid]
        self.output = output
        self.clock = Clock(pid)
        self.peers = tuple(i for i in range(N) if i != pid)
        self.rng = Random(seed + pid * 1009)
        self.events = events
        self.delay_max = delay_max
        self.demo = demo

    def local(self) -> None:
        before = self.clock.snapshot()
        self.output.put(Event(self.pid, "LOCAL", before, self.clock.tick()))

    def send(self, target: int) -> None:
        if target not in self.peers:
            raise ValueError("A SEND needs a different destination worker")
        before = self.clock.snapshot()
        stamp = self.clock.tick()
        msg = Message(self.pid, target, stamp)
        # Publish the SEND before the recipient can publish its RECV.
        self.output.put(Event(self.pid, "SEND", before, stamp, msg))
        self.inboxes[target].put(msg)

    def receive(self, msg: Message) -> None:
        if msg.target != self.pid:
            raise ValueError("Misrouted message")
        before = self.clock.snapshot()
        after, conflict = self.clock.receive(msg.stamp)
        self.output.put(Event(self.pid, "RECV", before, after, msg, conflict))

    def random_step(self) -> None:
        action = self.rng.choices(("LOCAL", "SEND", "RECV"), (40, 40, 20))[0]
        if action == "LOCAL":
            self.local()
        elif action == "SEND":
            self.send(self.rng.choice(self.peers))
        else:
            try:
                msg = self.inbox.get_nowait()
            except Empty:
                self.local()  # No incoming data, so there is no receive event.
            else:
                if not isinstance(msg, Message):
                    raise RuntimeError("Unexpected control token during random loop")
                self.receive(msg)

    def process_inbox(self) -> None:
        if self.inbox.get() != Command("START"):
            raise RuntimeError("Missing START")
        if not self.demo:
            for _ in range(self.events):
                self.random_step()
                if self.delay_max:
                    sleep(self.rng.uniform(0, self.delay_max))
            self.output.put(Status(self.pid, "READY"))

        # In random mode these are remaining messages. In demo mode, commands
        # select the next local action and data still arrives via the same FIFO.
        while True:
            item = self.inbox.get()
            if isinstance(item, Message):
                self.receive(item)
            elif item.kind == "DRAIN":
                return
            elif self.demo and item.kind == "LOCAL":
                self.local()
            elif self.demo and item.kind == "SEND" and item.target is not None:
                self.send(item.target)
            else:
                raise RuntimeError(f"Unexpected item {item!r}")

    def run(self) -> None:
        try:
            self.process_inbox()
        except Exception as exc:
            self.output.put(Status(self.pid, "ERROR", repr(exc)))
        finally:
            self.output.put(Status(self.pid, "DONE"))


def simulate(events: int = 12, seed: int = 2026, delay_max: float = 0.025,
             demo: bool = False) -> list[Event]:
    """Collect immutable traces. No worker reads another worker's registers."""
    if events < 1 or delay_max < 0 or not isfinite(delay_max):
        raise ValueError("events must be positive and delay-max finite and nonnegative")
    inboxes = tuple(Queue() for _ in range(N))
    output = Queue()
    workers = [Worker(i, inboxes, output, events, seed, delay_max, demo)
               for i in range(N)]
    # Queue every START before any SEND is possible, even with no sleep.
    for inbox in inboxes:
        inbox.put(Command("START"))
    for worker in workers:
        worker.start()

    plan = iter(DEMO)

    def advance_demo() -> None:
        action = next(plan, None)
        if action is None:
            drain()
        else:
            pid, command = action
            inboxes[pid].put(command)

    def drain() -> None:
        # All SEND operations have returned. FIFO places DRAIN after the data.
        for inbox in inboxes:
            inbox.put(Command("DRAIN"))

    trace = []
    ready = done = 0
    if demo:
        advance_demo()
    try:
        while done < N:
            item = output.get()
            if isinstance(item, Event):
                trace.append(item)
                if demo and item.kind in ("LOCAL", "RECV"):
                    advance_demo()
            elif item.kind == "READY":
                ready += 1
                if ready == N:
                    drain()
            elif item.kind == "DONE":
                done += 1
            else:
                raise RuntimeError(f"P{item.pid} failed: {item.error}")
    finally:
        if done < N:
            drain()
        for worker in workers:
            worker.join()
    return trace


def format_event(e: Event) -> str:
    """Match the lecture's prefixes, then add identifiers and input stamps."""
    msg = e.message
    label = "LOCAL EVENT"
    extra = ""
    warning = ""
    if msg is not None:
        extra = f" | Msg: {msg.mid}"
        if e.kind == "SEND":
            label = f"SEND MSG to P{msg.target}"
        else:
            label = f"RECV MSG fr P{msg.sender}"
            local, remote = list(e.before.vector), list(msg.stamp.vector)
            extra += (f" | Before: {e.before.lamport} {local}"
                      f" | Incoming: {msg.stamp.lamport} {remote}")
            if e.conflict:
                previous = f"P{e.pid}#{e.before.vector[e.pid]}"
                warning = (f"[P{e.pid}] CONFLICT DETECTED with P{msg.sender}! "
                           f"Vector {local} || {remote} | {previous} || {msg.mid}\n")
    return (f"{warning}[P{e.pid}] {label} | Lamport: {e.after.lamport} "
            f"| Vector: {list(e.after.vector)} | Event: {e.eid}{extra}")


def summary(trace: list[Event]) -> str:
    counts = [sum(e.kind == kind for e in trace) for kind in ("LOCAL", "SEND", "RECV")]
    return (f"SUMMARY | events={len(trace)} | local={counts[0]} | sent={counts[1]} "
            f"| received={counts[2]} | conflicts={sum(e.conflict for e in trace)}")


def main() -> None:
    parser = argparse.ArgumentParser(description="INT1405 - Logical Clock Simulator")
    parser.add_argument("--demo", action="store_true", help="run a fixed sequence on P0, P1, P2")
    parser.add_argument("--events", type=int, default=12, help="random steps per worker")
    parser.add_argument("--seed", type=int, default=2026, help="base seed for worker RNGs")
    parser.add_argument("--delay-max", type=float, default=0.025, help="maximum sleep in seconds")
    parser.add_argument("--quiet", action="store_true", help="print only the summary")
    parser.add_argument("--log", type=Path, default=Path("logical_clock_simulator.log"))
    args = parser.parse_args()
    if args.events < 1 or not isfinite(args.delay_max) or args.delay_max < 0:
        parser.error("use --events >= 1 and a finite --delay-max >= 0")
    trace = simulate(args.events, args.seed, args.delay_max, args.demo)
    mode = "demo" if args.demo else (
        f"random | steps_per_worker={args.events} | seed={args.seed} | delay_max={args.delay_max}"
    )
    lines = [f"LOGICAL CLOCK SIMULATOR | workers={N} | mode={mode}"]
    lines.extend(format_event(e) for e in trace)
    lines.append(summary(trace))
    text = "\n".join(lines)
    args.log.write_text(text + "\n", encoding="utf-8")
    print(lines[-1] if args.quiet else text)


if __name__ == "__main__":
    main()
