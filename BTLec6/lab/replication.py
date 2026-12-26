"""INT1405, Lecture 06. Discrete-event model; each replica owns a private history."""
from __future__ import annotations

from dataclasses import dataclass
from itertools import combinations
from random import Random

Vector = tuple[int, ...]
Key = tuple[int, int]  # writer index, local sequence number


class Unavailable(RuntimeError):
    """The requested consistency precondition cannot be met right now."""


def covers(current: Vector, required: Vector) -> bool:
    if len(current) != len(required):
        raise ValueError("version vectors must have the same size")
    return all(a >= b for a, b in zip(current, required, strict=True))


def join(a: Vector, b: Vector) -> Vector:
    return tuple(max(x, y) for x, y in zip(a, b, strict=True))


@dataclass(frozen=True)
class Update:
    origin: int
    before: Vector
    time: int  # logical time, not wall-clock time
    key: str
    value: str | None  # None represents a tombstone retained in memory.

    @property
    def uid(self) -> Key:
        return self.origin, self.before[self.origin] + 1

    @property
    def tag(self) -> tuple[int, int]:
        return self.time, self.origin

    @property
    def label(self) -> str:
        return f"S{self.origin + 1}#{self.uid[1]}"


class Replica:
    """Only apply an update after its entire dependency vector is present."""

    def __init__(self, index: int, count: int):
        self.index = index
        self.name = f"S{index + 1}"
        self.online = True
        self.clock = (0,) * count
        self.time = 0
        self.history: dict[Key, Update] = {}
        self.pending: dict[Key, Update] = {}
        self.latest: dict[str, Update] = {}

    def check(self) -> None:
        if not self.online:
            raise Unavailable(f"{self.name} offline")

    def read(self, key: str) -> str | None:
        self.check()
        entry = self.latest.get(key)
        return entry.value if entry else None

    def write(self, key: str, value: str | None) -> Update:
        self.check()
        event = Update(self.index, self.clock, self.time + 1, key, value)
        self.receive(event)
        return event

    def receive(self, event: Update) -> list[Update]:
        self.check()
        if len(event.before) != len(self.clock) or not 0 <= event.origin < len(self.clock):
            raise ValueError("wrong replica group")
        existing = self.history.get(event.uid) or self.pending.get(event.uid)
        if existing is not None:
            if existing != event:
                raise ValueError("two different updates have the same identifier")
            return []
        self.pending[event.uid] = event
        applied = []
        while True:
            ready = next((e for e in self.pending.values() if covers(self.clock, e.before)), None)
            if ready is None:
                return applied
            del self.pending[ready.uid]
            self.history[ready.uid] = ready
            clock = list(self.clock)
            clock[ready.origin] = ready.uid[1]
            self.clock = tuple(clock)
            self.time = max(self.time, ready.time)
            # Concurrent updates use the same deterministic total tie-break at every site.
            current = self.latest.get(ready.key)
            if current is None or current.tag < ready.tag:
                self.latest[ready.key] = ready
            applied.append(ready)


class Cluster:
    def __init__(self, n: int = 5):
        if type(n) is not int or n < 1:
            raise ValueError("invalid replica count")
        self.nodes = tuple(Replica(i, n) for i in range(n))

    def transfer(self, source: Replica, target: Replica, limit: Vector | None = None) -> int:
        """Deliver missing writes up to an optional dependency vector."""
        source.check()
        target.check()
        sent = 0
        for uid, update in source.history.items():
            writer, seq = uid
            if limit is not None and seq > limit[writer]:
                continue
            if uid not in target.history and uid not in target.pending:
                target.receive(update)
                sent += 1
        return sent

    def sync(self, a: Replica, b: Replica, mode: str = "push-pull") -> int:
        """a initiates: push a -> b, pull a <- b, or exchange in both directions."""
        if mode == "push":
            return self.transfer(a, b)
        if mode == "pull":
            return self.transfer(b, a)
        if mode == "push-pull":
            return self.transfer(a, b) + self.transfer(b, a)
        raise ValueError("unknown exchange mode")

    def align(self, node: Replica, required: Vector) -> None:
        node.check()
        for peer in self.nodes:
            if covers(node.clock, required):
                return
            if peer is not node and peer.online:
                self.transfer(peer, node, limit=required)
        if not covers(node.clock, required):
            raise Unavailable(f"{node.name} needs {required}, has {node.clock}")

    def gossip(self, seed: int = 6, limit: int = 100) -> list[int]:
        """One round lets each online node initiate one push-pull exchange."""
        rng = Random(seed)
        live = [n for n in self.nodes if n.online]
        if not live:
            raise Unavailable("no live replicas")
        counts = []
        for _ in range(limit):
            if all(n.history == live[0].history and not n.pending for n in live):
                return counts
            if len(live) == 1:
                break
            rng.shuffle(live)
            sent = 0
            for node in live:
                peer = rng.choice([n for n in live if n is not node])
                sent += self.sync(node, peer)
            counts.append(sent)
        if any(n.history != live[0].history or n.pending for n in live):
            raise Unavailable("not converged within the round limit")
        return counts


class Session:
    """Keep both read and write contexts across server changes (slides 19–26)."""

    def __init__(self, cluster: Cluster):
        self.cluster = cluster
        self.v_read = self.v_write = (0,) * len(cluster.nodes)

    def read(self, node: Replica, key: str) -> str | None:
        # Monotonic reads + read-your-writes.
        self.cluster.align(node, join(self.v_read, self.v_write))
        value = node.read(key)
        self.v_read = node.clock
        return value

    def write(self, node: Replica, key: str, value: str | None) -> Update:
        # Writes-follow-reads + monotonic writes.
        self.cluster.align(node, join(self.v_read, self.v_write))
        update = node.write(key, value)
        self.v_write = node.clock
        return update


@dataclass(frozen=True)
class Quorum:
    n: int
    r: int
    w: int

    def __post_init__(self):
        if any(type(x) is not int or not 1 <= x <= self.n for x in (self.n, self.r, self.w)):
            raise ValueError("expected integer thresholds in [1, N]")

    @property
    def valid(self) -> bool:
        return self.r + self.w > self.n and 2 * self.w > self.n

    def intersections(self) -> tuple[int, int]:
        """Exhaustive check for the small groups in this lab, independent of the formula."""
        nodes = range(self.n)
        reads = [set(group) for group in combinations(nodes, self.r)]
        writes = [set(group) for group in combinations(nodes, self.w)]
        rw = min(len(r & w) for r in reads for w in writes)
        ww = min(len(a & b) for a in writes for b in writes)
        return rw, ww

    def select(self, cluster: Cluster, size: int, order: tuple[int, ...]) -> list[Replica]:
        if not self.valid or len(cluster.nodes) != self.n:
            raise ValueError("unsafe quorum or wrong replica count")
        if len(set(order)) != len(order) or any(i < 0 or i >= self.n for i in order):
            raise ValueError("invalid or duplicate replica index")
        live = [cluster.nodes[i] for i in order if cluster.nodes[i].online]
        if len(live) < size:
            raise Unavailable(f"need {size} distinct replies, got {len(live)}")
        return live[:size]

    def write(self, cluster: Cluster, order: tuple[int, ...], key: str, value: str | None) -> Update:
        # Operations are serialized in this simulator. Check eligibility before mutation.
        group = self.select(cluster, self.w, order)
        writer = group[0]
        for peer in group[1:]:
            cluster.transfer(peer, writer)
        update = writer.write(key, value)
        for peer in group[1:]:
            cluster.transfer(writer, peer)
        return update

    def read(self, cluster: Cluster, order: tuple[int, ...], key: str) -> Update | None:
        group = self.select(cluster, self.r, order)
        versions = (n.latest[key] for n in group if key in n.latest)
        return max(versions, key=lambda event: event.tag, default=None)
