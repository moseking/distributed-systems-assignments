"""Lecture 06. Reproduce the worked traces and run four illustrative experiments."""
from __future__ import annotations

import argparse
from decimal import Decimal
from functools import lru_cache
from pathlib import Path

from replication import Cluster, Quorum, Session, Unavailable


def sequential(programs: tuple[tuple[str, ...], ...]) -> tuple[str, ...] | None:
    """Find an interleaving on one register x. Wa writes a, Ra must read a."""
    @lru_cache(None)
    def explore(position, value):
        if all(i == len(p) for i, p in zip(position, programs)):
            return ()
        for pid, ops in enumerate(programs):
            i = position[pid]
            if i == len(ops):
                continue
            op = ops[i]
            if len(op) < 2 or op[0] not in "RW":
                raise ValueError("invalid register operation")
            if op[0] == "R" and op[1:] != value:
                continue
            after = list(position)
            after[pid] += 1
            result = explore(tuple(after), op[1:])
            if result is not None:
                return (f"P{pid+1}:{op}",) + result
        return None
    return explore((0,) * len(programs), None)


def respects(writers: tuple[tuple[str, ...], ...], observers: tuple[str, ...],
             *, causal: bool) -> bool:
    """Derive per-writer and read-before-write edges for the slide's full traces."""
    labels = set()
    dependencies = set()
    for program in writers:
        prior = set()
        for op in program:
            if len(op) != 2 or op[0] not in "RW":
                raise ValueError("use unique single-character values")
            if op[0] == "W":
                if op[1] in labels:
                    raise ValueError("ambiguous write label")
                labels.add(op[1])
                dependencies.update((value, op[1]) for value in prior)
            if op[0] == "W" or causal:
                prior.add(op[1])
    for order in observers:
        if set(order) != labels or len(order) != len(labels):
            raise ValueError("each observer must list all writes exactly once")
        for first, second in dependencies:
            if order.index(first) >= order.index(second):
                return False
    return True


def balance(order: str) -> Decimal:
    amount = Decimal("100")
    for step in order:
        if step == "D":
            amount += Decimal("20")
        elif step == "I":
            amount *= Decimal("1.10")
        else:
            raise ValueError("unknown balance operation")
    return amount


def barrier_read(reader: tuple[str, ...]) -> str:
    """Slide 14. The reader initially has a, the writer publishes b at S."""
    local = "a"
    for op in reader:
        if op == "S":
            local = "b"
        elif op == "R":
            return local
        else:
            raise ValueError("expected R or S")
    raise ValueError("no read")


def traces(seed: int) -> list[str]:
    prefix = (("Wa",), ("Wb",), ("Rb", "Ra"))
    a = sequential(prefix + (("Rb", "Ra"),))
    b = sequential(prefix + (("Ra", "Rb"),))
    linked = (("Wa",), ("Ra", "Wb"))
    reversed_reads = ("ba", "ab")
    first, second = balance("DI"), balance("ID")
    return [
        f"[08] A | witness = {' -> '.join(a) if a else 'none'}",
        f"[08] B | witness = {b if b else 'none'}",
        f"[10] linked | P3=ab P4=ab | causal={respects(linked, ('ab', 'ab'), causal=True)}",
        f"[10] independent | P3=ab P4=ba | causal={respects(prefix[:2], ('ab', 'ba'), causal=True)}",
        f"[12] linked | P3=ba P4=ab | FIFO={respects(linked, reversed_reads, causal=False)} "
        f"causal={respects(linked, reversed_reads, causal=True)}",
        f"[12] deposit-interest={first} USD | interest-deposit={second} USD | delta={first-second} USD",
        f"[14] S then R={barrier_read(('S','R'))} | R before S={barrier_read(('R','S'))}",
    ]


def sessions(seed: int) -> list[str]:
    group = Cluster()
    a, b, c = group.nodes[:3]
    client = Session(group)
    a.write("inbox", "2")
    group.sync(a, b, "push")
    a.write("inbox", "5")
    old = b.read("inbox")
    seen = client.read(a, "inbox")
    before = b.clock
    fresh = client.read(b, "inbox")
    lines = [f"[MR] S1={seen}, S2 before={old} {before}, S2 returned={fresh} {b.clock}"]

    user = Session(group)
    user.write(a, "profile", "updated")
    old = c.read("profile")
    lines.append(f"[RYW] S3 before={old}, V_write={user.v_write}, S3 returned={user.read(c, 'profile')}")

    group = Cluster()
    a, b, c = group.nodes[:3]
    developer = Session(group)
    lib = developer.write(a, "library", "installed")
    config = developer.write(b, "config", "enabled")
    c.receive(config)
    lines.append(f"[MW] config arrived first | pending={len(c.pending)} visible={c.read('config')}")
    applied = c.receive(lib)
    lines.append(f"[MW] S3 applied={[e.key for e in applied]}")

    group = Cluster()
    a, b, c = group.nodes[:3]
    author, reader = Session(group), Session(group)
    post = author.write(a, "post", "original")
    reader.read(a, "post")
    reply = reader.write(b, "reply", "response")
    c.receive(reply)
    lines.append(f"[WFR] reply arrived first | pending={len(c.pending)} visible={c.read('reply')}")
    applied = c.receive(post)
    lines.append(f"[WFR] S3 applied={[e.key for e in applied]} | pending={len(c.pending)}")
    return lines


def propagation(seed: int) -> list[str]:
    group = Cluster()
    a, b, c, _, e = group.nodes
    a.write("x", "v1")
    pushed = group.sync(a, b, "push")
    pulled = group.sync(c, b, "pull")
    lines = [f"[PUSH] S1 -> S2 updates={pushed} | [PULL] S3 <- S2 updates={pulled}"]
    rounds = group.gossip(seed)
    lines.append(f"[SYNC] per-round updates={rounds} | x={[n.read('x') for n in group.nodes]}")
    e.online = False
    tombstone = a.write("x", None)
    rounds = group.gossip(seed)
    lines.append(f"[DELETE] tombstone={tombstone.label} | S5 offline | per-round updates={rounds}")
    e.online = True
    old = e.read("x")
    rounds = group.gossip(seed)
    lines.append(f"[REJOIN] S5 before={old}, after={e.read('x')} | per-round updates={rounds}")
    lines.append(f"[SYNC] identical tombstones={sum(n.latest.get('x') == tombstone for n in group.nodes)}/5")
    return lines


def quorum(seed: int) -> list[str]:
    lines = []
    for r, w in ((1, 5), (3, 3), (2, 2)):
        q = Quorum(5, r, w)
        rw, ww = q.intersections()
        lines.append(f"[QUORUM] R={r} W={w} | min(RW)={rw} min(WW)={ww} | valid={q.valid}")
        group = Cluster()
        order = tuple(range(5))
        if not q.valid:
            # Construct a counterexample outside the safe quorum API.
            a, b, c, d, _ = group.nodes
            a.write("x", "v1")
            group.gossip(seed)
            a.write("x", "v2")
            group.sync(a, b, "push")
            lines.append(f"[COUNTEREXAMPLE] S1,S2={a.read('x')},{b.read('x')} | "
                         f"S3,S4={c.read('x')},{d.read('x')} (stale)")
            continue
        q.write(group, order, "x", "v1")
        readers = tuple(reversed(order))
        selected = q.select(group, r, readers)
        result = q.read(group, readers, "x")
        lines.append(f"[READ] replies={[(n.name, n.read('x')) for n in selected]} | result={result.value}")
        for live in (3, 2, 1):
            for i, node in enumerate(group.nodes):
                node.online = i < live
            outcomes = []
            try:
                q.read(group, order, "x")
                outcomes.append("read=OK")
            except Unavailable:
                outcomes.append("read=UNAVAILABLE")
            try:
                q.write(group, order, "x", "v2")
                outcomes.append("write=OK")
            except Unavailable:
                outcomes.append("write=UNAVAILABLE")
            lines.append(f"[OUTAGE] live={live}/5 | {' '.join(outcomes)}")
    return lines


CASES = {"traces": traces, "sessions": sessions, "propagation": propagation, "quorum": quorum}


def run(case: str, seed: int) -> str:
    lines = [f"INT1405 | Lecture 06 | local simulation | seed={seed}"]
    for name in (CASES if case == "all" else (case,)):
        lines.append(f"\n--- {name} ---")
        lines.extend(CASES[name](seed))
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=("all", *CASES), default="all")
    parser.add_argument("--seed", type=int, default=6)
    parser.add_argument("--log", type=Path, help="optional new text file")
    args = parser.parse_args()
    text = run(args.case, args.seed)
    if args.log:
        with args.log.open("x", encoding="utf-8") as stream:
            stream.write(text + "\n")
    print(text)


if __name__ == "__main__":
    main()
