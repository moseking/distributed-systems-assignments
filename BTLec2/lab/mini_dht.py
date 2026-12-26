"""Mini Chord-style DHT registry and messaging node.

Run one process for each node.  A node registers its logical name, routes
records using an 8-bit finger table, and keeps a replica at its successor.
The logical name is the stable address: registering it again replaces the
old IP/port endpoint.

Example (one PowerShell terminal per node, then a fourth for the client):
  python mini_dht.py node --name an --port 5101
  python mini_dht.py node --name binh --port 5102 --bootstrap 127.0.0.1:5101
  python mini_dht.py node --name chi --port 5103 --bootstrap 127.0.0.1:5101
  python mini_dht.py send --via 127.0.0.1:5101 --to chi --message "Xin chao"
"""

from __future__ import annotations

import argparse
import hashlib
import json
import socket
import socketserver
import threading
import time
from bisect import bisect_left
from dataclasses import dataclass, asdict
from typing import Any

M = 8
RING_SIZE = 1 << M
# Connect failures must leave time for a secondary lookup and the return path.
CONNECT_TIMEOUT = 0.4
REPLICA_TIMEOUT = 1.0
HOP_TIMEOUT = 3.0
CLIENT_TIMEOUT = 6.0


def node_id(name: str) -> int:
    """Map a stable logical name into the identifier ring [0, 255]."""
    return int(hashlib.sha1(name.encode("utf-8")).hexdigest(), 16) % RING_SIZE


def in_interval(value: int, start: int, end: int, inclusive_end: bool = True) -> bool:
    """Return whether value lies on the clockwise ring interval (start, end]."""
    if start < end:
        return start < value <= end if inclusive_end else start < value < end
    if start > end:
        return value > start or value <= end if inclusive_end else value > start or value < end
    return inclusive_end  # A one-node ring owns the whole identifier space.


def parse_address(address: str) -> tuple[str, int]:
    host, raw_port = address.rsplit(":", 1)
    return host, int(raw_port)


def request(address: str, payload: dict[str, Any], *, timeout: float = CLIENT_TIMEOUT) -> dict[str, Any]:
    """Make one newline-delimited JSON request to another DHT node."""
    host, port = parse_address(address)
    with socket.create_connection((host, port), timeout=CONNECT_TIMEOUT) as sock:
        sock.settimeout(timeout)
        with sock.makefile("rwb") as stream:
            stream.write((json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8"))
            stream.flush()
            raw = stream.readline()
    if not raw:
        raise ConnectionError(f"No reply from {address}")
    return json.loads(raw.decode("utf-8"))


@dataclass(frozen=True)
class Peer:
    name: str
    host: str
    port: int
    id: int
    updated_at: float

    @property
    def address(self) -> str:
        return f"{self.host}:{self.port}"


@dataclass(frozen=True)
class Routing:
    """Immutable data plane. Rebuild this only after a membership update."""

    previous: Peer
    # Only store the last exponent in each run pointing to the same node.
    fingers: tuple[tuple[int, Peer], ...]
    second: Peer

    @property
    def successor(self) -> Peer:
        return self.fingers[0][1]

    def choices(self, me: Peer, key: int):
        """Prefer the closest preceding finger, then try shorter live jumps."""
        if in_interval(key, me.id, self.successor.id):
            yield self.successor, 0
            return
        seen = {me.name}
        for i, peer in reversed(self.fingers):
            if peer.name not in seen and in_interval(peer.id, me.id, key, False):
                seen.add(peer.name)
                yield peer, i
        # Bypass a failed intermediate successor, never skip the owner on writes.
        if self.second.name not in seen:
            yield self.second, None


class Directory:
    """Use the full membership list only to build local routing state and for PEERS."""

    def __init__(self, me: Peer) -> None:
        self.me = me
        self.peers: dict[str, Peer] = {}
        self.primary: dict[str, dict[str, Any]] = {}
        self.replica: dict[str, dict[str, Any]] = {}
        self.lock = threading.RLock()
        self.merge_peers([asdict(me)])

    def merge_peers(self, raw_peers: list[dict[str, Any]]) -> None:
        with self.lock:
            updated = self.peers.copy()
            for raw in raw_peers:
                peer = Peer(**raw)
                if peer.id != node_id(peer.name):
                    raise ValueError("Peer ID does not match the logical name")
                old = updated.get(peer.name)
                if old is None or peer.updated_at > old.updated_at:
                    updated[peer.name] = peer
            if updated == self.peers:
                return
            ordered = sorted(updated.values(), key=lambda p: p.id)
            ids = [p.id for p in ordered]
            if len(set(ids)) != len(ids):
                raise ValueError("8-bit node ID collision. Choose another node name.")
            n = len(ids)
            pos = ids.index(self.me.id)
            fingers = []
            for i in range(M):
                start = (self.me.id + (1 << i)) % RING_SIZE
                peer = ordered[bisect_left(ids, start) % n]
                if fingers and fingers[-1][1] == peer:
                    fingers[-1] = (i, peer)
                else:
                    fingers.append((i, peer))
            self.routing = Routing(ordered[pos - 1], tuple(fingers), ordered[(pos + 2) % n])
            self.peers = updated

    def peer_list(self) -> list[Peer]:
        with self.lock:
            return sorted(self.peers.values(), key=lambda p: p.id)

    def finger_table(self) -> list[dict[str, Any]]:
        """Expand the compact routing table for display only."""
        rows = []
        for last, peer in self.routing.fingers:
            for i in range(len(rows), last + 1):
                start = (self.me.id + (1 << i)) % RING_SIZE
                rows.append({"index": i, "start": start, "node": asdict(peer)})
        return rows

    def save(self, record: dict[str, Any], *, replica: bool) -> bool:
        with self.lock:
            store = self.replica if replica else self.primary
            old = store.get(record["name"])
            if old and old["version"] > record["version"]:
                return False
            store[record["name"]] = record
            return True


class NodeService:
    def __init__(self, name: str, host: str, port: int, bootstrap: str | None) -> None:
        self.peer = Peer(name=name, host=host, port=port, id=node_id(name), updated_at=time.time())
        self.directory = Directory(self.peer)
        self.bootstrap = bootstrap

    def start(self) -> None:
        """Join through a live peer after binding the local listening socket."""
        if self.bootstrap and self.bootstrap != self.peer.address:
            reply = request(self.bootstrap, {"op": "JOIN", "peer": asdict(self.peer)})
            if not reply.get("ok"):
                raise ValueError(reply.get("error", "JOIN failed"))
            self.directory.merge_peers(reply["peers"])
            for peer in self.directory.peer_list():
                if peer.name == self.peer.name or peer.address == self.bootstrap:
                    continue
                try:
                    request(peer.address, {"op": "JOIN", "peer": asdict(self.peer)})
                except OSError:
                    continue
            self.recover_records()
        # A restart with a new --host republishes this node under the same name.
        self.handle({"op": "REGISTER", "name": self.peer.name, "endpoint": self.peer.address})

    def recover_records(self) -> None:
        """Pull keys from the old owner and refresh the predecessor's replica on join."""
        routes = self.directory.routing
        for neighbor in {routes.previous, routes.successor}:
            if neighbor.name == self.peer.name:
                continue
            try:
                reply = request(neighbor.address, {"op": "SYNC", "peer": self.peer.name})
            except OSError:
                continue
            for record in reply.get("primary", []):
                if in_interval(node_id(record["name"]), routes.previous.id, self.peer.id):
                    self.directory.save(record, replica=False)
            for record in reply.get("replica", []):
                self.directory.save(record, replica=True)

    def sync(self, joining: str) -> dict[str, Any]:
        """Only adjacent nodes exchange primary records and copies."""
        with self.directory.lock:
            rt = self.directory.routing
            if joining not in {rt.previous.name, rt.successor.name}:
                return {"ok": False, "error": "Not a ring neighbor"}
            primary, replica = [], []
            for record in self.directory.primary.values():
                key = node_id(record["name"])
                if in_interval(key, rt.previous.id, self.peer.id):
                    if joining == rt.successor.name:
                        replica.append(record)
                elif joining == rt.previous.name:
                    primary.append(record)
                    self.directory.save(record, replica=True)
            if joining == rt.previous.name:
                primary.extend(self.directory.replica.values())
            return {"ok": True, "primary": primary, "replica": replica}

    def route(self, op: str, key: int, payload: dict[str, Any],
              visited: list[str] | None = None) -> dict[str, Any]:
        """Resolve locally or via cached fingers, without scanning the member list."""
        visited = list(visited or [])
        me = self.peer
        if me.name in visited or len(visited) >= RING_SIZE:
            return {"ok": False, "error": "Routing loop", "visited": visited}
        visited.append(me.name)
        rt = self.directory.routing
        if in_interval(key, rt.previous.id, me.id):
            return self.handle_local(op, payload, visited, rt.successor)
        packet = {"op": op, "key": key, "payload": payload, "visited": visited}
        failed = []
        for peer, index in rt.choices(me, key):
            if peer.name in visited:
                continue
            try:
                reply = request(peer.address, packet, timeout=HOP_TIMEOUT)
            except OSError:
                failed.append(peer.name)
                continue
            hop = {"from": me.name, "to": peer.name, "finger": index}
            if failed:
                hop["skipped"] = failed
            reply.setdefault("hops", []).insert(0, hop)
            return reply

        # Only a read can use a replica. Never acknowledge a failed STORE as success.
        if (op == "LOOKUP" and rt.successor.name in failed
                and in_interval(key, me.id, rt.successor.id)):
            backup = {"op": "LOOKUP_REPLICA", "payload": payload, "visited": visited}
            try:
                if rt.second.name == me.name:
                    reply = self.handle(backup)
                else:
                    reply = request(rt.second.address, backup, timeout=REPLICA_TIMEOUT)
                reply["failed_owner"] = rt.successor.name
                return reply
            except OSError:
                failed.append(rt.second.name)
        return {"ok": False, "error": "No live route", "failed": failed, "visited": visited}

    def handle_local(self, op: str, payload: dict[str, Any],
                     visited: list[str], successor: Peer) -> dict[str, Any]:
        if op == "STORE":
            record = payload["record"]
            if not self.directory.save(record, replica=False):
                return {"ok": False, "error": "Older version", "visited": visited}
            copied_to = None
            if successor.name != self.peer.name:
                try:
                    ack = request(successor.address, {"op": "STORE_REPLICA", "record": record},
                                  timeout=REPLICA_TIMEOUT)
                    if ack.get("ok"):
                        copied_to = successor.name
                except OSError:
                    pass
            return {"ok": True, "owner": self.peer.name, "replica_at": copied_to, "visited": visited}
        if op == "LOOKUP":
            with self.directory.lock:
                record = self.directory.primary.get(payload["name"])
            return {"ok": record is not None, "record": record, "owner": self.peer.name,
                    "visited": visited, "replica": False}
        raise ValueError(f"Invalid routed operation: {op}")

    def handle(self, message: dict[str, Any]) -> dict[str, Any]:
        op = message.get("op")
        if op == "JOIN":
            self.directory.merge_peers([message["peer"]])
            # Return the complete view so a node can make a finger table immediately.
            return {"ok": True, "peers": [asdict(peer) for peer in self.directory.peer_list()]}
        if op == "SYNC":
            return self.sync(message["peer"])
        if op == "PEERS":
            return {"ok": True, "peers": [asdict(peer) for peer in self.directory.peer_list()],
                    "fingers": self.directory.finger_table(),
                    "compact_entries": len(self.directory.routing.fingers)}
        if op == "REGISTER":
            name = message["name"]
            host, port = parse_address(message["endpoint"])
            if not name.strip() or not host or not 1 <= port <= 65535:
                raise ValueError("Invalid name or endpoint")
            record = {"name": name, "endpoint": f"{host}:{port}", "version": time.time()}
            return self.route("STORE", node_id(name), {"record": record})
        if op in {"STORE", "LOOKUP"}:
            return self.route(op, int(message["key"]), message["payload"], message.get("visited"))
        if op == "STORE_REPLICA":
            return {"ok": self.directory.save(message["record"], replica=True)}
        if op == "LOOKUP_REPLICA":
            with self.directory.lock:
                record = self.directory.replica.get(message["payload"]["name"])
            visited = list(message.get("visited", []))
            if not visited or visited[-1] != self.peer.name:
                visited.append(self.peer.name)
            return {"ok": record is not None, "record": record, "owner": self.peer.name,
                    "replica": True, "visited": visited}
        if op == "DELIVER":
            print(f"\n[Message from {message.get('from', 'unknown')}] {message['message']}", flush=True)
            return {"ok": True}
        return {"ok": False, "error": f"Unknown operation {op}"}


class JsonHandler(socketserver.StreamRequestHandler):
    def handle(self) -> None:
        try:
            raw = self.rfile.readline()
            answer = self.server.service.handle(json.loads(raw.decode("utf-8")))  # type: ignore[attr-defined]
        except Exception as exc:  # Server must always send one valid JSON error response.
            answer = {"ok": False, "error": str(exc)}
        self.wfile.write((json.dumps(answer, ensure_ascii=False) + "\n").encode("utf-8"))


class ThreadedServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


def run_node(args: argparse.Namespace) -> None:
    server = ThreadedServer((args.host, args.port), JsonHandler)
    service = NodeService(args.name, args.host, server.server_address[1], args.bootstrap)
    server.service = service  # type: ignore[attr-defined]
    try:
        service.start()
    except Exception:
        server.server_close()
        raise
    print(f"Node {args.name} | id={service.peer.id} | endpoint={service.peer.address}")
    print("Finger table:")
    for row in service.directory.finger_table():
        print(f"  start={row['start']:3d} -> {row['node']['name']} ({row['node']['id']})")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nNode stopped")
    finally:
        server.server_close()


def run_register(args: argparse.Namespace) -> None:
    reply = request(args.via, {"op": "REGISTER", "name": args.name, "endpoint": args.endpoint})
    if not reply.get("ok"):
        raise SystemExit(f"Registration failed: {reply}")
    print(json.dumps(reply, ensure_ascii=False, indent=2))


def run_send(args: argparse.Namespace) -> None:
    reply = request(args.via, {"op": "LOOKUP", "key": node_id(args.to), "payload": {"name": args.to}})
    if not reply.get("ok") or not reply.get("record"):
        raise SystemExit(f"Cannot find logical name '{args.to}': {reply}")
    endpoint = reply["record"]["endpoint"]
    delivery = request(endpoint, {"op": "DELIVER", "from": args.sender, "message": args.message})
    print(json.dumps({"lookup": reply, "delivery": delivery}, ensure_ascii=False, indent=2))


def run_peers(args: argparse.Namespace) -> None:
    reply = request(args.via, {"op": "PEERS"})
    print(json.dumps(reply, ensure_ascii=False, indent=2))


def main() -> None:
    parser = argparse.ArgumentParser(description="Mini Chord DHT registry and messaging client")
    sub = parser.add_subparsers(dest="command", required=True)
    node = sub.add_parser("node", help="start a DHT node")
    node.add_argument("--name", required=True)
    node.add_argument("--host", default="127.0.0.1")
    node.add_argument("--port", required=True, type=int)
    node.add_argument("--bootstrap", help="existing node host:port")
    node.set_defaults(func=run_node)
    reg = sub.add_parser("register", help="publish or update a logical name")
    reg.add_argument("--via", required=True, help="any DHT node host:port")
    reg.add_argument("--name", required=True, help="stable logical name")
    reg.add_argument("--endpoint", required=True, help="current recipient host:port")
    reg.set_defaults(func=run_register)
    send = sub.add_parser("send", help="resolve then send a message")
    send.add_argument("--via", required=True, help="any DHT node host:port")
    send.add_argument("--to", required=True, help="recipient logical name")
    send.add_argument("--message", required=True)
    send.add_argument("--sender", default="client")
    send.set_defaults(func=run_send)
    peers = sub.add_parser("peers", help="show peers and finger table")
    peers.add_argument("--via", required=True)
    peers.set_defaults(func=run_peers)
    args = parser.parse_args()
    try:
        args.func(args)
    except (OSError, ValueError) as exc:
        raise SystemExit(f"{args.command} failed: {exc}") from exc


if __name__ == "__main__":
    main()
