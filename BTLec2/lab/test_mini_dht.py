"""Regression checks. Run with python -B -m unittest -v inside this directory."""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
import unittest
from dataclasses import asdict, replace
from pathlib import Path
from unittest.mock import patch

import mini_dht as dht


def peer(name, port):
    return dht.Peer(name, "127.0.0.1", port, dht.node_id(name), 1.0)


def owners():
    """Generate names with known IDs, without overriding the hashing function."""
    names = {}
    for i in range(10000):
        p = peer(f"node{i}", 6000 + i)
        names.setdefault(p.id, p)
        if len(names) == dht.RING_SIZE:
            return names
    raise RuntimeError("Not enough IDs for the routing test")


class RoutingTests(unittest.TestCase):
    def setUp(self):
        self.nodes = [peer("an", 5101), peer("binh", 5102), peer("chi", 5103)]

    def test_ring_boundaries(self):
        self.assertEqual([p.id for p in self.nodes], [40, 18, 30])
        self.assertTrue(dht.in_interval(255, 40, 18))
        self.assertTrue(dht.in_interval(18, 40, 18))
        self.assertFalse(dht.in_interval(40, 40, 18))
        self.assertTrue(dht.in_interval(0, 18, 18))

    def test_finger_rows_after_join(self):
        directory = dht.Directory(self.nodes[2])
        directory.merge_peers([asdict(p) for p in self.nodes])
        rows = directory.finger_table()
        self.assertEqual(len(directory.routing.fingers), 2)
        self.assertEqual([r["start"] for r in rows], [31, 32, 34, 38, 46, 62, 94, 158])
        self.assertEqual([r["node"]["name"] for r in rows], ["an"] * 4 + ["binh"] * 4)

    def test_collision_does_not_change_membership(self):
        p = self.nodes[0]
        other = next(n for n in (f"item{i}" for i in range(10000)) if dht.node_id(n) == p.id)
        directory = dht.Directory(p)
        with self.assertRaises(ValueError):
            directory.merge_peers([asdict(peer(other, 7000))])
        self.assertEqual(directory.peer_list(), [p])

    def test_stale_membership_and_record_rejected(self):
        directory = dht.Directory(self.nodes[0])
        new = replace(self.nodes[2], host="127.0.0.2", updated_at=2.0)
        directory.merge_peers([asdict(new), asdict(self.nodes[2])])
        self.assertEqual(directory.peers["chi"], new)
        record = dict(name="chi", endpoint=new.address, version=2)
        for replica in [True, False]:
            self.assertTrue(directory.save(record, replica=replica))
            self.assertFalse(directory.save(dict(record, version=1), replica=replica))

    def test_loop_stops(self):
        n = dht.NodeService("an", "127.0.0.1", 5101, None)
        self.assertFalse(n.route("LOOKUP", 30, {"name": "chi"}, ["an"])["ok"])

    def test_single_node_register_and_lookup(self):
        n = dht.NodeService("an", "127.0.0.1", 5101, None)
        self.assertTrue(n.handle({"op": "REGISTER", "name": "chi", "endpoint": "127.0.0.1:5103"})["ok"])
        self.assertEqual(n.route("LOOKUP", 30, {"name": "chi"})["owner"], "an")
        self.assertFalse(n.route("LOOKUP", 31, {"name": "unknown"})["ok"])

    def test_routing_uses_only_local_table(self):
        # On this sparse ring the closest preceding peer is NOT necessarily a finger.
        names = owners()
        members = [names[i] for i in (0, 12, 17, 18, 20, 32)]
        n = dht.NodeService(members[0].name, "127.0.0.1", 5101, None)
        n.directory.merge_peers([asdict(p) for p in members[1:]])
        with patch.object(n.directory, "peer_list", side_effect=AssertionError("scanned peers")), \
                patch.object(dht, "request", return_value={"ok": True}) as forward:
            result = n.route("LOOKUP", 20, {"name": members[4].name})
            self.assertEqual(forward.call_args.args[0], names[17].address)
            self.assertEqual(result["hops"][0]["finger"], 4)

    def test_all_keys_from_all_sources_on_uniform_rings(self):
        names = owners()
        for bits in range(1, dht.M + 1):
            size = 1 << bits
            gap = dht.RING_SIZE // size
            ring = {i: dht.Directory(names[i]) for i in range(0, dht.RING_SIZE, gap)}
            members = [asdict(v.me) for v in ring.values()]
            for node in ring.values():
                node.merge_peers(members)
                self.assertEqual(len(node.routing.fingers), bits)
            for src in ring:
                for key in range(dht.RING_SIZE):
                    owner = ((key + gap - 1) // gap * gap) % dht.RING_SIZE
                    at = src
                    hops = 0
                    while not dht.in_interval(key, ring[at].routing.previous.id, at):
                        next_peer, idx = next(ring[at].routing.choices(ring[at].me, key))
                        self.assertIsNotNone(idx)
                        at = next_peer.id
                        hops += 1
                        self.assertLessEqual(hops, bits)
                    self.assertEqual(at, owner)


class ProcessRing:
    """One independent Python process per node, only loopback endpoints."""

    def __init__(self):
        self.running = {}
        self.addresses = {}
        self.options = dict(cwd=Path(__file__).parent, stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            env=dict(os.environ, PYTHONUTF8="1", PYTHONDONTWRITEBYTECODE="1"),
                            text=True, encoding="utf8",
                            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        self.command = [sys.executable, "-B", "-u", "mini_dht.py"]

    def start(self, name, host="127.0.0.1", port=0):
        if name in self.running:
            raise ValueError("Already started")
        if not port:
            with socket.socket() as sock:
                sock.bind((host, 0))
                port = sock.getsockname()[1]
        args = ["node", "--name", name, "--host", host, "--port", str(port)]
        if self.running:
            args += ["--bootstrap", next(iter(self.addresses.values()))]
        proc = subprocess.Popen(self.command + args, **self.options)
        self.running[name] = proc
        address = f"{host}:{port}"
        self.addresses[name] = address
        end = time.monotonic() + 10
        while time.monotonic() < end:
            if proc.poll() is not None:
                raise RuntimeError(proc.communicate()[1])
            try:
                response = dht.request(address, {"op": "PEERS"})
                if response.get("ok"):
                    return address
            except OSError:
                time.sleep(0.03)
        raise TimeoutError(name)

    def stop(self, name):
        proc = self.running.pop(name)
        self.addresses.pop(name)
        if proc.poll() is None:
            proc.terminate()
        out, error = proc.communicate(timeout=5)
        if error:
            raise RuntimeError(error)
        return out

    def close(self):
        for name in list(self.running):
            self.stop(name)

    def cli(self, *args, fail=False):
        p = subprocess.run(self.command + list(args), **self.options, timeout=12)
        if fail:
            if not p.returncode:
                raise AssertionError("Command unexpectedly succeeded")
            return p.stderr.strip()
        if p.returncode:
            raise RuntimeError(p.stderr)
        return json.loads(p.stdout)


class SocketTests(unittest.TestCase):
    def setUp(self):
        self.net = ProcessRing()
        self.addCleanup(self.net.close)
        self.a = self.net.start("an")
        self.b = self.net.start("binh")
        self.c = self.net.start("chi")
        self.cli = self.net.cli

    def test_auto_publish_after_ip_change(self):
        args = ["send", "--via", self.b, "--to", "chi", "--message", "Xin chào Chi"]
        first = self.cli(*args)
        self.assertEqual(first["lookup"]["record"]["endpoint"], self.c)
        self.assertIn("Xin chào Chi", self.net.stop("chi"))
        new = self.net.start("chi", "127.0.0.2", int(self.c.split(":")[1]))
        second = self.cli(*args)
        self.assertEqual(second["lookup"]["record"]["endpoint"], new)
        self.assertTrue(second["delivery"]["ok"])
        self.assertIn("Xin chào Chi", self.net.stop("chi"))

    def test_primary_down_replica_delivers_without_false_write_success(self):
        args = ["register", "--via", self.a, "--name", "nhom", "--endpoint", self.c]
        reg = self.cli(*args)
        self.assertEqual((reg["owner"], reg["replica_at"]), ("binh", "chi"))
        self.net.stop("binh")
        reply = self.cli("send", "--via", self.a, "--to", "nhom", "--message", "backup")
        self.assertTrue(reply["lookup"]["replica"])
        self.assertEqual(reply["lookup"]["failed_owner"], "binh")
        self.assertTrue(reply["delivery"]["ok"])
        self.assertIn("Registration failed", self.cli(*args, fail=True))
        self.assertIn("backup", self.net.stop("chi"))

    def test_unavailable_intermediate_skipped(self):
        self.net.stop("binh")
        res = self.cli("send", "--via", self.a, "--to", "chi", "--message", "skip")
        self.assertIn("binh", res["lookup"]["hops"][0]["skipped"])
        self.assertIn("skip", self.net.stop("chi"))

    def test_dead_destination_not_reported_delivered(self):
        self.net.stop("chi")
        error = self.cli("send", "--via", self.b, "--to", "chi", "--message", "offline", fail=True)
        self.assertIn("send failed", error)

    def test_primary_rejoin_recovers_alias(self):
        self.cli("register", "--via", self.a, "--name", "nhom", "--endpoint", self.c)
        self.net.stop("binh")
        self.net.start("binh")
        reply = self.cli("send", "--via", self.a, "--to", "nhom", "--message", "restored")
        self.assertTrue(reply["delivery"]["ok"])
        self.assertFalse(reply["lookup"]["replica"])
        self.assertEqual(reply["lookup"]["owner"], "binh")

    def test_alias_moves_to_new_owner_on_join(self):
        # Pick an unused ID between chi (30) and an (40), then join at that ID.
        newcomer = owners()[35]
        alias = owners()[32].name
        reply = self.cli("register", "--via", self.b, "--name", alias, "--endpoint", self.c)
        self.assertEqual(reply["owner"], "an")
        self.net.start(newcomer.name)
        reply = self.cli("send", "--via", self.b, "--to", alias, "--message", "moved")
        self.assertEqual(reply["lookup"]["owner"], newcomer.name)
        self.assertIn("moved", self.net.stop("chi"))

    def test_both_ip_change_and_primary_failure(self):
        # Same user-facing send command before/after IP change, then fail the
        # directory owner while the destination and its replica remain online.
        args = ["send", "--via", self.a, "--to", "chi", "--message", "same name"]
        first = self.cli(*args)
        self.assertEqual(first["lookup"]["visited"], ["an", "binh", "chi"])
        self.assertEqual([h["finger"] for h in first["lookup"]["hops"]], [7, 0])
        self.net.stop("chi")
        new = self.net.start("chi", "127.0.0.2", int(self.c.split(":")[1]))
        self.assertEqual(self.cli(*args)["lookup"]["record"]["endpoint"], new)
        reg = self.cli("register", "--via", self.a, "--name", "nhom", "--endpoint", new)
        self.assertEqual(reg["replica_at"], "chi")
        self.net.stop("binh")
        out = self.cli("send", "--via", self.a, "--to", "nhom", "--message", "secondary")
        self.assertTrue(out["lookup"]["replica"])
        self.assertEqual(out["lookup"]["record"]["endpoint"], new)
        stdout = self.net.stop("chi")
        self.assertIn("same name", stdout)
        self.assertIn("secondary", stdout)


if __name__ == "__main__":
    unittest.main()
