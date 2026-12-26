"""Fixed five-member localhost cluster; only quorum thresholds are tunable."""
from dataclasses import dataclass, asdict
from pathlib import Path
import json
import math
import socket
import uuid

IDS = tuple(f"S{i}" for i in range(1, 6))


@dataclass
class ClusterConfig:
    cluster_id: str
    endpoints: dict
    coordinator: list
    run_dir: str
    nr: int = 3
    nw: int = 3
    timeout: float = 0.4
    gossip_interval: float = 2.0
    gossip_enabled: bool = True
    cleanup_seconds: float = 10.0
    max_sync_delay: float = 4.0
    allow_unsafe: bool = False

    def __post_init__(self):
        if set(self.endpoints) != set(IDS):
            raise ValueError("Exactly S1..S5 required")
        if any(type(v) is not int or not 1 <= v <= len(IDS) for v in (self.nr, self.nw)):
            raise ValueError("NR/NW must be integer vote counts between 1 and 5")
        for t in (self.timeout, self.gossip_interval, self.cleanup_seconds, self.max_sync_delay):
            if type(t) not in (float, int) or not math.isfinite(t):
                raise ValueError("Cluster timers must be finite numbers")
        if self.timeout <= 0 or self.gossip_interval <= 0 or self.cleanup_seconds < 0 or self.max_sync_delay < 0:
            raise ValueError("Invalid timing configuration")
        if not self.rules['safe'] and not self.allow_unsafe:
            raise ValueError("Gifford rules failed; --allow-unsafe required for an experiment")

    @property
    def rules(self):
        rw = self.nr + self.nw > 5
        ww = 2 * self.nw > 5
        return {'read_write_overlap': rw, 'write_write_overlap': ww, 'safe': rw and ww}

    def save(self, path):
        Path(path).write_text(json.dumps(asdict(self), indent=2), encoding='utf8')

    @classmethod
    def load(cls, path):
        return cls(**json.loads(Path(path).read_text(encoding='utf8')))

    @classmethod
    def create(cls, run_dir, base_port=0, **kwargs):
        if type(base_port) is not int or not 0 <= base_port <= 65535 - len(IDS):
            raise ValueError("Use 0 for dynamic ports or a base port from 1 to 65530")
        if base_port:
            ports = list(range(base_port, base_port + 6))
        else:
            reservations = []
            try:
                for _ in range(6):
                    s = socket.socket(); s.bind(('127.0.0.1', 0)); reservations.append(s)
                ports = [s.getsockname()[1] for s in reservations]
            finally:
                for s in reservations: s.close()
        return cls(uuid.uuid4().hex, {k:['127.0.0.1',p] for k,p in zip(IDS,ports[1:])},
                   ['127.0.0.1',ports[0]], str(Path(run_dir).resolve()), **kwargs)
