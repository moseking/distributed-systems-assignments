"""Causally complete replica state with idempotent write application."""
from config import REPLICA_IDS
from models.vector_clock import VectorClock
from models.write_set import WriteSet


class DependencyError(RuntimeError):
    pass


class Replica:
    def __init__(self, replica_id, trace):
        if replica_id not in REPLICA_IDS:
            raise ValueError("Unknown replica")
        self.replica_id = replica_id
        self.trace = trace
        self.clock = VectorClock()
        self.applied = {}
        self.data = {}
        self.winners = {}
        self.available = True
        self.sync_status = "idle"

    def create_write(self, client_id, key, value):
        """Create and apply a local write; ACK is emitted later by the proxy."""
        if not self.available:
            raise ConnectionError(f"{self.replica_id} unavailable")
        index = REPLICA_IDS.index(self.replica_id)
        stamp = self.clock.increment(index)
        write = WriteSet(f"{self.replica_id}:{stamp.values[index]}", client_id,
                         self.replica_id, key, value, stamp, self.clock)
        self.apply(write)
        return write

    def apply(self, write):
        """Apply once, only after dependency closure; never merge unseen history."""
        if not self.available:
            raise ConnectionError(f"{self.replica_id} unavailable")
        if write.write_id in self.applied:
            if self.applied[write.write_id] != write:
                raise ValueError("Conflicting payload for an existing write ID")
            self.trace.emit(self.replica_id, f"Duplicate {write.write_id} ignored")
            return False
        i = REPLICA_IDS.index(write.origin)
        if not self.clock.dominates(write.dependencies) or write.timestamp.values[i] != self.clock.values[i] + 1:
            raise DependencyError(f"Missing dependencies for {write.write_id}")
        self.applied[write.write_id] = write
        winner = self.winners.get(write.key)
        if winner is None or write.rank > winner.rank:
            self.winners[write.key] = write
            self.data[write.key] = write.value
        self.clock = self.clock.join(write.timestamp)
        self.trace.emit(self.replica_id, f"Applied {write.write_id}; State Updated to {self.clock}")
        return True

    def read(self, key):
        if not self.available:
            raise ConnectionError(f"{self.replica_id} unavailable")
        return self.data.get(key), self.clock

    def snapshot(self):
        return {"clock": self.clock.values, "data": dict(self.data),
                "applied": sorted(self.applied), "available": self.available,
                "sync_status": self.sync_status}
