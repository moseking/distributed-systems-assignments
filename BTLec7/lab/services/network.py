"""Synchronous in-memory links with real delay, timeout and partition injection."""
import time
from math import isfinite
from config import DEFAULT_DELAY_SECONDS, DEFAULT_TIMEOUT_SECONDS


class NetworkError(RuntimeError):
    pass


class Network:
    def __init__(self, trace, delay=DEFAULT_DELAY_SECONDS,
                 timeout=DEFAULT_TIMEOUT_SECONDS, sleeper=time.sleep):
        if not isfinite(delay) or not isfinite(timeout) or delay < 0 or timeout <= 0:
            raise ValueError("Finite delay >= 0 and timeout > 0 required")
        self.trace = trace
        self.delay = delay
        self.timeout = timeout
        self.sleeper = sleeper
        self.blocked = set()
        self.transfers = []

    def _wait(self, duration):
        """Enforce a minimum elapsed delay even with a coarse Windows timer."""
        if self.sleeper is time.sleep:
            deadline = time.monotonic() + duration
            remaining = duration
            while remaining > 0:
                self.sleeper(remaining)
                remaining = deadline - time.monotonic()
        else:
            # Injected sleepers record simulated waits without wall-clock looping.
            self.sleeper(duration)

    def transfer(self, source, target, write_id):
        if not source.available or not target.available or (source.replica_id, target.replica_id) in self.blocked:
            raise NetworkError("Replica or link unavailable")
        if self.delay > self.timeout:
            self._wait(self.timeout)
            raise NetworkError("Write-set transfer timed out")
        self.trace.emit("NETWORK", f"Delay {self.delay:.3f}s: {source.replica_id} -> {target.replica_id}")
        self._wait(self.delay)
        write = source.applied[write_id]
        self.transfers.append((source.replica_id, target.replica_id, write_id))
        return write
