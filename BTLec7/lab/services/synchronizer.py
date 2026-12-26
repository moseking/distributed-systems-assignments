"""Fetch missing prefix updates, respecting dependencies and donor failures."""
from config import REPLICA_IDS
from services.network import NetworkError


class SynchronizationError(RuntimeError):
    pass


class Synchronizer:
    def __init__(self, replicas, network, trace):
        self.replicas = replicas
        self.network = network
        self.trace = trace

    def missing_ids(self, target, required):
        """Expand the missing per-origin prefixes, not a scalar clock difference."""
        target.clock._check(required)
        return [f"{origin}:{seq}"
                for i, origin in enumerate(REPLICA_IDS)
                for seq in range(target.clock.values[i] + 1, required.values[i] + 1)]

    def recover(self, target, required):
        target.sync_status = "syncing"
        try:
            # Inventories are local simulation metadata; payloads must cross Network.
            pending = {}
            for write_id in self.missing_ids(target, required):
                errors = []
                for donor in self.replicas.values():
                    if donor is target or write_id not in donor.applied:
                        continue
                    try:
                        self.trace.emit("PROXY", f"Fetching missing Write Set {write_id} from {donor.replica_id} -> {target.replica_id}")
                        pending[write_id] = self.network.transfer(donor, target, write_id)
                        break
                    except NetworkError as error:
                        errors.append(str(error))
                if write_id not in pending:
                    raise SynchronizationError(f"Cannot fetch {write_id}: {errors or ['no donor']}")
            while pending:
                ready = [w for w in pending.values() if target.clock.dominates(w.dependencies)]
                if not ready:
                    raise SynchronizationError("Missing causal dependency closure")
                for write in sorted(ready, key=lambda w: w.rank):
                    target.apply(write)
                    del pending[write.write_id]
            if not target.clock.dominates(required):
                raise SynchronizationError("Post-repair clock validation failed")
            target.sync_status = "synced"
            self.trace.emit("PROXY", f"Recovery complete: {target.replica_id} clock {target.clock}")
        except (SynchronizationError, ConnectionError, ValueError, RuntimeError) as error:
            target.sync_status = "failed"
            self.trace.emit("PROXY", f"Recovery failed: {error}; no stale read returned")
            if isinstance(error, SynchronizationError):
                raise
            raise SynchronizationError(str(error)) from error
