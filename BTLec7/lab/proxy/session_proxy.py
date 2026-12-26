"""MR and RYW remain distinct validations, even when both need repair."""
from dataclasses import dataclass, field
from models.vector_clock import VectorClock


@dataclass
class Session:
    client_id: str
    v_read: VectorClock = field(default_factory=VectorClock)
    v_write: VectorClock = field(default_factory=VectorClock)


@dataclass(frozen=True)
class Validation:
    monotonic_reads: bool
    read_your_writes: bool

    @property
    def allowed(self):
        return self.monotonic_reads and self.read_your_writes


class ConsistencyViolation(RuntimeError):
    def __init__(self, validation):
        super().__init__(f"MR={validation.monotonic_reads}, RYW={validation.read_your_writes}")
        self.validation = validation


class SessionProxy:
    def __init__(self, client_id, replicas, synchronizer, trace):
        if not client_id:
            raise ValueError("client_id required")
        self.session = Session(client_id)
        self.replicas = replicas
        self.synchronizer = synchronizer
        self.trace = trace
        self.read_count = 0

    def validate(self, replica):
        """Pure check: neither session history nor replica is changed here."""
        return Validation(replica.clock.dominates(self.session.v_read),
                          replica.clock.dominates(self.session.v_write))

    def write(self, replica_id, key, value):
        target = self.replicas[replica_id]
        self.trace.emit("CLIENT", f"Write ({key} = {value!r}) -> Sent to Server {replica_id}")
        # Carry client context to prevent dropping dependencies on a routed write.
        required = self.session.v_read.join(self.session.v_write)
        if not target.clock.dominates(required):
            self.synchronizer.recover(target, required)
        write = target.create_write(self.session.client_id, key, value)
        # The local operation has completed; this is the synchronous ACK boundary.
        self.session.v_write = self.session.v_write.join(write.timestamp)
        self.trace.emit(replica_id, f"Write ACK {write.write_id} | Client V_write updated to {self.session.v_write}")
        return write

    def read(self, replica_id, key, auto_sync=True):
        target = self.replicas[replica_id]
        self.trace.emit("SYSTEM", f"Routing Client Read to {replica_id}... Clock = {target.clock}")
        validation = self.validate(target)
        self.trace.emit("PROXY", f"Validation MR={validation.monotonic_reads} (V_read={self.session.v_read}); RYW={validation.read_your_writes} (V_write={self.session.v_write})")
        if not validation.allowed:
            self.trace.emit("PROXY", f"Validation Failed! {replica_id} is stale for this session")
            if not auto_sync:
                raise ConsistencyViolation(validation)
            required = self.session.v_read.join(self.session.v_write)
            self.synchronizer.recover(target, required)
            validation = self.validate(target)
            if not validation.allowed:
                raise ConsistencyViolation(validation)
            self.trace.emit("PROXY", "Re-validation MR=True; RYW=True")
        value, observed = target.read(key)
        self.session.v_read = self.session.v_read.join(observed)
        self.read_count += 1
        self.trace.emit(replica_id, f"Read R{self.read_count} Executed -> Returns {value!r}; V_read={self.session.v_read}")
        return value
