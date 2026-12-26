"""One immutable update and its causal context (the clock BEFORE the write)."""
from dataclasses import dataclass
from config import REPLICA_IDS, VECTOR_SIZE
from models.vector_clock import VectorClock


@dataclass(frozen=True)
class WriteSet:
    write_id: str
    client_id: str
    origin: str
    key: str
    value: str
    timestamp: VectorClock
    dependencies: VectorClock

    def __post_init__(self):
        if self.origin not in REPLICA_IDS:
            raise ValueError("Unknown origin")
        if len(self.timestamp.values) != VECTOR_SIZE or len(self.dependencies.values) != VECTOR_SIZE:
            raise ValueError("Replica timestamps require three components")
        if not all(isinstance(x, str) and x for x in (self.write_id, self.client_id, self.key)):
            raise ValueError("IDs and key must be nonempty strings")
        if not isinstance(self.value, str):
            raise ValueError("This simulator stores string values")
        i = REPLICA_IDS.index(self.origin)
        if self.timestamp != self.dependencies.increment(i):
            raise ValueError("Timestamp must increment only its origin over dependencies")
        if self.write_id != f"{self.origin}:{self.timestamp.values[i]}":
            raise ValueError("Write ID must match its unique origin dot")

    @property
    def rank(self):
        """Stable conflict rule; causal successors always have a larger sum."""
        return (sum(self.timestamp.values), self.origin, self.write_id)
