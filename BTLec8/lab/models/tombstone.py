"""Payload compaction keeps a deletion fence; it does not forget deletion history."""
from dataclasses import dataclass, asdict
from models.kv_record import KVRecord


@dataclass(frozen=True)
class DeletionFence:
    key: str
    version_number: int
    update_id: str
    origin_replica: str

    @classmethod
    def from_record(cls, record):
        if not record.is_tombstone: raise ValueError("Only tombstones can be compacted")
        return cls(record.key, record.version_number, record.update_id, record.origin_replica)

    def record(self):
        return KVRecord(self.key, None, self.version_number, True, 0.0,
                        self.update_id, self.origin_replica)

    def to_dict(self):
        return asdict(self)
