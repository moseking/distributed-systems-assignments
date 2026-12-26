"""Global integer versions are allocated by ONE serialized coordinator."""
from dataclasses import dataclass, asdict
import hashlib
import json
import math


class VersionConflict(RuntimeError):
    pass


@dataclass(frozen=True)
class KVRecord:
    key: str
    value: str | None
    version_number: int
    is_tombstone: bool
    timestamp: float
    update_id: str
    origin_replica: str = 'COORDINATOR'

    def __post_init__(self):
        if not isinstance(self.key, str) or not self.key or not self.update_id:
            raise ValueError("Nonempty key and update_id required")
        if type(self.version_number) is not int or self.version_number < 1:
            raise ValueError("Version must be a positive integer")
        if type(self.is_tombstone) is not bool or not math.isfinite(self.timestamp) or self.timestamp < 0:
            raise ValueError("Invalid record metadata")
        if self.is_tombstone and self.value is not None:
            raise ValueError("Tombstone value must be null")
        if not self.is_tombstone and not isinstance(self.value, str):
            raise ValueError("PUT values must be strings")

    @property
    def fingerprint(self):
        # timestamp is informational; receiver clocks never decide precedence.
        fields = (self.key, self.value, self.version_number, self.is_tombstone,
                  self.update_id, self.origin_replica)
        return hashlib.sha256(json.dumps(fields, ensure_ascii=False).encode('utf8')).hexdigest()

    def to_dict(self):
        return {**asdict(self), 'operation_type': 'DELETE' if self.is_tombstone else 'PUT'}

    @classmethod
    def from_dict(cls, data):
        return cls(**{k: data[k] for k in cls.__dataclass_fields__})


def newest(records):
    """Highest version, with explicit rejection of equal-version disagreement."""
    chosen = None
    versions = {}
    for record in records:
        if record is None: continue
        if record.version_number in versions and versions[record.version_number] != record.fingerprint:
            raise VersionConflict(f"Conflicting content at version {record.version_number}")
        versions[record.version_number] = record.fingerprint
        if chosen is None or record.version_number > chosen.version_number:
            chosen = record
    return chosen
