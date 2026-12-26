"""Each process owns this store and lock; nothing is shared between replicas."""
import threading
import time
from models.kv_record import newest, VersionConflict
from models.tombstone import DeletionFence


class ReplicaState:
    def __init__(self, replica_id, members, emit=lambda *args: None, clock=time.monotonic):
        self.replica_id = replica_id
        self.members = set(members)
        self.emit = emit
        self.clock = clock
        self.lock = threading.RLock()
        self.records = {}
        self.fences = {}
        self.delete_received_at = {}
        self.stats = {'rounds':0, 'successes':0, 'failures':0, 'last_peer':None}

    def logical(self):
        with self.lock:
            merged = {k:f.record() for k,f in self.fences.items()}
            for k,r in self.records.items(): merged[k] = newest([merged.get(k), r])
            return merged

    def get(self, key):
        return self.logical().get(key)

    def digest(self):
        return {k:{'version_number':r.version_number, 'fingerprint':r.fingerprint}
                for k,r in self.logical().items()}

    def apply(self, record):
        with self.lock:
            current = self.get(record.key)
            if current and current.version_number == record.version_number:
                if current.fingerprint != record.fingerprint:
                    raise VersionConflict(f"{record.key} equal-version payload conflict")
                return 'duplicate'
            if current and current.version_number > record.version_number:
                self.emit('STALE_REJECTED', f'{record.key} v{record.version_number} < v{current.version_number}')
                return 'stale'
            self.records[record.key] = record
            if record.is_tombstone:
                self.delete_received_at[record.key] = self.clock()
            else:
                self.delete_received_at.pop(record.key, None)
            self.emit('APPLY', f'{record.key} v{record.version_number} '+('DELETED' if record.is_tombstone else repr(record.value)))
            return 'applied'

    def cleanup(self, key, version, acknowledgers, retention, max_delay):
        """Require fixed-membership receipt proof, local age, policy bound AND fence."""
        with self.lock:
            record = self.records.get(key)
            if record is None and key in self.fences and self.fences[key].version_number == version:
                return {'compacted':False, 'already_compacted':True, 'fence':self.fences[key].to_dict()}
            if not record or not record.is_tombstone or record.version_number != version:
                return {'compacted':False, 'reason':'no matching full tombstone'}
            age = self.clock() - self.delete_received_at[key]
            if retention <= max_delay:
                return {'compacted':False, 'reason':'retention must exceed configured sync-delay assumption'}
            if age < retention:
                return {'compacted':False, 'reason':'retention not elapsed', 'age':age}
            if set(acknowledgers) != self.members:
                return {'compacted':False, 'reason':'not all fixed members confirmed deletion'}
            self.fences[key] = DeletionFence.from_record(record)
            del self.records[key]
            del self.delete_received_at[key]
            self.emit('TOMBSTONE', f'Compacted {key} v{version}; deletion fence retained')
            return {'compacted':True, 'fence':self.fences[key].to_dict()}

    def snapshot(self):
        with self.lock:
            return {'replica_id':self.replica_id,
                    'records':{k:r.to_dict() for k,r in self.logical().items()},
                    'body_count':len(self.records),
                    'fences':{k:f.to_dict() for k,f in self.fences.items()},
                    'gossip':dict(self.stats)}
