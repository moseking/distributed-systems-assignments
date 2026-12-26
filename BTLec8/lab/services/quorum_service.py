"""Single-coordinator, serialized version allocation and configurable voting."""
from pathlib import Path
import json
import threading
import time
import uuid
from config import IDS
from models.kv_record import KVRecord, newest
from network.tcp_client import rpc, TransportError, RemoteError


class AckCollector:
    def __init__(self, record, allowed=IDS):
        self.record = record
        self.allowed = set(allowed)
        self.ids = set()

    def add(self, expected_id, response):
        valid = (expected_id in self.allowed and response.get('replica_id') == expected_id
                 and response.get('ack') is True and response.get('update_id') == self.record.update_id
                 and response.get('version_number') == self.record.version_number
                 and response.get('fingerprint') == self.record.fingerprint)
        if not valid or expected_id in self.ids: return False
        self.ids.add(expected_id); return True


class VersionSequencer:
    """Durable counter only; actual key/value records remain on replicas."""
    def __init__(self, path):
        self.path = Path(path)
        self.value = json.loads(self.path.read_text())['last_version'] if self.path.exists() else 0

    def next(self):
        self.value += 1
        tmp = self.path.with_suffix('.tmp')
        tmp.write_text(json.dumps({'last_version':self.value}), encoding='utf8')
        tmp.replace(self.path)
        return self.value


class QuorumService:
    def __init__(self, config, trace, sender=rpc):
        self.config, self.trace, self.sender = config, trace, sender
        self.lock = threading.RLock()
        self.versions = VersionSequencer(Path(config.run_dir)/'version_counter.json')

    def _voters(self, key, targets):
        """Check the entire route before allocating a version or contacting a voter."""
        if not isinstance(key, str) or not key:
            raise ValueError("A nonempty key is required")
        if targets is None:
            return list(self.config.endpoints)
        if not isinstance(targets, (list, tuple)) or not targets:
            raise ValueError("Expected a nonempty list of replicas")
        for rid in targets:
            if not isinstance(rid, str) or rid not in self.config.endpoints:
                raise ValueError(f"Unknown replica {rid}")
        return list(dict.fromkeys(targets))

    def write(self, key, value=None, delete=False, targets=None):
        with self.lock:
            voters = self._voters(key, targets)
            if not delete and not isinstance(value, str):
                raise ValueError("PUT values must be strings")
            record = KVRecord(key, None if delete else value, self.versions.next(), delete,
                              time.time(), uuid.uuid4().hex)
            self.trace.emit('CLIENT', f'{"DELETE" if delete else "Write"} {key}={value!r} Ver {record.version_number} NW={self.config.nw}')
            votes = AckCollector(record, self.config.endpoints)
            failures, contacted = {}, []
            for rid in voters:
                contacted.append(rid)
                try:
                    response = self.sender(self.config.endpoints[rid], {'op':'write','record':record.to_dict()}, self.config.timeout)
                    if votes.add(rid,response): self.trace.emit(rid, f'Write ACK Ver {record.version_number}')
                    else: failures[rid] = 'invalid, duplicate, or stale ACK'
                except (TransportError, RemoteError) as error:
                    failures[rid] = str(error); self.trace.emit('FAILURE', f'{rid}: {error}')
                if len(votes.ids) >= self.config.nw: break
            committed = len(votes.ids) >= self.config.nw
            outcome = 'COMMITTED' if committed else 'INDETERMINATE'
            self.trace.emit('QUORUM', f'Write {outcome}: {len(votes.ids)}/{self.config.nw} unique ACKs')
            return {'committed':committed,'outcome':outcome,'record':record.to_dict(),
                    'acks':sorted(votes.ids),'failures':failures,'contacted':contacted,
                    'uncontacted':[r for r in self.config.endpoints if r not in contacted]}

    def read(self, key, targets=None):
        with self.lock:
            responses, failures = {}, {}
            for rid in self._voters(key, targets):
                try:
                    result = self.sender(self.config.endpoints[rid], {'op':'read','key':key}, self.config.timeout)
                    if result.get('replica_id') != rid: raise TransportError('Wrong replica identity')
                    record = KVRecord.from_dict(result['record']) if result['record'] else None
                    if record is not None and record.key != key:
                        raise TransportError('Vote for the wrong key')
                    responses[rid] = record
                    self.trace.emit('READ_VOTE', f'{rid}: '+(f'Ver {responses[rid].version_number}' if responses[rid] else 'Ver 0/missing'))
                except (TransportError, RemoteError) as error:
                    failures[rid] = str(error)
                if len(responses) >= self.config.nr: break
            if len(responses) < self.config.nr:
                self.trace.emit('QUORUM', f'Read FAILED {len(responses)}/{self.config.nr}')
                return {'success':False,'status':'QUORUM_UNAVAILABLE','responses':list(responses),'failures':failures}
            chosen = newest(responses.values())
            status = 'NOT_FOUND' if chosen is None else ('DELETED' if chosen.is_tombstone else 'FOUND')
            self.trace.emit('QUORUM', f'Read {status}; Selected latest version '+str(chosen.version_number if chosen else 0))
            return {'success':True,'status':status,'record':chosen.to_dict() if chosen else None,
                    'responses':{k:r.to_dict() if r else None for k,r in responses.items()},'failures':failures}
