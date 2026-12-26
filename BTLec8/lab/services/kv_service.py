"""Replica RPC dispatch. Administrative controls are for a trusted local lab."""
import os
import time
from models.kv_record import KVRecord
from services.anti_entropy import differences


class KVService:
    def __init__(self, state, config, gossip, trace):
        self.state, self.config, self.gossip, self.trace = state, config, gossip, trace
        self.server = None
        self.delay = 0.0

    def dispatch(self, req):
        op = req.get('op')
        if op not in ('ping','shutdown','set_delay','set_gossip') and self.delay:
            time.sleep(self.delay)
        if op == 'ping':
            return {'replica_id':self.state.replica_id,'pid':os.getpid(),'cluster_id':self.config.cluster_id}
        if op == 'read':
            record = self.state.get(req['key'])
            self.trace.emit('READ', f'{req["key"]}: '+(f'v{record.version_number}' if record else 'missing'))
            return {'replica_id':self.state.replica_id,'record':record.to_dict() if record else None}
        if op == 'write':
            record = KVRecord.from_dict(req['record'])
            status = self.state.apply(record)
            accepted = status in ('applied','duplicate')
            if accepted: self.trace.emit('ACK', f'Write ACK {record.key} Ver {record.version_number}')
            return {'replica_id':self.state.replica_id,'ack':accepted,'update_id':record.update_id,
                    'version_number':record.version_number,'fingerprint':record.fingerprint,'status':status}
        if op == 'snapshot': return {**self.state.snapshot(), 'pid':os.getpid(),'events':self.trace.tail()}
        if op == 'digest':
            digest = self.state.digest()
            missing_here = differences(digest,req['summary'])[1] if 'summary' in req else []
            return {'digest':digest,'missing_here':missing_here}
        if op == 'fetch':
            return {'records':[r.to_dict() for k in req['keys'] if (r:=self.state.get(k)) is not None]}
        if op == 'apply_batch':
            applied = sum(self.state.apply(KVRecord.from_dict(r)) == 'applied' for r in req['records'])
            return {'replica_id':self.state.replica_id,'applied':applied}
        if op == 'gossip': return self.gossip.exchange(req['peer'],req.get('mode','push-pull'))
        if op == 'set_gossip':
            self.gossip.enabled = bool(req['enabled']); return {'enabled':self.gossip.enabled}
        if op == 'set_delay':
            delay = float(req['seconds'])
            if not 0 <= delay <= 5: raise ValueError('delay must be 0..5 seconds')
            self.delay = delay; return {'delay':self.delay}
        if op == 'cleanup':
            return self.state.cleanup(req['key'],req['version'],req['acknowledgers'],
                                      self.config.cleanup_seconds,self.config.max_sync_delay)
        if op == 'shutdown':
            if req.get('cluster_id') != self.config.cluster_id: raise ValueError('Wrong cluster owner')
            self.gossip.stop.set(); self.server.stop_async(); return {'stopping':True}
        raise ValueError('Unknown operation: '+str(op))
