"""Each replica owns its own random-peer thread; no central convergence loop."""
import random
import threading
from models.kv_record import KVRecord
from network.tcp_client import rpc, TransportError, RemoteError
from services.anti_entropy import differences


class GossipService:
    def __init__(self, state, config, trace):
        self.state, self.config, self.trace = state, config, trace
        self.enabled = config.gossip_enabled
        self.random = random.Random(config.cluster_id + state.replica_id)
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.periodic, name='gossip-'+state.replica_id, daemon=True)
        self.round_lock = threading.Lock()

    def choose_peer(self):
        return self.random.choice([p for p in self.config.endpoints if p != self.state.replica_id])

    def exchange(self, peer, mode='push-pull'):
        if peer == self.state.replica_id or peer not in self.config.endpoints:
            raise ValueError('Peer must be a different cluster member')
        if mode not in ('push','pull','push-pull'): raise ValueError('Unknown gossip mode')
        with self.round_lock:
            with self.state.lock:
                self.state.stats['rounds'] += 1; self.state.stats['last_peer'] = peer
            self.trace.emit('GOSSIP', f'{self.state.replica_id} initiates {mode} with {peer}')
            try:
                endpoint = self.config.endpoints[peer]
                local_digest = self.state.digest()
                remote = rpc(endpoint, {'op':'digest','summary':local_digest}, self.config.timeout)
                push_keys, pull_keys = differences(local_digest, remote['digest'])
                self.trace.emit('MISSING', f'push={push_keys}, pull={pull_keys}')
                sent, received = 0, 0
                if mode in ('push','push-pull') and push_keys:
                    records = [self.state.get(k).to_dict() for k in push_keys]
                    result = rpc(endpoint, {'op':'apply_batch','records':records}, self.config.timeout)
                    sent = result['applied']
                if mode in ('pull','push-pull') and pull_keys:
                    result = rpc(endpoint, {'op':'fetch','keys':pull_keys}, self.config.timeout)
                    for data in result['records']:
                        received += self.state.apply(KVRecord.from_dict(data)) == 'applied'
                with self.state.lock: self.state.stats['successes'] += 1
                self.trace.emit('SYNC', f'{peer}: sent={sent}, received={received}')
                return {'peer':peer,'mode':mode,'missing_push':push_keys,'missing_pull':pull_keys,
                        'sent':sent,'received':received}
            except Exception:
                with self.state.lock: self.state.stats['failures'] += 1
                self.trace.emit('FAILURE', f'Gossip to {peer} failed; thread can retry later')
                raise

    def periodic(self):
        while not self.stop.wait(self.config.gossip_interval):
            if not self.enabled: continue
            try:
                self.exchange(self.choose_peer())
            except (TransportError, RemoteError, RuntimeError, ValueError):
                continue

    def close(self):
        self.stop.set()
        if self.thread.is_alive(): self.thread.join(timeout=self.config.timeout * 4 + 1)
