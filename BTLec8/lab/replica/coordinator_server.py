"""One coordinator per cluster. It persists version order, not replica values."""
import argparse
import os
from config import ClusterConfig
from network.tcp_server import RPCServer
from network.tcp_client import rpc, TransportError, RemoteError
from services.quorum_service import QuorumService
from services.tombstone_service import safe_cleanup
from services.tracing import Trace


def main():
    p=argparse.ArgumentParser(); p.add_argument('--config',required=True); args=p.parse_args()
    config=ClusterConfig.load(args.config); trace=Trace('COORDINATOR'); quorum=QuorumService(config,trace)
    server=None
    def dispatch(req):
        op=req.get('op')
        if op=='ping': return {'pid':os.getpid(),'cluster_id':config.cluster_id,'rules':config.rules,'nr':config.nr,'nw':config.nw}
        if op=='write': return quorum.write(req['key'],req['value'],targets=req.get('targets'))
        if op=='delete': return quorum.write(req['key'],delete=True,targets=req.get('targets'))
        if op=='read': return quorum.read(req['key'],targets=req.get('targets'))
        if op=='cleanup':
            with quorum.lock: return safe_cleanup(config,req['key'],req['version'])
        if op=='status':
            states={}
            for rid,endpoint in config.endpoints.items():
                try: states[rid]=rpc(endpoint,{'op':'snapshot'},config.timeout)
                except (TransportError,RemoteError) as error: states[rid]={'unavailable':str(error)}
            logical=[{k:(r['version_number'],r['is_tombstone'],r['value'],r['update_id'])
                      for k,r in s.get('records',{}).items()} for s in states.values()]
            return {'states':states,'converged':all('unavailable' not in s for s in states.values()) and all(x==logical[0] for x in logical),
                    'nr':config.nr,'nw':config.nw,'rules':config.rules,'events':trace.tail()}
        if op=='shutdown':
            if req.get('cluster_id') != config.cluster_id: raise ValueError('Wrong cluster owner')
            server.stop_async(); return {'stopping':True}
        raise ValueError('Unknown coordinator operation')
    with RPCServer(config.coordinator,dispatch,timeout=5) as server:
        trace.emit('START',f'NR={config.nr} NW={config.nw} rules={config.rules}')
        server.serve_forever(poll_interval=0.05)


if __name__=='__main__': main()
