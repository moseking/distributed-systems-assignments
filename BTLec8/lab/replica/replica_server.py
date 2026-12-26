"""Run one independent replica listener and one periodic gossip thread."""
import argparse
from config import ClusterConfig
from models.replica_state import ReplicaState
from network.tcp_server import RPCServer
from services.gossip_service import GossipService
from services.kv_service import KVService
from services.tracing import Trace


def main():
    parser=argparse.ArgumentParser(); parser.add_argument('--config',required=True); parser.add_argument('--id',required=True)
    args=parser.parse_args(); config=ClusterConfig.load(args.config)
    trace=Trace(args.id)
    state=ReplicaState(args.id, config.endpoints, trace.emit)
    gossip=GossipService(state,config,trace)
    service=KVService(state,config,gossip,trace)
    with RPCServer(config.endpoints[args.id],service.dispatch) as server:
        service.server=server
        gossip.thread.start()
        trace.emit('START', f'TCP={config.endpoints[args.id]} interval={config.gossip_interval}s')
        try: server.serve_forever(poll_interval=0.05)
        finally: gossip.close(); trace.emit('STOP','Gossip stopped; listener closing')


if __name__=='__main__': main()
