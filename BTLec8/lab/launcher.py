"""Own and stop only the six processes created for this lab cluster."""
import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid
from config import ClusterConfig
from network.tcp_client import rpc, TransportError, RemoteError

ROOT = Path(__file__).resolve().parent


class Cluster:
    def __init__(self, run_dir=None, base_port=0, **options):
        self.run_dir = Path(run_dir or ROOT/'logs'/('run_'+uuid.uuid4().hex[:10])).resolve()
        self.config = ClusterConfig.create(self.run_dir,base_port=base_port,**options)
        self.run_dir.mkdir(parents=True, exist_ok=False)
        self.config_path = self.run_dir/'cluster.json'
        self.config.save(self.config_path)
        self.processes, self.outputs = {}, {}

    def _spawn(self, name):
        args = [sys.executable,'-m','replica.coordinator_server' if name=='COORDINATOR' else 'replica.replica_server',
                '--config',str(self.config_path)]
        if name!='COORDINATOR': args += ['--id',name]
        # Restart has a new log instead of erasing the stopped process's log.
        path=self.run_dir/(name+'_'+uuid.uuid4().hex[:6]+'.log')
        stream=path.open('w',encoding='utf8')
        env=dict(os.environ,PYTHONDONTWRITEBYTECODE='1',PYTHONIOENCODING='utf-8')
        proc=subprocess.Popen(args,cwd=ROOT,stdout=stream,stderr=subprocess.STDOUT,env=env,
                              creationflags=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0)
        self.processes[name]=proc; self.outputs[name]=stream
        endpoint=self.config.coordinator if name=='COORDINATOR' else self.config.endpoints[name]
        deadline=time.monotonic()+10
        while time.monotonic()<deadline:
            if proc.poll() is not None: raise RuntimeError(f'{name} exited; inspect {path}')
            try:
                ping=rpc(endpoint,{'op':'ping'},timeout=0.2)
                if ping['cluster_id']!=self.config.cluster_id or ping['pid']!=proc.pid:
                    raise RuntimeError('Port belongs to a different process/cluster')
                break
            except (TransportError,RemoteError): time.sleep(0.05)
        else: raise RuntimeError(f'{name} startup timed out')

    def start(self):
        try:
            for name in self.config.endpoints: self._spawn(name)
            self._spawn('COORDINATOR')
            return self
        except Exception:
            self.close(); raise

    def request(self, request, timeout=None):
        return rpc(self.config.coordinator,request,timeout or self.config.timeout*8+2)

    def node(self, name, request, timeout=None):
        return rpc(self.config.endpoints[name],request,timeout or self.config.timeout*5+1)

    def stop_node(self, name):
        proc=self.processes[name]
        if proc.poll() is None:
            endpoint=self.config.coordinator if name=='COORDINATOR' else self.config.endpoints[name]
            try: rpc(endpoint,{'op':'shutdown','cluster_id':self.config.cluster_id},timeout=0.5)
            except (TransportError,RemoteError): pass
            try: proc.wait(timeout=4)
            except subprocess.TimeoutExpired:
                proc.terminate(); proc.wait(timeout=3)
        stream=self.outputs.pop(name,None)
        if stream: stream.close()

    def restart_node(self, name):
        if self.processes[name].poll() is None: raise ValueError('Node still running')
        self._spawn(name)

    def close(self):
        if 'COORDINATOR' in self.processes: self.stop_node('COORDINATOR')
        for name in self.config.endpoints:
            if name in self.processes: self.stop_node(name)

    def __enter__(self): return self.start()
    def __exit__(self,*args): self.close()

    def manifest(self):
        return {'config':str(self.config_path),'cluster_id':self.config.cluster_id,
                'pids':{k:p.pid for k,p in self.processes.items()}}


def load_manifest(path):
    data=json.loads(Path(path).read_text(encoding='utf8'))
    config=ClusterConfig.load(data['config'])
    if data['cluster_id']!=config.cluster_id: raise ValueError('Manifest mismatch')
    return config


def stop_manifest(path):
    config=load_manifest(path)
    for endpoint in [config.coordinator,*config.endpoints.values()]:
        try:
            ping=rpc(endpoint,{'op':'ping'},0.3)
            if ping['cluster_id']==config.cluster_id:
                rpc(endpoint,{'op':'shutdown','cluster_id':config.cluster_id},0.5)
        except (TransportError,RemoteError): pass
    print('Owned cluster shutdown requests sent; processes close their listeners.')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action',choices=['run','start','stop'])
    parser.add_argument('--manifest',type=Path,default=ROOT/'logs'/'cluster.json')
    parser.add_argument('--base-port',type=int,default=18880)
    parser.add_argument('--nr',type=int,default=3); parser.add_argument('--nw',type=int,default=3)
    parser.add_argument('--timeout',type=float,default=0.4)
    parser.add_argument('--interval',type=float,default=2.0)
    parser.add_argument('--manual-gossip',action='store_true')
    parser.add_argument('--cleanup',type=float,default=10)
    parser.add_argument('--max-sync-delay',type=float,default=4)
    parser.add_argument('--allow-unsafe',action='store_true')
    args=parser.parse_args()
    if args.action=='stop': stop_manifest(args.manifest); return
    if args.manifest.exists():
        previous=load_manifest(args.manifest)
        try:
            ping=rpc(previous.coordinator,{'op':'ping'},0.2)
            if ping['cluster_id']==previous.cluster_id: raise RuntimeError('Existing cluster is still running')
        except (TransportError,RemoteError): pass
    cluster=Cluster(base_port=args.base_port,nr=args.nr,nw=args.nw,timeout=args.timeout,
                    gossip_interval=args.interval,gossip_enabled=not args.manual_gossip,
                    cleanup_seconds=args.cleanup,max_sync_delay=args.max_sync_delay,allow_unsafe=args.allow_unsafe)
    args.manifest.parent.mkdir(parents=True,exist_ok=True)
    cluster.start()
    try:
        args.manifest.write_text(json.dumps(cluster.manifest(),indent=2),encoding='utf8')
    except BaseException:
        cluster.close()
        raise
    print(json.dumps({'manifest':str(args.manifest),**cluster.manifest(),'rules':cluster.config.rules},indent=2),flush=True)
    if not cluster.config.rules['safe']: print('WARNING: experimental UNSAFE quorum; no Gifford overlap guarantee',flush=True)
    if args.action=='start':
        for stream in cluster.outputs.values(): stream.close()
        return
    print('Cluster running; Ctrl+C stops owned processes.',flush=True)
    try:
        while True: time.sleep(0.5)
    except KeyboardInterrupt: pass
    finally: cluster.close(); print('All owned processes stopped.',flush=True)


if __name__=='__main__': main()
