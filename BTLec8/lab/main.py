"""Socket client for a launcher-managed cluster; no local substitute replica data."""
import argparse
import json
from pathlib import Path
from launcher import ROOT, load_manifest
from network.tcp_client import rpc, TransportError, RemoteError


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--manifest',type=Path,default=ROOT/'logs'/'cluster.json')
    sub=p.add_subparsers(dest='command',required=True)
    sub.add_parser('status')
    w=sub.add_parser('write'); w.add_argument('key'); w.add_argument('value'); w.add_argument('--targets',nargs='+')
    r=sub.add_parser('read'); r.add_argument('key'); r.add_argument('--targets',nargs='+')
    de=sub.add_parser('delete'); de.add_argument('key'); de.add_argument('--targets',nargs='+')
    from config import IDS
    g=sub.add_parser('gossip'); g.add_argument('source',choices=IDS); g.add_argument('peer',choices=IDS); g.add_argument('--mode',choices=['push','pull','push-pull'],default='push-pull')
    cl=sub.add_parser('cleanup'); cl.add_argument('key'); cl.add_argument('version',type=int)
    en=sub.add_parser('periodic'); en.add_argument('state',choices=['on','off'])
    args=p.parse_args(); config=load_manifest(args.manifest)
    data=vars(args).copy(); data.pop('manifest'); command=data.pop('command'); data['op']=command
    try:
        if command=='gossip':
            source=data.pop('source'); result=rpc(config.endpoints[source],data,config.timeout*5+1)
        elif command=='periodic':
            result={k:rpc(ep,{'op':'set_gossip','enabled':args.state=='on'},config.timeout) for k,ep in config.endpoints.items()}
        else: result=rpc(config.coordinator,data,config.timeout*8+2)
        print(json.dumps(result,ensure_ascii=False,indent=2))
        return 2 if any(result.get(k) is False for k in ('success','committed','safe')) else 0
    except (TransportError,RemoteError) as error:
        print(json.dumps({'error':str(error)},ensure_ascii=False)); return 2


if __name__=='__main__': raise SystemExit(main())
