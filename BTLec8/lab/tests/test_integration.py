import socket
import time
import uuid
from config import IDS
from launcher import Cluster
from network.tcp_client import rpc, RemoteError, TransportError
from tests.common import RecordedTest, case, record, work_path


class ProcessIntegrationTests(RecordedTest):
    @classmethod
    def setUpClass(cls):
        cls.cluster=Cluster(run_dir=work_path('tcp_cluster'),gossip_enabled=False,
                            cleanup_seconds=0.15,max_sync_delay=0.05).start()

    @classmethod
    def tearDownClass(cls): cls.cluster.close()

    def setUp(self):
        super().setUp(); self.c=self.cluster; self.key=self._testMethodName+'_'+uuid.uuid4().hex[:6]
        for name in IDS:
            if self.c.processes[name].poll() is not None: self.c.restart_node(name)
            self.c.node(name,{'op':'set_gossip','enabled':False})
            self.c.node(name,{'op':'set_delay','seconds':0})

    def put(self,key=None,**kwargs): return self.c.request({'op':'write','key':key or self.key,'value':'Bob',**kwargs})
    def status(self): return self.c.request({'op':'status'})
    def value(self,node,key=None): return self.c.node(node,{'op':'read','key':key or self.key})['record']
    def sync(self,source,peer,mode='push-pull'): return self.c.node(source,{'op':'gossip','peer':peer,'mode':mode})
    def inject(self,node,r): return self.c.node(node,{'op':'write','record':r.to_dict()})

    @case('T06','Write success','five processes, NW=3','three actual ACKs; committed true','integration')
    def test_06_write(self):
        r=self.put(); self.assertTrue(r['committed']); self.assertEqual(len(r['acks']),3)
        self.seen(result=r)

    @case('T07','Write failure','stop S3/S4/S5, NW=3','only two ACKs; not committed, INDETERMINATE','integration')
    def test_07_write_failure(self):
        for n in ['S3','S4','S5']: self.c.stop_node(n)
        r=self.put(); self.assertFalse(r['committed']); self.assertEqual(len(r['acks']),2)
        self.assertEqual(r['outcome'],'INDETERMINATE'); self.seen(result=r)

    @case('T08','Read quorum success','write then read S4/S5/S1','three responses, choose Bob from newest','integration')
    def test_08_read(self):
        w=self.put(); r=self.c.request({'op':'read','key':self.key,'targets':['S4','S5','S1']})
        self.assertTrue(r['success']); self.assertEqual(r['record']['version_number'],w['record']['version_number'])
        self.assertEqual(r['record']['value'],'Bob'); self.seen(result=r)

    @case('T09','Read failure','stop three nodes, NR=3','QUORUM_UNAVAILABLE, no arbitrary value returned','integration')
    def test_09_read_failure(self):
        self.put()
        for n in ['S3','S4','S5']: self.c.stop_node(n)
        r=self.c.request({'op':'read','key':self.key}); self.assertFalse(r['success']); self.assertNotIn('record',r)
        self.seen(result=r)

    @case('T12','Replica timeout','S1 responds after0.7s; timeout0.4s','S1 not counted; quorum succeeds via S2/S3/S4','integration')
    def test_12_timeout(self):
        self.c.node('S1',{'op':'set_delay','seconds':0.7})
        r=self.put(); self.assertTrue(r['committed']); self.assertNotIn('S1',r['acks']); self.assertIn('S1',r['failures'])
        self.seen(result=r)

    @case('T13','Replica unavailable','stop S1','connection failure recorded; S2/S3/S4 provide quorum','integration')
    def test_13_unavailable(self):
        self.c.stop_node('S1'); r=self.put()
        self.assertTrue(r['committed']); self.assertIn('S1',r['failures']); self.seen(result=r)

    @case('T17','Push synchronization over TCP','S1 has x; S2 missing','S1 pushes x to S2','integration')
    def test_17_push(self):
        r=record(1,key=self.key); self.inject('S1',r); result=self.sync('S1','S2','push')
        self.assertEqual(self.value('S2')['value'],'Bob'); self.assertIn(self.key,result['missing_push'])
        self.seen(exchange=result,received=self.value('S2'))

    @case('T18','Pull synchronization over TCP','S2 has x; S1 missing','S1 pulls x from S2','integration')
    def test_18_pull(self):
        self.inject('S2',record(1,key=self.key)); result=self.sync('S1','S2','pull')
        self.assertEqual(self.value('S1')['value'],'Bob'); self.assertIn(self.key,result['missing_pull'])
        self.seen(exchange=result,received=self.value('S1'))

    @case('T19','Bidirectional push-pull','S1 has A, S2 has B','both keys available on both processes after one round','integration')
    def test_19_push_pull(self):
        a,b=self.key+'a',self.key+'b'; self.inject('S1',record(key=a)); self.inject('S2',record(key=b))
        result=self.sync('S1','S2')
        self.assertIsNotNone(self.value('S1',b)); self.assertIsNotNone(self.value('S2',a))
        self.seen(exchange=result,S1_B=self.value('S1',b),S2_A=self.value('S2',a))

    @case('T21','Missing payload transferred','new key only at S3','metadata lists key; S4 receives matching update_id','integration')
    def test_21_transfer(self):
        r=record(key=self.key); self.inject('S3',r); result=self.sync('S3','S4')
        self.assertIn(self.key,result['missing_push']); self.assertEqual(self.value('S4')['update_id'],r.update_id)
        self.seen(exchange=result,received=self.value('S4'))

    @case('T22','Periodic gossip default2s','enable five per-process gossip threads; fresh S1 key','without manual gossip, five nodes receive key; rounds increment','integration')
    def test_22_periodic(self):
        self.assertEqual(self.c.config.gossip_interval,2.0)
        self.inject('S1',record(key=self.key))
        before={n:self.c.node(n,{'op':'snapshot'})['gossip']['rounds'] for n in IDS}
        for n in IDS: self.c.node(n,{'op':'set_gossip','enabled':True})
        deadline=time.monotonic()+16; start=time.monotonic()
        while time.monotonic()<deadline:
            if all(self.value(n) for n in IDS): break
            time.sleep(0.15)
        states={n:self.c.node(n,{'op':'snapshot'}) for n in IDS}
        self.assertTrue(all(self.key in s['records'] for s in states.values()))
        self.assertTrue(any(states[n]['gossip']['rounds']>before[n] for n in IDS))
        self.seen(interval=2.0,elapsed=time.monotonic()-start,stats={n:s['gossip'] for n,s in states.items()})

    @case('T23','Replica convergence','write quorum, then gossip to stale S4/S5','five identical versions/values/update IDs','integration')
    def test_23_convergence(self):
        self.put(); self.sync('S1','S4'); self.sync('S1','S5')
        records=[self.value(n) for n in IDS]; self.assertTrue(all(r==records[0] for r in records))
        self.seen(records=records)

    @case('T24','Replica recovery','stop S5, write, restart empty S5, gossip','new PID; S5 recovers Bob via TCP','integration')
    def test_24_recovery(self):
        old=self.c.processes['S5'].pid; self.c.stop_node('S5'); self.put(); self.c.restart_node('S5')
        self.assertIsNone(self.value('S5')); result=self.sync('S5','S1','pull')
        self.assertEqual(self.value('S5')['value'],'Bob'); self.assertNotEqual(old,self.c.processes['S5'].pid)
        self.seen(old_pid=old,new_pid=self.c.processes['S5'].pid,exchange=result)

    @case('T25','Gossip network interruption','stop S4, ask S1 to gossip to S4','RemoteError; failed round logged, S1 remains alive','integration')
    def test_25_interruption(self):
        self.c.stop_node('S4')
        with self.assertRaises(RemoteError): self.sync('S1','S4')
        stats=self.c.node('S1',{'op':'snapshot'})['gossip']; self.assertGreater(stats['failures'],0)
        self.seen(error='RemoteError',stats=stats)

    @case('T28','Tombstone propagation','PUT then DELETE via coordinator; gossip S3->S4','S4 DELETED at delete version','integration')
    def test_28_delete_gossip(self):
        self.put(); d=self.c.request({'op':'delete','key':self.key}); self.sync('S3','S4')
        r=self.value('S4'); self.assertTrue(r['is_tombstone']); self.assertEqual(r['version_number'],d['record']['version_number'])
        self.seen(record=r)

    @case('T34','Five independent replica processes','PING all S1..S5','five distinct non-parent PIDs and TCP endpoints','integration')
    def test_34_processes(self):
        import os
        pids={n:self.c.node(n,{'op':'ping'})['pid'] for n in IDS}
        self.assertEqual(len(set(pids.values())),5); self.assertNotIn(os.getpid(),pids.values())
        self.seen(pids=pids,endpoints=self.c.config.endpoints)

    @case('T35','Client uses coordinator socket','client RPC write','coordinator allocates version; replicas own acknowledged records','integration')
    def test_35_client(self):
        r=self.put(); self.assertTrue(r['committed'])
        self.assertEqual(self.value(r['acks'][0])['update_id'],r['record']['update_id'])
        self.seen(result=r,coordinator_pid=self.c.processes['COORDINATOR'].pid)

    @case('T36','Quorum across selected independent replicas','targets S1/S2/S5','ACK IDs match selected three processes','integration')
    def test_36_targets(self):
        r=self.put(targets=['S1','S2','S5']); self.assertEqual(r['acks'],['S1','S2','S5'])
        self.assertIsNone(self.value('S3')); self.assertIsNone(self.value('S4')); self.seen(result=r)

    @case('T37','Read quorum with mixed versions','write Bob vA, write New vB; read includes stale S4/S5','highest vB chosen','integration')
    def test_37_read_latest(self):
        first=self.put(); second=self.c.request({'op':'write','key':self.key,'value':'New'})
        r=self.c.request({'op':'read','key':self.key,'targets':['S4','S5','S1']})
        self.assertGreater(second['record']['version_number'],first['record']['version_number'])
        self.assertEqual(r['record']['value'],'New'); self.seen(result=r)

    @case('T38','Stale replica synchronization','write only quorum, verify S4 missing, gossip','S4 receives latest; verified via independent read','integration')
    def test_38_stale(self):
        self.put(); before=self.value('S4'); self.assertIsNone(before); result=self.sync('S3','S4')
        self.assertEqual(self.value('S4')['value'],'Bob'); self.seen(before=before,after=self.value('S4'),exchange=result)

    @case('T39','Gossip belongs to independent replica processes','S1/S2 exchange missing key','different PIDs; sent payload present at peer','integration')
    def test_39_process_gossip(self):
        self.inject('S1',record(key=self.key)); result=self.sync('S1','S2')
        a=self.c.node('S1',{'op':'snapshot'}); b=self.c.node('S2',{'op':'snapshot'})
        self.assertNotEqual(a['pid'],b['pid']); self.assertIn(self.key,b['records']); self.seen(pids=[a['pid'],b['pid']],exchange=result)

    @case('T40','Delete propagates to all five','write/delete at quorum then gossip to S4/S5','all five hold DELETE, no Bob','integration')
    def test_40_delete_all(self):
        self.put(); d=self.c.request({'op':'delete','key':self.key})
        for n in ['S4','S5']: self.sync('S3',n)
        rs=[self.value(n) for n in IDS]; self.assertTrue(all(r['is_tombstone'] for r in rs))
        self.seen(delete_version=d['record']['version_number'],records=rs)

    @case('T41','Read after DELETE','write/delete, read quorum','status DELETED; tombstone retained in returned metadata','integration')
    def test_41_read_deleted(self):
        self.put(); self.c.request({'op':'delete','key':self.key})
        r=self.c.request({'op':'read','key':self.key}); self.assertEqual(r['status'],'DELETED')
        self.assertTrue(r['record']['is_tombstone']); self.assertIsNone(r['record']['value']); self.seen(result=r)

    @case('T42','Full logical state convergence','all accumulated test keys; two full push-pull sweeps','coordinator snapshots verify complete logical equality','integration')
    def test_42_full_convergence(self):
        for _ in range(2):
            for peer in IDS[1:]: self.sync('S1',peer)
        s=self.status(); self.assertTrue(s['converged'])
        self.seen(converged=s['converged'],key_counts={n:len(v['records']) for n,v in s['states'].items()})

    @case('T43','Unavailable nodes prevent quorum confirmation','stop S3/S4/S5 then write/read','write false and read false','integration')
    def test_43_quorum_failure(self):
        for n in ['S3','S4','S5']: self.c.stop_node(n)
        w=self.put(); r=self.c.request({'op':'read','key':self.key})
        self.assertFalse(w['committed']); self.assertFalse(r['success']); self.seen(write=w,read=r)

    @case('T44','Owned process shutdown and socket cleanup','start separate six-process cluster, close it','all exit; all six listening ports can be bound again','integration')
    def test_44_shutdown(self):
        c=Cluster(run_dir=work_path('shutdown'),gossip_enabled=False).start(); c.close()
        self.assertTrue(all(p.poll() is not None for p in c.processes.values()))
        bound=[]
        for ep in [c.config.coordinator,*c.config.endpoints.values()]:
            with socket.socket() as sock:
                sock.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1); sock.bind(tuple(ep)); bound.append(ep[1])
        self.seen(all_exited=True,rebound_ports=bound)

    @case('T54','Real socket equal-version conflict rejected','S1 key v1 Bob then v1 Alice','remote VersionConflict; Bob unchanged','integration')
    def test_54_conflict(self):
        self.inject('S1',record(key=self.key))
        with self.assertRaises(RemoteError) as ctx: self.inject('S1',record(key=self.key,value='Alice',uid='different'))
        self.assertEqual(ctx.exception.kind,'VersionConflict'); self.assertEqual(self.value('S1')['value'],'Bob')
        self.seen(error=ctx.exception.kind,record=self.value('S1'))

    @case('T55','All-member safe cleanup through sockets','delete, sync all, wait retention, cleanup','full tombstones compacted, fences remain; delayed old record rejected','integration')
    def test_55_safe_compaction(self):
        old=self.put()['record']; d=self.c.request({'op':'delete','key':self.key})['record']
        for n in ['S4','S5']: self.sync('S3',n)
        time.sleep(0.2)
        result=self.c.request({'op':'cleanup','key':self.key,'version':d['version_number']})
        self.assertTrue(result['safe']); self.assertTrue(all(v['compacted'] for v in result['results'].values()))
        retry=self.c.request({'op':'cleanup','key':self.key,'version':d['version_number']})
        self.assertTrue(retry['safe'])
        self.assertTrue(all(v['already_compacted'] for v in retry['results'].values()))
        reply=self.c.node('S4',{'op':'write','record':old}); self.assertFalse(reply['ack'])
        self.assertTrue(self.value('S4')['is_tombstone']); self.seen(cleanup=result,retry=retry,old_write_response=reply)

    @case('T56','Cleanup refused while a member lacks delete','DELETE at quorum; S4/S5 stale','safe=false; full tombstones retained','integration')
    def test_56_unsafe_cleanup(self):
        self.put(); d=self.c.request({'op':'delete','key':self.key})
        time.sleep(0.2)
        result=self.c.request({'op':'cleanup','key':self.key,'version':d['record']['version_number']})
        self.assertFalse(result['safe']); self.assertNotIn(self.key,self.c.node('S1',{'op':'snapshot'})['fences'])
        self.seen(cleanup=result)

    @case('T57','Two crashes still permit default quorum','stop S4/S5, NR=NW=3','write/read succeed with remaining three','integration')
    def test_57_two_crashes(self):
        for n in ['S4','S5']: self.c.stop_node(n)
        w=self.put(); r=self.c.request({'op':'read','key':self.key})
        self.assertTrue(w['committed']); self.assertTrue(r['success']); self.seen(write=w,read=r)

    @case('T58','Nonexistent key quorum read','new unique key with three valid missing responses','successful quorum, NOT_FOUND, no record','integration')
    def test_58_not_found(self):
        r=self.c.request({'op':'read','key':self.key}); self.assertEqual(r['status'],'NOT_FOUND')
        self.assertTrue(r['success']); self.assertIsNone(r['record']); self.seen(result=r)

    @case('T59','Gossip rejects a real digest conflict','S1 and S2 same key/version, different payload','VersionConflict surfaced; neither side silently overwritten','integration')
    def test_59_digest_conflict(self):
        self.inject('S1',record(key=self.key,value='A',uid='A'))
        self.inject('S2',record(key=self.key,value='B',uid='B'))
        with self.assertRaises(RemoteError) as ctx: self.sync('S1','S2')
        self.assertEqual(ctx.exception.kind,'VersionConflict')
        self.assertEqual(self.value('S1')['value'],'A'); self.assertEqual(self.value('S2')['value'],'B')
        self.seen(error=ctx.exception.kind,S1=self.value('S1'),S2=self.value('S2'))

    @case('T60','Cleanup refuses conflicted receipt metadata','same version DELETE on S1..S4 but PUT on S5','cleanup safe=false with conflict, full tombstone remains','integration')
    def test_60_cleanup_conflict(self):
        for node in IDS[:-1]: self.inject(node,record(100,key=self.key,delete=True,uid='delete'))
        self.inject('S5',record(100,key=self.key,value='old',uid='conflict'))
        time.sleep(0.2)
        r=self.c.request({'op':'cleanup','key':self.key,'version':100})
        self.assertFalse(r['safe']); self.assertIn('Conflicting',r['reason']); self.seen(cleanup=r)
