from dataclasses import replace
from pathlib import Path
from config import ClusterConfig, IDS
from models.kv_record import newest, VersionConflict
from services.quorum_service import AckCollector, VersionSequencer, QuorumService
from services.tracing import Trace
from tests.common import RecordedTest, case, record, work_path


class QuorumUnitTests(RecordedTest):
    def cfg(self,**kwargs): return ClusterConfig.create(work_path('cfg'),**kwargs)

    @case('T01','Quorum configuration validation','N=5 NR=3 NW=3','both overlap rules true')
    def test_config(self):
        rules=self.cfg().rules; self.assertTrue(rules['safe']); self.seen(rules=rules)

    @case('T02','Read-write overlap','NR=3 NW=3 N=5','3+3=6>5 true')
    def test_rw_pass(self):
        c=self.cfg(); self.assertTrue(c.rules['read_write_overlap']); self.seen(sum=c.nr+c.nw,N=5)

    @case('T03','Invalid read-write overlap','NR=2 NW=3 N=5','2+3<=5 rejected unless unsafe experiment')
    def test_rw_fail(self):
        with self.assertRaises(ValueError): self.cfg(nr=2,nw=3)
        c=self.cfg(nr=2,nw=3,allow_unsafe=True)
        self.assertFalse(c.rules['read_write_overlap']); self.seen(rejected=True,unsafe_rules=c.rules)

    @case('T04','Write-write overlap','NW=3 N=5','3>2.5 true')
    def test_ww_pass(self):
        c=self.cfg(); self.assertTrue(c.rules['write_write_overlap']); self.seen(nw=c.nw,half=2.5)

    @case('T05','Invalid write-write overlap','NR=4 NW=2','RW true; WW false, rejected by default')
    def test_ww_fail(self):
        with self.assertRaises(ValueError): self.cfg(nr=4,nw=2)
        c=self.cfg(nr=4,nw=2,allow_unsafe=True)
        self.assertTrue(c.rules['read_write_overlap']); self.assertFalse(c.rules['write_write_overlap'])
        self.seen(rules=c.rules)

    @case('T10','Highest version selection','records v1/v4/v2','select v4 without using wall-clock timestamp')
    def test_highest(self):
        r=newest([replace(record(1),timestamp=9999),record(4),record(2)])
        self.assertEqual(r.version_number,4); self.seen(selected=r.to_dict())

    @case('T11','Duplicate ACK prevention','same S1 ACK twice and forged identity','only one unique valid vote')
    def test_duplicate_ack(self):
        r=record(); c=AckCollector(r)
        ack={'replica_id':'S1','ack':True,'update_id':r.update_id,'version_number':r.version_number,'fingerprint':r.fingerprint}
        self.assertTrue(c.add('S1',ack)); self.assertFalse(c.add('S1',ack)); self.assertFalse(c.add('S2',ack))
        self.assertEqual(c.ids,{'S1'}); self.seen(unique_acks=sorted(c.ids))

    @case('T14','Version conflict detection','two different values with same version','VersionConflict; no arbitrary selection')
    def test_conflict(self):
        with self.assertRaises(VersionConflict): newest([record(),replace(record(),value='Alice')])
        self.seen(error='VersionConflict')

    @case('T45','Version counter survives coordinator reconstruction','allocate v1, reconstruct sequencer, allocate again','second version=2')
    def test_durable_sequence(self):
        path=work_path('counter'); path.mkdir()
        a=VersionSequencer(path/'version.json').next(); b=VersionSequencer(path/'version.json').next()
        self.assertEqual((a,b),(1,2)); self.seen(versions=[a,b])

    @case('T46','Equal-version identical update is not a conflict','same payload twice','one newest record returned')
    def test_same_update(self):
        r=record(); self.assertEqual(newest([r,r]),r); self.seen(version=newest([r,r]).version_number)

    @case('T47','Tunable quorum extremes','NR=1 NW=5 and NR=5 NW=3','both valid under equal votes')
    def test_extremes(self):
        result=[self.cfg(nr=1,nw=5).rules,self.cfg(nr=5,nw=3).rules]
        self.assertTrue(all(r['safe'] for r in result)); self.seen(configurations=result)
