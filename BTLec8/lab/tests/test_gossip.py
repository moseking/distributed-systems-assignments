from config import ClusterConfig, IDS
from models.replica_state import ReplicaState
from models.kv_record import VersionConflict
from services.gossip_service import GossipService
from services.anti_entropy import differences
from services.tracing import Trace
from tests.common import RecordedTest, case, record, work_path


class GossipUnitTests(RecordedTest):
    def service(self):
        c=ClusterConfig.create(work_path('gossip'))
        return GossipService(ReplicaState('S1',IDS),c,Trace('TEST'))

    @case('T15','Random peer selection','choose 100 peers for S1','all four other IDs reached with deterministic test seed')
    def test_random(self):
        s=self.service(); s.random.seed(7); picks=[s.choose_peer() for _ in range(100)]
        self.assertEqual(set(picks),set(IDS)-{'S1'}); self.seen(counts={k:picks.count(k) for k in IDS})

    @case('T16','Never select self','1000 draws and explicit gossip S1->S1','self absent; explicit self exchange rejected')
    def test_no_self(self):
        s=self.service(); picks=[s.choose_peer() for _ in range(1000)]
        self.assertNotIn('S1',picks)
        with self.assertRaises(ValueError): s.exchange('S1')
        self.seen(draws=1000,self_selected=False)

    @case('T20','Missing metadata detection','local x v2; remote y v1','push x, pull y')
    def test_missing(self):
        a,b=ReplicaState('S1',IDS),ReplicaState('S2',IDS)
        a.apply(record(2,key='x')); b.apply(record(1,key='y'))
        result=differences(a.digest(),b.digest()); self.assertEqual(result,(['x'],['y']))
        self.seen(push=result[0],pull=result[1])

    @case('T48','Digest same-version conflict','same version, different fingerprints','VersionConflict before payload exchange')
    def test_digest_conflict(self):
        a={'x':{'version_number':1,'fingerprint':'a'}}; b={'x':{'version_number':1,'fingerprint':'b'}}
        with self.assertRaises(VersionConflict): differences(a,b)
        self.seen(error='VersionConflict')
