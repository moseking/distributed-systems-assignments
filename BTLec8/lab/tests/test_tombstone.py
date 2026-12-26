from config import IDS
from models.replica_state import ReplicaState
from models.kv_record import VersionConflict
from tests.common import RecordedTest, case, record


class TombstoneUnitTests(RecordedTest):
    def setUp(self):
        super().setUp(); self.now=0.0
        self.s=ReplicaState('S1',IDS,clock=lambda:self.now)

    @case('T26','DELETE is an explicit record','Bob v1 then tombstone v2','key retained as logically deleted with null value')
    def test_create(self):
        self.s.apply(record()); self.s.apply(record(2,delete=True))
        r=self.s.get('x'); self.assertTrue(r.is_tombstone); self.assertIsNone(r.value)
        self.assertIn('x',self.s.records); self.seen(record=r.to_dict())

    @case('T27','Tombstone is newer','PUT v1 DELETE v2','2>1, newest returns tombstone')
    def test_version(self):
        self.s.apply(record()); self.s.apply(record(2,delete=True))
        self.assertEqual(self.s.get('x').version_number,2); self.seen(version=2)

    @case('T29','Old data cannot override tombstone','DELETE v2 then delayed Bob v1','stale rejected, remains DELETE v2')
    def test_no_old_override(self):
        self.s.apply(record(2,delete=True)); result=self.s.apply(record())
        self.assertEqual(result,'stale'); self.assertTrue(self.s.get('x').is_tombstone)
        self.seen(application=result,record=self.s.get('x').to_dict())

    @case('T30','Logical deletion persists','tombstone applied twice','duplicate is idempotent; key still logically deleted')
    def test_logical(self):
        t=record(2,delete=True); self.s.apply(t); status=self.s.apply(t)
        self.assertEqual(status,'duplicate'); self.assertTrue(self.s.get('x').is_tombstone)
        self.seen(status=status,deleted=self.s.get('x').is_tombstone)

    @case('T31','Retention expiration','retention=10, maxdelay=4; ages9 then11','before retained; after compacted with fence')
    def test_expiration(self):
        self.s.apply(record(2,delete=True)); self.now=9
        before=self.s.cleanup('x',2,IDS,10,4); self.now=11
        after=self.s.cleanup('x',2,IDS,10,4)
        self.assertFalse(before['compacted']); self.assertTrue(after['compacted'])
        self.assertNotIn('x',self.s.records); self.assertIn('x',self.s.fences)
        self.seen(before=before,after=after)

    @case('T32','Safe cleanup requires ALL receipts and timing policy','expired tombstone; missing S5 receipt or retention<=delay','both cleanup attempts refused')
    def test_cleanup_condition(self):
        self.s.apply(record(2,delete=True)); self.now=20
        a=self.s.cleanup('x',2,IDS[:-1],10,4); b=self.s.cleanup('x',2,IDS,4,4)
        self.assertFalse(a['compacted']); self.assertFalse(b['compacted'])
        self.seen(missing_member=a,bad_bound=b)

    @case('T33','No resurrection after compacted deletion synchronizes','compact DELETE v2; old Bob arrives; send fence to B','old rejected; both nodes deleted v2')
    def test_fence(self):
        self.s.apply(record(2,delete=True)); self.now=11; self.s.cleanup('x',2,IDS,10,4)
        self.assertEqual(self.s.apply(record()),'stale')
        b=ReplicaState('S2',IDS); b.apply(record()); b.apply(self.s.get('x'))
        self.assertTrue(b.get('x').is_tombstone); self.assertEqual(b.digest(),self.s.digest())
        self.seen(S1=self.s.snapshot(),S2=b.snapshot())

    @case('T49','Explicit new PUT may recreate a deleted key','DELETE v2 then PUT v3','v3 wins; old v1 still rejected')
    def test_recreate(self):
        self.s.apply(record(2,delete=True)); self.s.apply(record(3,value='new'))
        self.assertFalse(self.s.get('x').is_tombstone); self.assertEqual(self.s.apply(record()),'stale')
        self.seen(record=self.s.get('x').to_dict())
