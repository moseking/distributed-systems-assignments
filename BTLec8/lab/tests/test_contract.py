"""Boundary cases for voting, routing, and deletion in a second quorum configuration."""
from itertools import combinations
from unittest.mock import Mock

from config import IDS, ClusterConfig
from launcher import Cluster
from network.tcp_client import RemoteError
from services.quorum_service import QuorumService
from services.tracing import Trace
from tests.common import RecordedTest, case, record, work_path


class VotingBoundaries(RecordedTest):
    @case('T61', 'Check all vote thresholds by enumeration', 'All 25 NR,NW pairs',
          'Actual minimum intersections agree with both Gifford rules')
    def test_evaluate_intersections(self):
        accepted = []
        subsets = {n: list(map(set, combinations(IDS, n))) for n in range(1, 6)}
        for nr, reads in subsets.items():
            for nw, writes in subsets.items():
                min_rw = min(len(a & b) for a in reads for b in writes)
                min_ww = min(len(a & b) for a in writes for b in writes)
                config = ClusterConfig.create(work_path('pairs'), nr=nr, nw=nw, allow_unsafe=True)
                self.assertEqual(min_rw > 0, config.rules['read_write_overlap'])
                self.assertEqual(min_ww > 0, config.rules['write_write_overlap'])
                if min_rw and min_ww:
                    accepted.append((nr, nw))
        self.assertEqual(len(accepted), 12)
        self.seen(pairs=25, accepted=accepted)

    @case('T62', 'Reject unusable cluster parameters', 'Fractional and boolean votes, non-finite timers',
          'Reject invalid values even in experimental mode')
    def test_reject_bad_parameters(self):
        cases = [dict(nr=2.5), dict(nw=True), dict(nr=0), dict(nw=6),
                 dict(timeout=float('inf')), dict(gossip_interval=float('nan'))]
        for params in cases:
            with self.assertRaises(ValueError):
                ClusterConfig.create(work_path('bad'), allow_unsafe=True, **params)
        self.seen(rejected=len(cases))

    @case('T63', 'Discard vote for a different key', 'S1 returns y when reading x',
          'Choose x from the next three voters and exclude S1')
    def test_wrong_key(self):
        cfg = ClusterConfig.create(work_path('votes'))

        def reply(endpoint, request, timeout):
            rid = next(k for k, ep in cfg.endpoints.items() if ep == endpoint)
            item = record(version=10, key='y') if rid == 'S1' else record()
            return {'replica_id': rid, 'record': item.to_dict()}

        result = QuorumService(cfg, Mock(spec=Trace), sender=reply).read('x')
        self.assertEqual(result['record']['key'], 'x')
        self.assertEqual(list(result['responses']), ['S2', 'S3', 'S4'])
        self.assertIn('S1', result['failures'])
        self.seen(votes=list(result['responses']), failures=result['failures'])


class AlternateQuorum(RecordedTest):
    @classmethod
    def setUpClass(cls):
        cls.c = Cluster(run_dir=work_path('alternate'), nr=2, nw=4, gossip_enabled=False,
                        cleanup_seconds=60, max_sync_delay=4).start()
        cls.addClassCleanup(cls.c.close)

    @case('T64', 'Invalid target list cannot partially write', 'Targets S1,S9 or S1,S2,S3,S4,S9',
          'Remote ValueError and no new record on any replica', 'integration')
    def test_bad_route(self):
        for targets in (['S1', 'S9'], ['S1', 'S2', 'S3', 'S4', 'S9']):
            with self.assertRaises(RemoteError) as err:
                self.c.request(dict(op='write', key='invalid', value='bad', targets=targets))
            self.assertEqual(err.exception.kind, 'ValueError')
        for rid in IDS:
            self.assertIsNone(self.c.node(rid, dict(op='read', key='invalid'))['record'])
        self.seen(rejected_routes=2, visible_records=0)

    @case('T65', 'Read the latest tombstone with NR=2 and NW=4', 'S5 retains old Bob, S1 has DELETE',
          'Four ACKs for each update, DELETED from the two-node read', 'integration')
    def test_mixed_delete(self):
        initial = self.c.request(dict(op='write', key='user', value='Bob'))
        self.assertTrue(initial['committed'])
        self.c.node('S5', dict(op='gossip', peer='S1', mode='pull'))
        deleted = self.c.request(dict(op='delete', key='user'))
        self.assertTrue(deleted['committed'])
        self.assertEqual(initial['acks'], list(IDS[:4]))
        self.assertEqual(deleted['acks'], list(IDS[:4]))
        r = self.c.request(dict(op='read', key='user', targets=['S5', 'S1']))
        self.assertEqual(r['responses']['S5']['value'], 'Bob')
        self.assertEqual(r['record'], deleted['record'])
        self.assertEqual(r['status'], 'DELETED')
        self.seen(write_acks=initial['acks'], delete_acks=deleted['acks'], read=r)

    @case('T66', 'Repeated destinations do not add votes', 'S1,S1,S2,S3 for write and S1,S1 for read',
          'Three different ACKs and one distinct read reply, both below quorum', 'integration')
    def test_duplicates(self):
        w = self.c.request(dict(op='write', key='dupe', value='v', targets=['S1','S1','S2','S3']))
        r = self.c.request(dict(op='read', key='dupe', targets=['S1','S1']))
        self.assertEqual(w['acks'], ['S1','S2','S3'])
        self.assertEqual(w['outcome'], 'INDETERMINATE')
        self.assertEqual(r['responses'], ['S1'])
        self.assertEqual(r['status'], 'QUORUM_UNAVAILABLE')
        self.seen(write=w, read=r)

    @case('T67', 'Live data is not a tombstone', 'All five replicas hold the same live PUT',
          'Cleanup refused, value retained', 'integration')
    def test_live_value(self):
        put = self.c.request(dict(op='write', key='live', value='Bob'))
        self.c.node('S1', dict(op='gossip', peer='S5'))
        result = self.c.request(dict(op='cleanup', key='live', version=put['record']['version_number']))
        self.assertFalse(result['safe'])
        self.assertEqual(self.c.request(dict(op='read',key='live'))['record'], put['record'])
        self.seen(result=result)

    @case('T68', 'Early cleanup cannot claim success', 'All replicas have the delete, retention still active',
          'All five reject compaction, logical state remains deleted', 'integration')
    def test_retention(self):
        deletion = self.c.request(dict(op='delete', key='retain'))
        self.c.node('S1', dict(op='gossip', peer='S5'))
        result = self.c.request(dict(op='cleanup', key='retain', version=deletion['record']['version_number']))
        self.assertFalse(result['safe'])
        self.assertEqual(set(result['results']), set(IDS))
        self.assertTrue(all(v['reason']=='retention not elapsed' for v in result['results'].values()))
        self.assertEqual(self.c.request(dict(op='read', key='retain'))['status'], 'DELETED')
        self.seen(result=result)
