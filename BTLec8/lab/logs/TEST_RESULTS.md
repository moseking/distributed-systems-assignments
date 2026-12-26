# Executed test results

TOTAL=68 PASS=68 FAIL=0

## T01 Quorum configuration validation (unit)
- Input: N=5 NR=3 NW=3
- Expected: both overlap rules true
- Actual: `{"rules": {"read_write_overlap": true, "write_write_overlap": true, "safe": true}}`
- Result: **PASS**

## T02 Read-write overlap (unit)
- Input: NR=3 NW=3 N=5
- Expected: 3+3=6>5 true
- Actual: `{"sum": 6, "N": 5}`
- Result: **PASS**

## T03 Invalid read-write overlap (unit)
- Input: NR=2 NW=3 N=5
- Expected: 2+3<=5 rejected unless unsafe experiment
- Actual: `{"rejected": true, "unsafe_rules": {"read_write_overlap": false, "write_write_overlap": true, "safe": false}}`
- Result: **PASS**

## T04 Write-write overlap (unit)
- Input: NW=3 N=5
- Expected: 3>2.5 true
- Actual: `{"nw": 3, "half": 2.5}`
- Result: **PASS**

## T05 Invalid write-write overlap (unit)
- Input: NR=4 NW=2
- Expected: RW true; WW false, rejected by default
- Actual: `{"rules": {"read_write_overlap": true, "write_write_overlap": false, "safe": false}}`
- Result: **PASS**

## T06 Write success (integration)
- Input: five processes, NW=3
- Expected: three actual ACKs; committed true
- Actual: `{"result": {"committed": true, "outcome": "COMMITTED", "record": {"key": "test_06_write_f28e4f", "value": "Bob", "version_number": 1, "is_tombstone": false, "timestamp": 1797329071.195498, "update_id": "3028244fa0fe4488a2258c5298ced0ff", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, "acks": ["S1", "S2", "S3"], "failures": {}, "contacted": ["S1", "S2", "S3"], "uncontacted": ["S4", "S5"]}}`
- Result: **PASS**

## T07 Write failure (integration)
- Input: stop S3/S4/S5, NW=3
- Expected: only two ACKs; not committed, INDETERMINATE
- Actual: `{"result": {"committed": false, "outcome": "INDETERMINATE", "record": {"key": "test_07_write_failure_a77ea2", "value": "Bob", "version_number": 2, "is_tombstone": false, "timestamp": 1797329071.4886618, "update_id": "bf21dea28b2449adb1d0faec50c1bd2e", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, "acks": ["S1", "S2"], "failures": {"S3": "timed out", "S4": "timed out", "S5": "timed out"}, "contacted": ["S1", "S2", "S3", "S4", "S5"], "uncontacted": []}}`
- Result: **PASS**

## T08 Read quorum success (integration)
- Input: write then read S4/S5/S1
- Expected: three responses, choose Bob from newest
- Actual: `{"result": {"success": true, "status": "FOUND", "record": {"key": "test_08_read_415946", "value": "Bob", "version_number": 3, "is_tombstone": false, "timestamp": 1797329073.6063797, "update_id": "92f89f0b865f4f68980654d0e499b189", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, "responses": {"S4": null, "S5": null, "S1": {"key": "test_08_read_415946", "value": "Bob", "version_number": 3, "is_tombstone": false, "timestamp": 1797329073.6063797, "update_id": "92f89f0b865f4f68980654d0e499b189", "origin_replica": "COORDINATOR", "operation_type": "PUT"}}, "failures": {}}}`
- Result: **PASS**

## T09 Read failure (integration)
- Input: stop three nodes, NR=3
- Expected: QUORUM_UNAVAILABLE, no arbitrary value returned
- Actual: `{"result": {"success": false, "status": "QUORUM_UNAVAILABLE", "responses": ["S1", "S2"], "failures": {"S3": "timed out", "S4": "timed out", "S5": "timed out"}}}`
- Result: **PASS**

## T10 Highest version selection (unit)
- Input: records v1/v4/v2
- Expected: select v4 without using wall-clock timestamp
- Actual: `{"selected": {"key": "x", "value": "Bob", "version_number": 4, "is_tombstone": false, "timestamp": 100.0, "update_id": "update-x-4", "origin_replica": "COORDINATOR", "operation_type": "PUT"}}`
- Result: **PASS**

## T11 Duplicate ACK prevention (unit)
- Input: same S1 ACK twice and forged identity
- Expected: only one unique valid vote
- Actual: `{"unique_acks": ["S1"]}`
- Result: **PASS**

## T12 Replica timeout (integration)
- Input: S1 responds after0.7s; timeout0.4s
- Expected: S1 not counted; quorum succeeds via S2/S3/S4
- Actual: `{"result": {"committed": true, "outcome": "COMMITTED", "record": {"key": "test_12_timeout_79806f", "value": "Bob", "version_number": 5, "is_tombstone": false, "timestamp": 1797329076.2854817, "update_id": "f7a4051e2ae341f2b674ec1618c40372", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, "acks": ["S2", "S3", "S4"], "failures": {"S1": "timed out"}, "contacted": ["S1", "S2", "S3", "S4"], "uncontacted": ["S5"]}}`
- Result: **PASS**

## T13 Replica unavailable (integration)
- Input: stop S1
- Expected: connection failure recorded; S2/S3/S4 provide quorum
- Actual: `{"result": {"committed": true, "outcome": "COMMITTED", "record": {"key": "test_13_unavailable_454824", "value": "Bob", "version_number": 6, "is_tombstone": false, "timestamp": 1797329076.8511584, "update_id": "1656e1fdbbb04a24810c88211a5a7f2a", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, "acks": ["S2", "S3", "S4"], "failures": {"S1": "timed out"}, "contacted": ["S1", "S2", "S3", "S4"], "uncontacted": ["S5"]}}`
- Result: **PASS**

## T14 Version conflict detection (unit)
- Input: two different values with same version
- Expected: VersionConflict; no arbitrary selection
- Actual: `{"error": "VersionConflict"}`
- Result: **PASS**

## T15 Random peer selection (unit)
- Input: choose 100 peers for S1
- Expected: all four other IDs reached with deterministic test seed
- Actual: `{"counts": {"S1": 0, "S2": 31, "S3": 20, "S4": 22, "S5": 27}}`
- Result: **PASS**

## T16 Never select self (unit)
- Input: 1000 draws and explicit gossip S1->S1
- Expected: self absent; explicit self exchange rejected
- Actual: `{"draws": 1000, "self_selected": false}`
- Result: **PASS**

## T17 Push synchronization over TCP (integration)
- Input: S1 has x; S2 missing
- Expected: S1 pushes x to S2
- Actual: `{"exchange": {"peer": "S2", "mode": "push", "missing_push": ["test_17_push_a282e0"], "missing_pull": ["test_06_write_f28e4f", "test_07_write_failure_a77ea2", "test_08_read_415946", "test_09_read_failure_038268", "test_12_timeout_79806f", "test_13_unavailable_454824"], "sent": 1, "received": 0}, "received": {"key": "test_17_push_a282e0", "value": "Bob", "version_number": 1, "is_tombstone": false, "timestamp": 100.0, "update_id": "update-test_17_push_a282e0-1", "origin_replica": "COORDINATOR", "operation_type": "PUT"}}`
- Result: **PASS**

## T18 Pull synchronization over TCP (integration)
- Input: S2 has x; S1 missing
- Expected: S1 pulls x from S2
- Actual: `{"exchange": {"peer": "S2", "mode": "pull", "missing_push": [], "missing_pull": ["test_06_write_f28e4f", "test_07_write_failure_a77ea2", "test_08_read_415946", "test_09_read_failure_038268", "test_12_timeout_79806f", "test_13_unavailable_454824", "test_18_pull_6ac064"], "sent": 0, "received": 7}, "received": {"key": "test_18_pull_6ac064", "value": "Bob", "version_number": 1, "is_tombstone": false, "timestamp": 100.0, "update_id": "update-test_18_pull_6ac064-1", "origin_replica": "COORDINATOR", "operation_type": "PUT"}}`
- Result: **PASS**

## T19 Bidirectional push-pull (integration)
- Input: S1 has A, S2 has B
- Expected: both keys available on both processes after one round
- Actual: `{"exchange": {"peer": "S2", "mode": "push-pull", "missing_push": ["test_19_push_pull_c1e407a"], "missing_pull": ["test_19_push_pull_c1e407b"], "sent": 1, "received": 1}, "S1_B": {"key": "test_19_push_pull_c1e407b", "value": "Bob", "version_number": 1, "is_tombstone": false, "timestamp": 100.0, "update_id": "update-test_19_push_pull_c1e407b-1", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, "S2_A": {"key": "test_19_push_pull_c1e407a", "value": "Bob", "version_number": 1, "is_tombstone": false, "timestamp": 100.0, "update_id": "update-test_19_push_pull_c1e407a-1", "origin_replica": "COORDINATOR", "operation_type": "PUT"}}`
- Result: **PASS**

## T20 Missing metadata detection (unit)
- Input: local x v2; remote y v1
- Expected: push x, pull y
- Actual: `{"push": ["x"], "pull": ["y"]}`
- Result: **PASS**

## T21 Missing payload transferred (integration)
- Input: new key only at S3
- Expected: metadata lists key; S4 receives matching update_id
- Actual: `{"exchange": {"peer": "S4", "mode": "push-pull", "missing_push": ["test_21_transfer_3e4b72"], "missing_pull": [], "sent": 1, "received": 0}, "received": {"key": "test_21_transfer_3e4b72", "value": "Bob", "version_number": 1, "is_tombstone": false, "timestamp": 100.0, "update_id": "update-test_21_transfer_3e4b72-1", "origin_replica": "COORDINATOR", "operation_type": "PUT"}}`
- Result: **PASS**

## T22 Periodic gossip default2s (integration)
- Input: enable five per-process gossip threads; fresh S1 key
- Expected: without manual gossip, five nodes receive key; rounds increment
- Actual: `{"interval": 2.0, "elapsed": 3.442064400001982, "stats": {"S1": {"rounds": 5, "successes": 5, "failures": 0, "last_peer": "S2"}, "S2": {"rounds": 1, "successes": 1, "failures": 0, "last_peer": "S1"}, "S3": {"rounds": 3, "successes": 3, "failures": 0, "last_peer": "S1"}, "S4": {"rounds": 1, "successes": 1, "failures": 0, "last_peer": "S1"}, "S5": {"rounds": 1, "successes": 1, "failures": 0, "last_peer": "S1"}}}`
- Result: **PASS**

## T23 Replica convergence (integration)
- Input: write quorum, then gossip to stale S4/S5
- Expected: five identical versions/values/update IDs
- Actual: `{"records": [{"key": "test_23_convergence_2a36a3", "value": "Bob", "version_number": 7, "is_tombstone": false, "timestamp": 1797329081.7812347, "update_id": "493aab395718425986d11f821838814e", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, {"key": "test_23_convergence_2a36a3", "value": "Bob", "version_number": 7, "is_tombstone": false, "timestamp": 1797329081.7812347, "update_id": "493aab395718425986d11f821838814e", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, {"key": "test_23_convergence_2a36a3", "value": "Bob", "version_number": 7, "is_tombstone": false, "timestamp": 1797329081.7812347, "update_id": "493aab395718425986d11f821838814e", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, {"key": "test_23_convergence_2a36a3", "value": "Bob", "version_number": 7, "is_tombstone": false, "timestamp": 1797329081.7812347, "update_id": "493aab395718425986d11f821838814e", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, {"key": "test_23_convergence_2a36a3", "value": "Bob", "version_number": 7, "is_tombstone": false, "timestamp": 1797329081.7812347, "update_id": "493aab395718425986d11f821838814e", "origin_replica": "COORDINATOR", "operation_type": "PUT"}]}`
- Result: **PASS**

## T24 Replica recovery (integration)
- Input: stop S5, write, restart empty S5, gossip
- Expected: new PID; S5 recovers Bob via TCP
- Actual: `{"old_pid": 6064, "new_pid": 25028, "exchange": {"peer": "S1", "mode": "pull", "missing_push": [], "missing_pull": ["test_06_write_f28e4f", "test_07_write_failure_a77ea2", "test_08_read_415946", "test_09_read_failure_038268", "test_12_timeout_79806f", "test_13_unavailable_454824", "test_17_push_a282e0", "test_18_pull_6ac064", "test_19_push_pull_c1e407a", "test_19_push_pull_c1e407b", "test_21_transfer_3e4b72", "test_22_periodic_2ea898", "test_23_convergence_2a36a3", "test_24_recovery_ea6a33"], "sent": 0, "received": 14}}`
- Result: **PASS**

## T25 Gossip network interruption (integration)
- Input: stop S4, ask S1 to gossip to S4
- Expected: RemoteError; failed round logged, S1 remains alive
- Actual: `{"error": "RemoteError", "stats": {"rounds": 8, "successes": 7, "failures": 1, "last_peer": "S4"}}`
- Result: **PASS**

## T26 DELETE is an explicit record (unit)
- Input: Bob v1 then tombstone v2
- Expected: key retained as logically deleted with null value
- Actual: `{"record": {"key": "x", "value": null, "version_number": 2, "is_tombstone": true, "timestamp": 100.0, "update_id": "update-x-2", "origin_replica": "COORDINATOR", "operation_type": "DELETE"}}`
- Result: **PASS**

## T27 Tombstone is newer (unit)
- Input: PUT v1 DELETE v2
- Expected: 2>1, newest returns tombstone
- Actual: `{"version": 2}`
- Result: **PASS**

## T28 Tombstone propagation (integration)
- Input: PUT then DELETE via coordinator; gossip S3->S4
- Expected: S4 DELETED at delete version
- Actual: `{"record": {"key": "test_28_delete_gossip_10161d", "value": null, "version_number": 10, "is_tombstone": true, "timestamp": 1797329083.417312, "update_id": "d2192be7e6774f52a591bfebfc3066b1", "origin_replica": "COORDINATOR", "operation_type": "DELETE"}}`
- Result: **PASS**

## T29 Old data cannot override tombstone (unit)
- Input: DELETE v2 then delayed Bob v1
- Expected: stale rejected, remains DELETE v2
- Actual: `{"application": "stale", "record": {"key": "x", "value": null, "version_number": 2, "is_tombstone": true, "timestamp": 100.0, "update_id": "update-x-2", "origin_replica": "COORDINATOR", "operation_type": "DELETE"}}`
- Result: **PASS**

## T30 Logical deletion persists (unit)
- Input: tombstone applied twice
- Expected: duplicate is idempotent; key still logically deleted
- Actual: `{"status": "duplicate", "deleted": true}`
- Result: **PASS**

## T31 Retention expiration (unit)
- Input: retention=10, maxdelay=4; ages9 then11
- Expected: before retained; after compacted with fence
- Actual: `{"before": {"compacted": false, "reason": "retention not elapsed", "age": 9.0}, "after": {"compacted": true, "fence": {"key": "x", "version_number": 2, "update_id": "update-x-2", "origin_replica": "COORDINATOR"}}}`
- Result: **PASS**

## T32 Safe cleanup requires ALL receipts and timing policy (unit)
- Input: expired tombstone; missing S5 receipt or retention<=delay
- Expected: both cleanup attempts refused
- Actual: `{"missing_member": {"compacted": false, "reason": "not all fixed members confirmed deletion"}, "bad_bound": {"compacted": false, "reason": "retention must exceed configured sync-delay assumption"}}`
- Result: **PASS**

## T33 No resurrection after compacted deletion synchronizes (unit)
- Input: compact DELETE v2; old Bob arrives; send fence to B
- Expected: old rejected; both nodes deleted v2
- Actual: `{"S1": {"replica_id": "S1", "records": {"x": {"key": "x", "value": null, "version_number": 2, "is_tombstone": true, "timestamp": 0.0, "update_id": "update-x-2", "origin_replica": "COORDINATOR", "operation_type": "DELETE"}}, "body_count": 0, "fences": {"x": {"key": "x", "version_number": 2, "update_id": "update-x-2", "origin_replica": "COORDINATOR"}}, "gossip": {"rounds": 0, "successes": 0, "failures": 0, "last_peer": null}}, "S2": {"replica_id": "S2", "records": {"x": {"key": "x", "value": null, "version_number": 2, "is_tombstone": true, "timestamp": 0.0, "update_id": "update-x-2", "origin_replica": "COORDINATOR", "operation_type": "DELETE"}}, "body_count": 1, "fences": {}, "gossip": {"rounds": 0, "successes": 0, "failures": 0, "last_peer": null}}}`
- Result: **PASS**

## T34 Five independent replica processes (integration)
- Input: PING all S1..S5
- Expected: five distinct non-parent PIDs and TCP endpoints
- Actual: `{"pids": {"S1": 27980, "S2": 25712, "S3": 26604, "S4": 10612, "S5": 25028}, "endpoints": {"S1": ["127.0.0.1", 63993], "S2": ["127.0.0.1", 63994], "S3": ["127.0.0.1", 63995], "S4": ["127.0.0.1", 63996], "S5": ["127.0.0.1", 63997]}}`
- Result: **PASS**

## T35 Client uses coordinator socket (integration)
- Input: client RPC write
- Expected: coordinator allocates version; replicas own acknowledged records
- Actual: `{"result": {"committed": true, "outcome": "COMMITTED", "record": {"key": "test_35_client_c41388", "value": "Bob", "version_number": 11, "is_tombstone": false, "timestamp": 1797329083.7739012, "update_id": "5b79d0b6fc5545ccacbb9edf48f866b9", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, "acks": ["S1", "S2", "S3"], "failures": {}, "contacted": ["S1", "S2", "S3"], "uncontacted": ["S4", "S5"]}, "coordinator_pid": 6400}`
- Result: **PASS**

## T36 Quorum across selected independent replicas (integration)
- Input: targets S1/S2/S5
- Expected: ACK IDs match selected three processes
- Actual: `{"result": {"committed": true, "outcome": "COMMITTED", "record": {"key": "test_36_targets_1ea9a2", "value": "Bob", "version_number": 12, "is_tombstone": false, "timestamp": 1797329083.9922569, "update_id": "6f0a3e0601294f8a95fa11abb1ee9ca3", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, "acks": ["S1", "S2", "S5"], "failures": {}, "contacted": ["S1", "S2", "S5"], "uncontacted": ["S3", "S4"]}}`
- Result: **PASS**

## T37 Read quorum with mixed versions (integration)
- Input: write Bob vA, write New vB; read includes stale S4/S5
- Expected: highest vB chosen
- Actual: `{"result": {"success": true, "status": "FOUND", "record": {"key": "test_37_read_latest_55f0ca", "value": "New", "version_number": 14, "is_tombstone": false, "timestamp": 1797329084.2535996, "update_id": "f5bff51226b14f7eb195036818cf1475", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, "responses": {"S4": null, "S5": null, "S1": {"key": "test_37_read_latest_55f0ca", "value": "New", "version_number": 14, "is_tombstone": false, "timestamp": 1797329084.2535996, "update_id": "f5bff51226b14f7eb195036818cf1475", "origin_replica": "COORDINATOR", "operation_type": "PUT"}}, "failures": {}}}`
- Result: **PASS**

## T38 Stale replica synchronization (integration)
- Input: write only quorum, verify S4 missing, gossip
- Expected: S4 receives latest; verified via independent read
- Actual: `{"before": null, "after": {"key": "test_38_stale_896960", "value": "Bob", "version_number": 15, "is_tombstone": false, "timestamp": 1797329084.3475654, "update_id": "134e643c26d940c4b23b52af25da26b1", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, "exchange": {"peer": "S4", "mode": "push-pull", "missing_push": ["test_35_client_c41388", "test_37_read_latest_55f0ca", "test_38_stale_896960"], "missing_pull": [], "sent": 3, "received": 0}}`
- Result: **PASS**

## T39 Gossip belongs to independent replica processes (integration)
- Input: S1/S2 exchange missing key
- Expected: different PIDs; sent payload present at peer
- Actual: `{"pids": [27980, 25712], "exchange": {"peer": "S2", "mode": "push-pull", "missing_push": ["test_39_process_gossip_a9d3a2"], "missing_pull": [], "sent": 1, "received": 0}}`
- Result: **PASS**

## T40 Delete propagates to all five (integration)
- Input: write/delete at quorum then gossip to S4/S5
- Expected: all five hold DELETE, no Bob
- Actual: `{"delete_version": 17, "records": [{"key": "test_40_delete_all_dc344e", "value": null, "version_number": 17, "is_tombstone": true, "timestamp": 1797329084.5695076, "update_id": "ecd3235319df42bcb0a7b91b8cd04722", "origin_replica": "COORDINATOR", "operation_type": "DELETE"}, {"key": "test_40_delete_all_dc344e", "value": null, "version_number": 17, "is_tombstone": true, "timestamp": 1797329084.5695076, "update_id": "ecd3235319df42bcb0a7b91b8cd04722", "origin_replica": "COORDINATOR", "operation_type": "DELETE"}, {"key": "test_40_delete_all_dc344e", "value": null, "version_number": 17, "is_tombstone": true, "timestamp": 1797329084.5695076, "update_id": "ecd3235319df42bcb0a7b91b8cd04722", "origin_replica": "COORDINATOR", "operation_type": "DELETE"}, {"key": "test_40_delete_all_dc344e", "value": null, "version_number": 17, "is_tombstone": true, "timestamp": 1797329084.5695076, "update_id": "ecd3235319df42bcb0a7b91b8cd04722", "origin_replica": "COORDINATOR", "operation_type": "DELETE"}, {"key": "test_40_delete_all_dc344e", "value": null, "version_number": 17, "is_tombstone": true, "timestamp": 1797329084.5695076, "update_id": "ecd3235319df42bcb0a7b91b8cd04722", "origin_replica": "COORDINATOR", "operation_type": "DELETE"}]}`
- Result: **PASS**

## T41 Read after DELETE (integration)
- Input: write/delete, read quorum
- Expected: status DELETED; tombstone retained in returned metadata
- Actual: `{"result": {"success": true, "status": "DELETED", "record": {"key": "test_41_read_deleted_0aaa00", "value": null, "version_number": 19, "is_tombstone": true, "timestamp": 1797329084.8641746, "update_id": "a2396c2840f84c34a0af035e416cfd78", "origin_replica": "COORDINATOR", "operation_type": "DELETE"}, "responses": {"S1": {"key": "test_41_read_deleted_0aaa00", "value": null, "version_number": 19, "is_tombstone": true, "timestamp": 1797329084.8641746, "update_id": "a2396c2840f84c34a0af035e416cfd78", "origin_replica": "COORDINATOR", "operation_type": "DELETE"}, "S2": {"key": "test_41_read_deleted_0aaa00", "value": null, "version_number": 19, "is_tombstone": true, "timestamp": 1797329084.8641746, "update_id": "a2396c2840f84c34a0af035e416cfd78", "origin_replica": "COORDINATOR", "operation_type": "DELETE"}, "S3": {"key": "test_41_read_deleted_0aaa00", "value": null, "version_number": 19, "is_tombstone": true, "timestamp": 1797329084.8641746, "update_id": "a2396c2840f84c34a0af035e416cfd78", "origin_replica": "COORDINATOR", "operation_type": "DELETE"}}, "failures": {}}}`
- Result: **PASS**

## T42 Full logical state convergence (integration)
- Input: all accumulated test keys; two full push-pull sweeps
- Expected: coordinator snapshots verify complete logical equality
- Actual: `{"converged": true, "key_counts": {"S1": 22, "S2": 22, "S3": 22, "S4": 22, "S5": 22}}`
- Result: **PASS**

## T43 Unavailable nodes prevent quorum confirmation (integration)
- Input: stop S3/S4/S5 then write/read
- Expected: write false and read false
- Actual: `{"write": {"committed": false, "outcome": "INDETERMINATE", "record": {"key": "test_43_quorum_failure_da2f18", "value": "Bob", "version_number": 20, "is_tombstone": false, "timestamp": 1797329085.4908974, "update_id": "7d2a61f7876f4227950079eda953ba92", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, "acks": ["S1", "S2"], "failures": {"S3": "timed out", "S4": "timed out", "S5": "timed out"}, "contacted": ["S1", "S2", "S3", "S4", "S5"], "uncontacted": []}, "read": {"success": false, "status": "QUORUM_UNAVAILABLE", "responses": ["S1", "S2"], "failures": {"S3": "timed out", "S4": "timed out", "S5": "timed out"}}}`
- Result: **PASS**

## T44 Owned process shutdown and socket cleanup (integration)
- Input: start separate six-process cluster, close it
- Expected: all exit; all six listening ports can be bound again
- Actual: `{"all_exited": true, "rebound_ports": [64613, 64614, 64615, 64616, 64617, 64618]}`
- Result: **PASS**

## T45 Version counter survives coordinator reconstruction (unit)
- Input: allocate v1, reconstruct sequencer, allocate again
- Expected: second version=2
- Actual: `{"versions": [1, 2]}`
- Result: **PASS**

## T46 Equal-version identical update is not a conflict (unit)
- Input: same payload twice
- Expected: one newest record returned
- Actual: `{"version": 1}`
- Result: **PASS**

## T47 Tunable quorum extremes (unit)
- Input: NR=1 NW=5 and NR=5 NW=3
- Expected: both valid under equal votes
- Actual: `{"configurations": [{"read_write_overlap": true, "write_write_overlap": true, "safe": true}, {"read_write_overlap": true, "write_write_overlap": true, "safe": true}]}`
- Result: **PASS**

## T48 Digest same-version conflict (unit)
- Input: same version, different fingerprints
- Expected: VersionConflict before payload exchange
- Actual: `{"error": "VersionConflict"}`
- Result: **PASS**

## T49 Explicit new PUT may recreate a deleted key (unit)
- Input: DELETE v2 then PUT v3
- Expected: v3 wins; old v1 still rejected
- Actual: `{"record": {"key": "x", "value": "new", "version_number": 3, "is_tombstone": false, "timestamp": 100.0, "update_id": "update-x-3", "origin_replica": "COORDINATOR", "operation_type": "PUT"}}`
- Result: **PASS**

## T50 TCP fragmented frame reassembly (unit)
- Input: JSON frame sent in 2-byte chunks
- Expected: receive same UTF-8 object
- Actual: `{"received": {"value": "Tiếng Việt", "version": 1}}`
- Result: **PASS**

## T51 Oversized frame rejection (unit)
- Input: header announces MAX_FRAME+1 bytes
- Expected: ProtocolError before reading payload
- Actual: `{"error": "ProtocolError", "max_frame": 4194304}`
- Result: **PASS**

## T52 Truncated frame EOF (unit)
- Input: header length20, body2 bytes then close
- Expected: ProtocolError, no hanging receive
- Actual: `{"error": "ProtocolError"}`
- Result: **PASS**

## T53 Malformed JSON rejected (unit)
- Input: frame contains non-JSON text
- Expected: ProtocolError
- Actual: `{"error": "ProtocolError"}`
- Result: **PASS**

## T54 Real socket equal-version conflict rejected (integration)
- Input: S1 key v1 Bob then v1 Alice
- Expected: remote VersionConflict; Bob unchanged
- Actual: `{"error": "VersionConflict", "record": {"key": "test_54_conflict_87f5d5", "value": "Bob", "version_number": 1, "is_tombstone": false, "timestamp": 100.0, "update_id": "update-test_54_conflict_87f5d5-1", "origin_replica": "COORDINATOR", "operation_type": "PUT"}}`
- Result: **PASS**

## T55 All-member safe cleanup through sockets (integration)
- Input: delete, sync all, wait retention, cleanup
- Expected: full tombstones compacted, fences remain; delayed old record rejected
- Actual: `{"cleanup": {"safe": true, "results": {"S1": {"compacted": true, "fence": {"key": "test_55_safe_compaction_4186fc", "version_number": 22, "update_id": "192db80771384629b956e63f51254456", "origin_replica": "COORDINATOR"}}, "S2": {"compacted": true, "fence": {"key": "test_55_safe_compaction_4186fc", "version_number": 22, "update_id": "192db80771384629b956e63f51254456", "origin_replica": "COORDINATOR"}}, "S3": {"compacted": true, "fence": {"key": "test_55_safe_compaction_4186fc", "version_number": 22, "update_id": "192db80771384629b956e63f51254456", "origin_replica": "COORDINATOR"}}, "S4": {"compacted": true, "fence": {"key": "test_55_safe_compaction_4186fc", "version_number": 22, "update_id": "192db80771384629b956e63f51254456", "origin_replica": "COORDINATOR"}}, "S5": {"compacted": true, "fence": {"key": "test_55_safe_compaction_4186fc", "version_number": 22, "update_id": "192db80771384629b956e63f51254456", "origin_replica": "COORDINATOR"}}}, "acknowledgers": ["S1", "S2", "S3", "S4", "S5"]}, "retry": {"safe": true, "results": {"S1": {"compacted": false, "already_compacted": true, "fence": {"key": "test_55_safe_compaction_4186fc", "version_number": 22, "update_id": "192db80771384629b956e63f51254456", "origin_replica": "COORDINATOR"}}, "S2": {"compacted": false, "already_compacted": true, "fence": {"key": "test_55_safe_compaction_4186fc", "version_number": 22, "update_id": "192db80771384629b956e63f51254456", "origin_replica": "COORDINATOR"}}, "S3": {"compacted": false, "already_compacted": true, "fence": {"key": "test_55_safe_compaction_4186fc", "version_number": 22, "update_id": "192db80771384629b956e63f51254456", "origin_replica": "COORDINATOR"}}, "S4": {"compacted": false, "already_compacted": true, "fence": {"key": "test_55_safe_compaction_4186fc", "version_number": 22, "update_id": "192db80771384629b956e63f51254456", "origin_replica": "COORDINATOR"}}, "S5": {"compacted": false, "already_compacted": true, "fence": {"key": "test_55_safe_compaction_4186fc", "version_number": 22, "update_id": "192db80771384629b956e63f51254456", "origin_replica": "COORDINATOR"}}}, "acknowledgers": ["S1", "S2", "S3", "S4", "S5"]}, "old_write_response": {"replica_id": "S4", "ack": false, "update_id": "488aaa1a17e3461db0072c1495dbc64a", "version_number": 21, "fingerprint": "e8d498b5809f850aeb3567029e62b4f21fecdd2ea97816d16221de2431d70f6e", "status": "stale"}}`
- Result: **PASS**

## T56 Cleanup refused while a member lacks delete (integration)
- Input: DELETE at quorum; S4/S5 stale
- Expected: safe=false; full tombstones retained
- Actual: `{"cleanup": {"safe": false, "reason": "not all fixed members confirmed this tombstone", "acknowledgers": ["S1", "S2", "S3"], "failures": {}}}`
- Result: **PASS**

## T57 Two crashes still permit default quorum (integration)
- Input: stop S4/S5, NR=NW=3
- Expected: write/read succeed with remaining three
- Actual: `{"write": {"committed": true, "outcome": "COMMITTED", "record": {"key": "test_57_two_crashes_fbbc6d", "value": "Bob", "version_number": 25, "is_tombstone": false, "timestamp": 1797329092.3876543, "update_id": "1eb92b49f36647fcb31f7004bd434f05", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, "acks": ["S1", "S2", "S3"], "failures": {}, "contacted": ["S1", "S2", "S3"], "uncontacted": ["S4", "S5"]}, "read": {"success": true, "status": "FOUND", "record": {"key": "test_57_two_crashes_fbbc6d", "value": "Bob", "version_number": 25, "is_tombstone": false, "timestamp": 1797329092.3876543, "update_id": "1eb92b49f36647fcb31f7004bd434f05", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, "responses": {"S1": {"key": "test_57_two_crashes_fbbc6d", "value": "Bob", "version_number": 25, "is_tombstone": false, "timestamp": 1797329092.3876543, "update_id": "1eb92b49f36647fcb31f7004bd434f05", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, "S2": {"key": "test_57_two_crashes_fbbc6d", "value": "Bob", "version_number": 25, "is_tombstone": false, "timestamp": 1797329092.3876543, "update_id": "1eb92b49f36647fcb31f7004bd434f05", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, "S3": {"key": "test_57_two_crashes_fbbc6d", "value": "Bob", "version_number": 25, "is_tombstone": false, "timestamp": 1797329092.3876543, "update_id": "1eb92b49f36647fcb31f7004bd434f05", "origin_replica": "COORDINATOR", "operation_type": "PUT"}}, "failures": {}}}`
- Result: **PASS**

## T58 Nonexistent key quorum read (integration)
- Input: new unique key with three valid missing responses
- Expected: successful quorum, NOT_FOUND, no record
- Actual: `{"result": {"success": true, "status": "NOT_FOUND", "record": null, "responses": {"S1": null, "S2": null, "S3": null}, "failures": {}}}`
- Result: **PASS**

## T59 Gossip rejects a real digest conflict (integration)
- Input: S1 and S2 same key/version, different payload
- Expected: VersionConflict surfaced; neither side silently overwritten
- Actual: `{"error": "VersionConflict", "S1": {"key": "test_59_digest_conflict_7ab248", "value": "A", "version_number": 1, "is_tombstone": false, "timestamp": 100.0, "update_id": "A", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, "S2": {"key": "test_59_digest_conflict_7ab248", "value": "B", "version_number": 1, "is_tombstone": false, "timestamp": 100.0, "update_id": "B", "origin_replica": "COORDINATOR", "operation_type": "PUT"}}`
- Result: **PASS**

## T60 Cleanup refuses conflicted receipt metadata (integration)
- Input: same version DELETE on S1..S4 but PUT on S5
- Expected: cleanup safe=false with conflict, full tombstone remains
- Actual: `{"cleanup": {"safe": false, "reason": "Conflicting content at version 100", "acknowledgers": ["S1", "S2", "S3", "S4"]}}`
- Result: **PASS**

## T61 Check all vote thresholds by enumeration (unit)
- Input: All 25 NR,NW pairs
- Expected: Actual minimum intersections agree with both Gifford rules
- Actual: `{"pairs": 25, "accepted": [[1, 5], [2, 4], [2, 5], [3, 3], [3, 4], [3, 5], [4, 3], [4, 4], [4, 5], [5, 3], [5, 4], [5, 5]]}`
- Result: **PASS**

## T62 Reject unusable cluster parameters (unit)
- Input: Fractional and boolean votes, non-finite timers
- Expected: Reject invalid values even in experimental mode
- Actual: `{"rejected": 6}`
- Result: **PASS**

## T63 Discard vote for a different key (unit)
- Input: S1 returns y when reading x
- Expected: Choose x from the next three voters and exclude S1
- Actual: `{"votes": ["S2", "S3", "S4"], "failures": {"S1": "Vote for the wrong key"}}`
- Result: **PASS**

## T64 Invalid target list cannot partially write (integration)
- Input: Targets S1,S9 or S1,S2,S3,S4,S9
- Expected: Remote ValueError and no new record on any replica
- Actual: `{"rejected_routes": 2, "visible_records": 0}`
- Result: **PASS**

## T65 Read the latest tombstone with NR=2 and NW=4 (integration)
- Input: S5 retains old Bob, S1 has DELETE
- Expected: Four ACKs for each update, DELETED from the two-node read
- Actual: `{"write_acks": ["S1", "S2", "S3", "S4"], "delete_acks": ["S1", "S2", "S3", "S4"], "read": {"success": true, "status": "DELETED", "record": {"key": "user", "value": null, "version_number": 4, "is_tombstone": true, "timestamp": 1797329068.6651382, "update_id": "77a90325626d4c19b977a37662aad0dc", "origin_replica": "COORDINATOR", "operation_type": "DELETE"}, "responses": {"S5": {"key": "user", "value": "Bob", "version_number": 3, "is_tombstone": false, "timestamp": 1797329068.5324776, "update_id": "6a3269a3978043f7bedd020ca8f31467", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, "S1": {"key": "user", "value": null, "version_number": 4, "is_tombstone": true, "timestamp": 1797329068.6651382, "update_id": "77a90325626d4c19b977a37662aad0dc", "origin_replica": "COORDINATOR", "operation_type": "DELETE"}}, "failures": {}}}`
- Result: **PASS**

## T66 Repeated destinations do not add votes (integration)
- Input: S1,S1,S2,S3 for write and S1,S1 for read
- Expected: Three different ACKs and one distinct read reply, both below quorum
- Actual: `{"write": {"committed": false, "outcome": "INDETERMINATE", "record": {"key": "dupe", "value": "v", "version_number": 1, "is_tombstone": false, "timestamp": 1797329068.4019616, "update_id": "3859aaad53864df985d5961a76c3ea0f", "origin_replica": "COORDINATOR", "operation_type": "PUT"}, "acks": ["S1", "S2", "S3"], "failures": {}, "contacted": ["S1", "S2", "S3"], "uncontacted": ["S4", "S5"]}, "read": {"success": false, "status": "QUORUM_UNAVAILABLE", "responses": ["S1"], "failures": {}}}`
- Result: **PASS**

## T67 Live data is not a tombstone (integration)
- Input: All five replicas hold the same live PUT
- Expected: Cleanup refused, value retained
- Actual: `{"result": {"safe": false, "reason": "not all fixed members confirmed this tombstone", "acknowledgers": [], "failures": {}}}`
- Result: **PASS**

## T68 Early cleanup cannot claim success (integration)
- Input: All replicas have the delete, retention still active
- Expected: All five reject compaction, logical state remains deleted
- Actual: `{"result": {"safe": false, "results": {"S1": {"compacted": false, "reason": "retention not elapsed", "age": 0.09214659999997821}, "S2": {"compacted": false, "reason": "retention not elapsed", "age": 0.09217730000091251}, "S3": {"compacted": false, "reason": "retention not elapsed", "age": 0.1065699000027962}, "S4": {"compacted": false, "reason": "retention not elapsed", "age": 0.0937709999998333}, "S5": {"compacted": false, "reason": "retention not elapsed", "age": 0.1055052000010619}}, "acknowledgers": ["S1", "S2", "S3", "S4", "S5"]}}`
- Result: **PASS**
