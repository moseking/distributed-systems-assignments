# Executed test matrix

Total 45 | PASS 45 | FAIL 0

## T01 Vector initialization
- Input: V()
- Expected: (0,0,0), immutable
- Actual: `{"initial": [0, 0, 0], "incremented": [1, 0, 0]}`
- Result: **PASS**

## T02 Componentwise comparison
- Input: (4,1) vs (4,2); (5,3) vs (4,2)
- Expected: S1 false; S2 true; equality true
- Actual: `{"dominance": [false, true, true]}`
- Result: **PASS**

## T03 Causal relation
- Input: (2,0,1) -> (3,1,1)
- Expected: precedes true, reverse false
- Actual: `{"forward": true, "reverse": false}`
- Result: **PASS**

## T04 Concurrent events
- Input: (2,0,1), (2,2,0)
- Expected: concurrent true; neither dominates
- Actual: `{"concurrent": true}`
- Result: **PASS**

## T05 V_read updates after success
- Input: external write S1; client reads S1
- Expected: V_read=(1,0,0); V_write=zero
- Actual: `{"v_read": [1, 0, 0], "v_write": [0, 0, 0]}`
- Result: **PASS**

## T06 V_write updates after ACK
- Input: write S1
- Expected: V_write=(1,0,0); V_read remains zero
- Actual: `{"v_write": [1, 0, 0], "v_read": [0, 0, 0]}`
- Result: **PASS**

## T07 MR success without fetching
- Input: read S1 twice after external write
- Expected: same value; MR true; zero transfers
- Actual: `{"value": "a", "transfers": 0}`
- Result: **PASS**

## T08 MR violation before sync
- Input: external S1 write; read S1 then stale S2, no auto_sync
- Expected: MR false; RYW true; exception; no extra read
- Actual: `{"MR": false, "RYW": true, "reads": 1}`
- Result: **PASS**

## T09 RYW immediate success
- Input: client writes then reads S1
- Expected: Alice; RYW true; no transfer
- Actual: `{"value": "Alice", "RYW": true, "transfers": 0}`
- Result: **PASS**

## T10 RYW violation before sync
- Input: client writes S1; reads S2 without sync
- Expected: MR true; RYW false; no read
- Actual: `{"MR": true, "RYW": false, "reads": 0}`
- Result: **PASS**

## T11 Stale replica detection is relative to session
- Input: write S1; validate S1, S2
- Expected: S1 allowed; S2 denied
- Actual: `{"S1": true, "S2": false}`
- Result: **PASS**

## T12 Fetch exact missing prefix
- Input: S1:1 and S1:2; S2 holds S1:1
- Expected: only S1:2 transferred
- Actual: `{"missing": ["S1:2"], "transfers": [["S1", "S2", "S1:2"]]}`
- Result: **PASS**

## T13 Write-set application updates clock and data
- Input: apply S1:1 to S2
- Expected: clock=(1,0,0), x=a, write retained
- Actual: `{"changed": true, "state": {"clock": [1, 0, 0], "data": {"x": "a"}, "applied": ["S1:1"], "available": true, "sync_status": "idle"}}`
- Result: **PASS**

## T14 Prevent duplicate application
- Input: apply same S1:1 twice
- Expected: second false; one record; clock unchanged
- Actual: `{"second": false, "records": 1, "clock": [1, 0, 0]}`
- Result: **PASS**

## T15 Replica convergence
- Input: concurrent S1 red/S2 blue; sync all
- Expected: all clocks (1,1,0); same blue value
- Actual: `{"states": {"S1": {"clock": [1, 1, 0], "data": {"x": "blue"}, "applied": ["S1:1", "S2:1"], "available": true, "sync_status": "synced"}, "S2": {"clock": [1, 1, 0], "data": {"x": "blue"}, "applied": ["S1:1", "S2:1"], "available": true, "sync_status": "synced"}, "S3": {"clock": [1, 1, 0], "data": {"x": "blue"}, "applied": ["S1:1", "S2:1"], "available": true, "sync_status": "synced"}}}`
- Result: **PASS**

## T16 Real network delay
- Input: one transfer with delay=0.02s
- Expected: elapsed >=0.02s; one actual transfer
- Actual: `{"elapsed_seconds": 0.020204099997499725, "configured_seconds": 0.02}`
- Result: **PASS**

## T17 Multiple sequential reads
- Input: read S1,S2,S3,S1,S2 after write
- Expected: all a; V_read never decreases; five reads
- Actual: `{"values": ["a", "a", "a", "a", "a"], "clocks": [[0, 0, 0], [1, 0, 0], [1, 0, 0], [1, 0, 0], [1, 0, 0], [1, 0, 0]]}`
- Result: **PASS**

## T18 Multiple sequential writes
- Input: three writes at S1
- Expected: IDs S1:1..3, V_write=(3,0,0); V_read zero
- Actual: `{"ids": ["S1:1", "S1:2", "S1:3"], "v_write": [3, 0, 0]}`
- Result: **PASS**

## T19 Client switching on writes
- Input: write S1,S2,S3 then read S1
- Expected: causal contexts (1,0,0),(1,1,0),(1,1,1); final c
- Actual: `{"timestamps": [[1, 0, 0], [1, 1, 0], [1, 1, 1]], "final": "c"}`
- Result: **PASS**

## T20 RYW recovery and revalidation
- Input: S1 Alice then S2 stale
- Expected: S2 returns Alice; both checks true after repair
- Actual: `{"before_RYW": false, "after_allowed": true, "value": "Alice"}`
- Result: **PASS**

## T21 MR-only recovery
- Input: external write S1; read S1 then S3
- Expected: MR false before, true after; V_write zero
- Actual: `{"before_MR": false, "after_MR": true, "v_write": [0, 0, 0]}`
- Result: **PASS**

## T22 Dependency rejection
- Input: deliver S1:2 before S1:1
- Expected: DependencyError; S2 empty with zero clock
- Actual: `{"error": "DependencyError", "state": {"clock": [0, 0, 0], "data": {}, "applied": [], "available": true, "sync_status": "idle"}}`
- Result: **PASS**

## T23 Causal cross-origin recovery
- Input: S2 response depends on S1 post; recover S3
- Expected: S1:1 applied before S2:1; clock=(1,1,0)
- Actual: `{"order": ["S1:1", "S2:1"], "clock": [1, 1, 0]}`
- Result: **PASS**

## T24 Synchronization failure blocks read
- Input: block S1->S2 after client write
- Expected: SynchronizationError; V_read unchanged; zero reads
- Actual: `{"error": "SynchronizationError", "reads": 0, "v_read": [0, 0, 0]}`
- Result: **PASS**

## T25 Retry after link restoration
- Input: partition, failed read, restore, retry
- Expected: read a; sync_status=synced
- Actual: `{"value": "a", "status": "synced"}`
- Result: **PASS**

## T26 Timeout uses configured bound
- Input: delay=0.2 timeout=0.1; injected sleeper
- Expected: wait 0.1, NetworkError, zero transfers
- Actual: `{"wait_calls": [0.1], "transfers": [], "error": "NetworkError"}`
- Result: **PASS**

## T27 Fallback donor
- Input: S1 offline, S3 has S1:1, read S2
- Expected: fetch from S3 and return a
- Actual: `{"transfers": [["S3", "S2", "S1:1"]], "value": "a"}`
- Result: **PASS**

## T28 Failed write does not update session
- Input: S1 unavailable; write
- Expected: ConnectionError; both vectors zero
- Actual: `{"v_write": [0, 0, 0], "v_read": [0, 0, 0]}`
- Result: **PASS**

## T29 No donor for required history
- Input: recover S2 to (2,0,0), no writes exist
- Expected: SynchronizationError; clock stays zero
- Actual: `{"error": "SynchronizationError", "clock": [0, 0, 0]}`
- Result: **PASS**

## T30 Invalid vector inputs
- Input: negative, bool component, unequal dimensions
- Expected: ValueError for all three
- Actual: `{"rejected": 3}`
- Result: **PASS**

## T31 Equal clocks are not concurrent or strict causal
- Input: V=(1,2,3) compared with itself
- Expected: dominates true; precedes/concurrent false
- Actual: `{"result": [true, false, false]}`
- Result: **PASS**

## T32 Concurrent replica fails dominance validation
- Input: V_read=(1,0,0), S2=(0,1,0)
- Expected: MR false even though S2 has a local update
- Actual: `{"MR": false, "concurrent": true}`
- Result: **PASS**

## T33 Tampered duplicate payload rejected
- Input: same write ID, different value
- Expected: ValueError; original data preserved
- Actual: `{"value": "a", "error": "ValueError"}`
- Result: **PASS**

## T34 Malformed timestamp rejected
- Input: timestamp increments non-origin component
- Expected: ValueError before application
- Actual: `{"error": "ValueError"}`
- Result: **PASS**

## T35 Read on offline replica does not update history
- Input: S2 offline and zero session
- Expected: ConnectionError; zero V_read and read_count
- Actual: `{"v_read": [0, 0, 0], "reads": 0}`
- Result: **PASS**

## T36 Read does not claim client authored external writes
- Input: external writes; successful read
- Expected: V_write unchanged at zero
- Actual: `{"v_read": [2, 0, 0], "v_write": [0, 0, 0]}`
- Result: **PASS**

## T37 Initial divergence is real
- Input: write only S1, no propagation
- Expected: S1 a/(1,0,0); S2/S3 empty/zero
- Actual: `{"states": {"S1": {"clock": [1, 0, 0], "data": {"x": "a"}, "applied": ["S1:1"], "available": true, "sync_status": "idle"}, "S2": {"clock": [0, 0, 0], "data": {}, "applied": [], "available": true, "sync_status": "idle"}, "S3": {"clock": [0, 0, 0], "data": {}, "applied": [], "available": true, "sync_status": "idle"}}}`
- Result: **PASS**

## T38 Causal successor wins deterministic conflict rule
- Input: concurrent red/blue; merge then write green
- Expected: all replicas green after repair
- Actual: `{"values": ["green", "green", "green"], "timestamp": [2, 1, 0]}`
- Result: **PASS**

## T39 Failed routed write repair keeps session unchanged
- Input: write S1 then block S1->S2; write S2
- Expected: SynchronizationError; V_write unchanged; no S2 write
- Actual: `{"v_write": [1, 0, 0], "S2_records": 0}`
- Result: **PASS**

## T40 Seeded mixed-history integration
- Input: seed=7; 60 local writes/repairs across replicas
- Expected: all 60 unique writes converge, identical data/clocks
- Actual: `{"records": 60, "goal": [18, 22, 20], "values": {"k2": "57", "k0": "55", "k1": "56", "k3": "58", "k4": "59"}}`
- Result: **PASS**

## T41 Inbox refresh from slide 27
- Input: S1 v2: five emails, S2 v1: three
- Expected: Block v1; fetch S1:2 only; return five; V_write zero
- Actual: `{"transfers": [["S1", "S2", "S1:2"]], "inbox": "5 emails", "v_write": [0, 0, 0]}`
- Result: **PASS**

## T42 Independent sessions
- Input: A writes S1, B reads untouched S2, A reads S2
- Expected: Only A requires repair; B's session remains at zero
- Actual: `{"a": [1, 0, 0], "b": [0, 0, 0]}`
- Result: **PASS**

## T43 Both checks fail; one donor is unreachable
- Input: A observes S1:1 and S2:1; S3 cannot fetch S2:1 from its only donor
- Expected: No stale read or session change; retry repairs both origins before reading
- Actual: `{"successful_reads": 2, "recovered": {"clock": [1, 1, 0], "data": {"name": "Alice", "inbox": "five"}, "applied": ["S1:1", "S2:1"], "available": true, "sync_status": "synced"}}`
- Result: **PASS**

## T44 Repair must be revalidated
- Input: Injected recovery returns without applying W1
- Expected: Reject stale read, keep V_read zero
- Actual: `{"reads": 0, "v_read": [0, 0, 0]}`
- Result: **PASS**

## T45 Invalid simulated durations
- Input: NaN, infinity, negative delay, zero timeout
- Expected: ValueError before any wait
- Actual: `{"rejected": 4}`
- Result: **PASS**
