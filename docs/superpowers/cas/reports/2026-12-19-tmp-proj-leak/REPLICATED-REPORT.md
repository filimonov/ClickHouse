# CHECK TABLE on a leaked-tmp_proj part of a ReplicatedMergeTree table on a CAS disk

**Verdict: the prediction is TRUE, and the single-replica result is worse than predicted.** `CHECK TABLE` detaches the
part and queues a fetch. With one replica nothing can be fetched: the part check thread replaces the part with an
EMPTY part ("lost forever") and `count()` drops from 1200000 to 0. With a second replica the part is fetched again by
relink and carries the same leaked manifest, so the next `CHECK TABLE` repeats the cycle. Nothing detaches the part
without an explicit `CHECK TABLE`.

- `GIT_HASH` 38bfabf59d6ada99ec40744d907a7b3a55ad538a (`26.8.65.20001.altinityantalya`), binary `tmp/obs-eval/bin/clickhouse-38bfabf59d6a`.
- Work dir `tmp/proj-replicated/`; `server.log`, `s1.sql`, `s2.sql`, `config.xml` are there.
- Ports used: TCP 29301, HTTP 29302, interserver 29303, Keeper 29304, Raft 29305. All free before start. After start
  `ss -ltnp` showed only these five, all owned by the server pid. Raft listens on `*:29305`. Server stopped by PID
  (watchdog 3255605 / 3274160 with SIGTERM); ports free afterwards.
- Data: `ReplicatedMergeTree`, `Compact` part, 1.2M rows, projections `p_by_b` (aggregating) and `p_sort`,
  CAS disk on local object storage, `old_parts_lifetime = 1`.

## Scenario 1: single replica (table `t`)

Statements: `s1.sql` (CREATE, INSERT 1.2M rows, 2x ADD PROJECTION, 2x MATERIALIZE PROJECTION with `mutations_sync = 2`).

- Parts: `all_0_0_0` (inactive), `all_0_0_0_1` (inactive), `all_0_0_0_2` (active, 1200000 rows). `count()` 1200000.
  `system.replicas`: `queue_size 0`, `absolute_delay 0`, `is_readonly 0`, 1/1 replicas.
- Leak confirmed: the manifest of `all_0_0_0_2` (`pool/ca/cas/manifests/rootA/store/924/.../0000000000000001-0000000000000003/000001.zst`,
  `zstd -dc`, then `grep -a`) has 38 `tmp_proj` lines: 10 under `p_sort_1.tmp_proj/`, 10 under `p_sort_2.tmp_proj/`
  (the `_2` manifest from the first mutation has 38 too).
- `CHECK TABLE t` answer: `all_0_0_0_2  0  Part all_0_0_0_2 looks broken. Removing it and will try to fetch.`
- Server log (`ReplicatedMergeTreePartCheckThread`):
  - `Checking data of part all_0_0_0_2.`
  - `<Error> ... Code: 107. DB::Exception: ContentAddressed: file p_sort_2.tmp_proj not in manifest of store/924/...`
    (thrown at `ReplicatedMergeTreePartCheckThread.cpp:401`, called from `checkPartAndFix` line 480)
  - `Part all_0_0_0_2 exists in ZooKeeper and the local part was broken. Detaching it, removing from ZooKeeper and queueing a fetch.`
  - `Detached 3 parts covered by broken part all_0_0_0_2: all_0_0_0_2, all_0_0_0, all_0_0_0_1`
  - `Created entry queue-0000000005 to fetch missing part all_0_0_0_2`
- Second `CHECK TABLE t SETTINGS check_query_single_value_result = 0` right after: returned no rows (no part left).
- Detached: `broken_all_0_0_0_2` (38.46 MB), `covered-by-broken_all_0_0_0` (9.6 MB, the clean original insert),
  `covered-by-broken_all_0_0_0_1` (28.8 MB).
- Part check thread, 4 s later: `Part all_0_0_0_2 in zookeeper: false, locally: false` -> `No replica has part covering
  all_0_0_0_2 and a merge is impossible` -> `Going to replace lost part all_0_0_0_2 with empty part` ->
  `Created empty part all_0_0_0_2 instead of lost part` -> `Part all_0_0_0_2 is lost forever.`
  The GET_PART entry failed with `Code: 234 NO_REPLICA_HAS_PART`.
- State after: one active part `all_0_0_0_2` with 0 rows, `count()` 0 at 10, 30 and 60 s. Queue empty,
  `system.replicas.lost_part_count = 1`, `is_readonly = 0`, `absolute_delay = 0`. The replica reports itself healthy.
  `system.part_log` shows only `RemovePart` for the three originals, no error rows.
- Rows are not unreadable: they are gone from the table. The data survives only in `detached/` as the three prefixed directories.
- Restart: the table loads, `is_readonly` 0. The empty part is dropped by the empty-part cleanup (`Will drop empty part
  all_0_0_0_2`, `DROP RANGE ... log-0000000005`); the table has no active parts, `count()` 0.

## Scenario 2: does anything detach without `CHECK TABLE`? (table `t2`, same leak)

- Idle 4+ minutes plus `SELECT sum(a), sum(b), count()` (all columns), and two projection queries with
  `force_optimize_projection = 1` (`p_by_b`, `p_sort`): correct results (`719999400000 719999400000 1200000`),
  no `PartCheckThread` log lines at all, part active, `detached_parts` empty.
- Restart of the server with the leaked part: loads fine, part active, `count()` 1200000, nothing detached, no check.
- Code: the check thread acts only on parts enqueued via `enqueuePartForCheck` (`StorageReplicatedMergeTree.cpp`:
  broken-part callback from `MergeTreeData` on read failure, GET_PART with no source replica, selected-for-merge/mutate part
  missing in ZooKeeper, part not committed to ZK by the sink). None of them reads `tmp_proj` entries, so no background trigger fires.
  Caveat: a path that reads the whole part and raises a broken-part error would enqueue it. I did not find one.

## Scenario 3: two replicas (`t2` = r1 on root `rootB`, `t2b` = r2 on root `rootC`, same Keeper path and pool)

- `t2b` needs the projections in its CREATE (code 342 otherwise). It fetched `all_0_0_0_2` by relink; its manifest
  has 38 `tmp_proj` lines, same as r1.
- `CHECK TABLE t2`: `all_0_0_0_2  0  Part all_0_0_0_2 looks broken. Removing it and will try to fetch.` Part detached
  as `broken_all_0_0_0_2`, `Created entry queue-0000000005 to fetch missing part`.
- `count()` on `t2`: 0 for ~7 s, then the log shows `Fetching part all_0_0_0_2 from default:/clickhouse/tables/t2s/replicas/r2`,
  `offered by relink for content-addressed pool ...`, `Relink ... finished (no bytes transferred)`, `Fetched part`.
  `count()` back to 1200000 (5 s sample: `[]`, 25 s sample: `['all_0_0_0_2']`).
- The fetched manifest again has 38 `tmp_proj` lines, so the next `CHECK TABLE t2` repeated the whole cycle
  (second `Fetching part` in the log; 2 CHECKs gave 2 fetches). No loop without CHECK: in the idle minute after the fetch
  there were no further attempts. Per `CHECK TABLE`: one detach, one fetch, about 7 s without data on that replica.
  `t2b` kept serving 1200000 rows throughout.

## Scenario 4: recovery

- Two replicas, or before the damage: `OPTIMIZE TABLE t2b FINAL SETTINGS alter_sync = 2` produced a clean part
  `all_0_0_1_2` (1200000 rows); `SYSTEM SYNC REPLICA t2` copied it; `CHECK TABLE` returned 1 on both; `count()` 1200000.
  The leaked part stays as an outdated part until cleanup.
- After single-replica damage (table `t`): not recoverable by SQL. `ALTER TABLE t ATTACH PART 'covered-by-broken_all_0_0_0'`
  fails with `Code: 233 BAD_DATA_PART_NAME`; `ATTACH PARTITION ID 'all'` silently attaches nothing, since prefixed
  detached names are ignored. The usual fix, renaming the detached directory, is not possible on a CAS disk: the metadata
  is manifests, not directories. The clean 1.2M-row copy `covered-by-broken_all_0_0_0` exists in `detached`, but
  I found no supported way to attach it.
- Operator advice: do not run `CHECK TABLE` on `ReplicatedMergeTree` tables on CAS disks that ran `MATERIALIZE PROJECTION`
  on parts over 1048449 rows. Before any `CHECK TABLE`, run `OPTIMIZE ... FINAL` on a replica and let it replicate
  (verify with a manifest grep for `tmp_proj`).
