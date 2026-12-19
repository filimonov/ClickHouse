# Restoring a prefixed detached part on a CAS disk with `clickhouse disks`

**Verdict: a recipe exists, with the server stopped AND with the server running.**
`clickhouse disks ... -q "move <detached>/<prefixed> <detached>/<plain name>"` renames the detached ref; `ALTER TABLE ... ATTACH PART '<plain name>'` then works.
Caveats: the attached part gets a NEW block number; running the tool against a live server fences its mount lease once per invocation (server self-remounts).

- `GIT_HASH` 38bfabf59d6ada99ec40744d907a7b3a55ad538a (binary `tmp/obs-eval/bin/clickhouse-38bfabf59d6a`).
- Ports: TCP 31401, HTTP 31402, interserver 31403, Keeper 31404, Raft 31405. Free (`ss -ltn`) before start; after start only these five, owned by the server pid. After each stop: none listening. Stopped by exact pid (SIGTERM).
- Dir: `tmp/detached-recipe/` (`config.xml`, `s1.sql`, logs). Own configs; CAS disk `dcas` declared in `storage_configuration` (local object storage, `cas_server_root_id` rootA, `cas_unsafe_remount_no_delay` 1), policy `pcas`.

## Step 1: damaged state (recreated the leak)
`s1.sql`: `ReplicatedMergeTree`, Compact part, 1.2M rows, projections `p_by_b`, `p_sort` added and materialized (`mutations_sync = 2`), then `CHECK TABLE t`.
- CHECK: `all_0_0_0_2  0  Part all_0_0_0_2 looks broken. Removing it and will try to fetch.`
- `system.detached_parts`: `broken_all_0_0_0_2`, `covered-by-broken_all_0_0_0`, `covered-by-broken_all_0_0_0_1`. `count()` = 0.
- Table dir on the disk: `store/b55/b5565767-0e53-4437-8ef3-f0060e92167a`.

## Step 2: server STOPPED
```
clickhouse disks --config-file .../config.xml --disk dcas -q "ls store/b55/b5565767-0e53-4437-8ef3-f0060e92167a/detached"
  broken_all_0_0_0_2
  covered-by-broken_all_0_0_0
  covered-by-broken_all_0_0_0_1                      (exit 0)
clickhouse disks ... -q "move $D/detached/covered-by-broken_all_0_0_0 $D/detached/all_0_0_0"
  (no output)                                        (exit 0)
ls -> all_0_0_0, broken_all_0_0_0_2, covered-by-broken_all_0_0_0_1
```
After server start: `system.detached_parts` lists `all_0_0_0`. (On restart the empty replacement part was dropped and the table showed `all_0_0_0_1` active, 1200000 rows: the leaked intermediate part came back, so `count()` was 1200000 before the attach.)
- `ALTER TABLE t ATTACH PART 'all_0_0_0'`: exit 0. Log: `Attached part all_0_0_0 as all_3_3_0`. NEW block number (3), level 0.
- `count()` 2400000 (all_0_0_0_1 + attached copy: same rows twice, as expected). `sum(a)`, `sum(b)` = 2x 719999400000.
- Data readable. Projection NOT usable: `all_3_3_0` is the original pre-projection insert, `projections = []`; `force_optimize_projection = 1` gives code 584. Needs `MATERIALIZE PROJECTION` (the leak bug applies again on parts over 1048449 rows).
- `CHECK TABLE`: `all_3_3_0  1`. It broke `all_0_0_0_1` (the leaked part, `p_by_b_2.tmp_proj not in manifest`) and detached it as `broken_all_0_0_0_1`; an empty `all_0_0_0_1` replaced it. Final: `count()` 1200000, parts `all_0_0_0_1` (0 rows), `all_3_3_0` (1.2M).

## Step 3: server RUNNING
```
clickhouse disks ... -q "move $D/detached/covered-by-broken_all_0_0_0_1 $D/detached/all_9_9_0"
  (no output)  exit 0, 0.03 s
ls -> all_9_9_0, broken_all_0_0_0_1, broken_all_0_0_0_2
```
- No refusal, no hang. The tool succeeds against a live server.
- The running server saw it without restart: `system.detached_parts` listed `all_9_9_0`; `ATTACH PART 'all_9_9_0'` exit 0 -> `all_4_4_0` (1.2M rows, `count()` 2400000). This part is the leaked mutated one, so the next `CHECK TABLE` detached it again (`all_4_4_0 0 ... looks broken`). Attach works; the leak is a separate bug.
- Side effect in `server.log`: each `disks` invocation fences the server's mount lease: `CasMountLeaseRenewer: CAS mount renewal 'rootA' fenced ... classification=conflict`, followed by `CasPool: CAS whole-chain remount attempt N succeeded ... (writer_epoch=7 / 10)`. The server recovered within ~10 s, queries kept working. Treat as safe-but-noisy; prefer stopping the server for the rename.
- Not tested: concurrent writes to the same pool during the `move`.

## Step 4
Not needed: step 2 succeeded.

## Recipe (server stopped; also works running, see step 3)
1. `clickhouse client -q "SELECT name FROM system.detached_parts WHERE table='t'"` -> `covered-by-broken_all_0_0_0` ...
2. Table path: `SELECT data_paths` / `metadata_path` from `system.tables`; the disk path is `store/<xxx>/<table uuid>/`.
3. (Preferred) stop the server.
4. `clickhouse disks --config-file CFG --disk DISK -q "ls store/.../<uuid>/detached"` -> lists the prefixed names.
5. `clickhouse disks --config-file CFG --disk DISK -q "move store/.../<uuid>/detached/covered-by-broken_all_0_0_0 store/.../<uuid>/detached/all_0_0_0"` -> no output, exit 0. The disk must be declared in `storage_configuration`.
6. Start the server; `system.detached_parts` shows `all_0_0_0`.
7. `ALTER TABLE t ATTACH PART 'all_0_0_0'` -> exit 0; part appears as `all_<N>_<N>_0` with a new block number.
8. Check `count()`; re-materialize projections if the part predates them.
