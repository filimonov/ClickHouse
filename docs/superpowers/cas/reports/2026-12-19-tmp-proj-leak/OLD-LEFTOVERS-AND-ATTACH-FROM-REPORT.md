# REPORT fix round 2

Work dir for Part A: `cas-pr1/tmp/t5srv/` (copy of the `t3srv` config, fresh data/disks/keeper; ports 29401-29405; scope
MemoryMax=24G, swap 0, `max_server_memory_usage` 16 GiB). Scripts there: `a1.sh`, `a2setup.sh`, `left.sh`, `q.sh`.
Binaries: fixed `clickhouse-b0ca86833774`, unfixed `clickhouse-38bfabf59d6a` (`GIT_HASH` in the client version line).
`free -g` available at start: 84 GiB.

## Part A1: old leftovers on the fixed server

Setup (unfixed binary): five `MergeTree` tables `a1`..`a5`, one CAS disk/pool each, 2.5M rows in one block, `min_bytes_for_wide_part = 0`,
projections `p_by_b` (aggregating) and `p_sort` (sorting) added, then both materialized with `mutations_sync = 2`. Result for each:
active part `all_1_1_0_3`, `CHECK TABLE` -> `Code: 107 ... file p_sort_2.tmp_proj not in manifest of store/<xxx>/<uuid>/all_1_1_0_3/p_sort_2.tmp_proj`.
Active part manifest: 36 `.tmp_proj/` path entries (12 each for `p_sort_1..3.tmp_proj`) and 12 `p_sort.proj/` entries.
Server stopped by PID, fixed binary started on the same pools. Leftovers counted with `left.sh` (`"path":"...tmp_proj/` lines in the
manifest with the highest ordinal, which is the new active part):

| table | operation on the fixed server | new active part | `.tmp_proj/` entries in its manifest | `CHECK TABLE` |
|---|---|---|---|---|
| a1 | nothing (server start, then `CHECK TABLE`) | `all_1_1_0_3` (old) | 36 (unchanged) | fails, code 107 |
| a2 | `OPTIMIZE TABLE a2 FINAL SETTINGS alter_sync = 2` | `all_1_1_1_3` | 0 | passes |
| a3 | `ALTER TABLE a3 UPDATE c = c + 1 WHERE 1` (unrelated column), `mutations_sync = 2` | `all_1_1_0_4` | 0 | passes |
| a4 | `ALTER TABLE a4 UPDATE b = b + 1 WHERE 1` (column the projections read), `mutations_sync = 2` | `all_1_1_0_4` | 0 | passes |
| a5 | `MATERIALIZE PROJECTION p_by_b`, then `p_sort`, `mutations_sync = 2` | `all_1_1_0_5` | 0 | passes |

Every one of the four rewriting operations produces a part with no leftovers; only a plain load keeps them. Row count stayed 2500000 each time.

## Part A2: `ATTACH PART '<name>' FROM '<prefixed directory>'` on a CAS disk, fixed binary, server running

The statement form exists in the parser (`ATTACH PART '<name>' FROM '<directory in detached>'`, `command->from`) and `MergeTreeData::tryLoadPartsToAttach`
validates both names. No `clickhouse-disks`, no server stop.

Setup (unfixed binary): `r1` = `ReplicatedMergeTree('/clickhouse/tables/r1', 'r1')`, single replica, same shape as above, then
`CHECK TABLE r1` -> `all_0_0_0_2 0 Part all_0_0_0_2 looks broken. Removing it and will try to fetch.`; detached:
`broken_all_0_0_0_2`, `covered-by-broken_all_0_0_0`, `covered-by-broken_all_0_0_0_1`; `count()` 0 (empty part replaces the lost one).
Contents: `covered-by-broken_all_0_0_0` = the clean insert (no projections); `covered-by-broken_all_0_0_0_1` = first mutation (only `p_by_b`, 24 leftover
entries); `broken_all_0_0_0_2` = both projections, 36 leftover entries. Each holds 2500000 rows. After switching to the fixed binary the empty
part was dropped on load, `count()` 0, same three directories in `detached`.

Transcript (fixed binary, `DROP PARTITION ID 'all'` between cases to reset to 0 rows):

```
> ALTER TABLE r1 ATTACH PART 'all_0_0_0' FROM 'covered-by-broken_all_0_0_0'
  -> OK. active: all_3_3_0, 2500000 rows; count() 2500000; the directory is gone from detached
> CHECK TABLE r1   -> all_3_3_0 1 (passes)

> ALTER TABLE r1 DROP PARTITION ID 'all'   -> count() 0
> ALTER TABLE r1 ATTACH PART 'all_0_0_0_2' FROM 'broken_all_0_0_0_2'     (both projections, 36 leftovers)
  -> OK. active: all_5_5_0, 2500000 rows; its manifest has 36 .tmp_proj/ entries
> OPTIMIZE TABLE r1 FINAL SETTINGS alter_sync = 2  -> all_5_5_1, 2500000 rows, 0 leftovers
> CHECK TABLE r1   -> all_5_5_1 1 (passes)

> ALTER TABLE r1 DROP PARTITION ID 'all'   -> count() 0
> ALTER TABLE r1 ATTACH PART 'all_0_0_0_1' FROM 'covered-by-broken_all_0_0_0_1'   (24 leftovers)
  -> OK. active: all_7_7_0, 2500000 rows
> CHECK TABLE r1 (before any OPTIMIZE)
  -> all_7_7_0 0 Part all_7_7_0 looks broken. Removing it and will try to fetch.
  -> detached again as broken_all_7_7_0; an empty all_7_7_0 replaces it ("Part all_7_7_0 is lost forever", single replica); count() 0
```

Plain `MergeTree` (`m1`, same shape, leaked part `all_1_1_0_3` detached by `ALTER TABLE m1 DETACH PART 'all_1_1_0_3'`, which keeps the plain name):
```
> ALTER TABLE m1 ATTACH PART 'all_1_1_0_3'   -> OK, active all_4_4_0, 2500000 rows, 36 leftovers
> CHECK TABLE m1   -> all_4_4_0 0 Code: 107 ... p_sort_2.tmp_proj not in manifest ...   (reports only; part stays active, count() 2500000)
> OPTIMIZE TABLE m1 FINAL   -> all_4_4_1, 0 leftovers
> CHECK TABLE m1   -> all_4_4_1 1
> ALTER TABLE m1 DETACH PART 'all_4_4_1'; ALTER TABLE m1 ATTACH PART 'all_4_4_1' FROM 'all_4_4_1'  -> OK, all_5_5_0, 2500000 rows
> ALTER TABLE m1 ATTACH PART 'all_1_1_0' FROM 'nope_all_1_1_0'  -> Code: 233 BAD_DATA_PART_NAME: Detached part "nope_all_1_1_0" not found.
```
A prefix on a plain `MergeTree` part: no SQL statement I know produces one (`DETACH PART` and `DETACH PARTITION` keep the plain name;
`ignored_`/`inactive_` come only from `ATTACH PARTITION` over intersecting detached parts, which I did not set up). The prefixed names in the
cases above are the ones `CHECK TABLE` on a `ReplicatedMergeTree` table produces.
Server error log: no mount-lease or fencing message during any of the cases; the only `<Error>` lines are the expected part-check ones and the deliberate `nope_` statement.
Observations used for the docs: the attached part gets a new block number; overlapping ranges attach as duplicate rows (each directory holds 2500000
rows of the same insert); a part with leftovers carries them over; on a `ReplicatedMergeTree` table `CHECK TABLE` detaches it again until `OPTIMIZE ... FINAL`
(or a mutation) rewrites it; on `MergeTree` `CHECK TABLE` only reports.

## Part B: what changed (commit `2fdf44861467`, one commit on top of `b0ca86833774`, nothing pushed)

- B1 (06184, 06185): wildcard `rm` and its comment removed. `report` now ends with `DROP TABLE ... SYNC`, `SYSTEM CAS FORGET '<db>_<name>'`, `rm -rf "${CLICKHOUSE_DISKS_FILES:?}/${CLICKHOUSE_DATABASE:?}_<name>_pool"`
  (the order the neighbours `05394`, `05395`, `05396`, `04290` use). Server `err.log` during the runs: no "mount lease not held" or "Cannot drop table" line, no `<Error>` line; `disks/` empty after the runs.
  Tag `zookeeper` added to 06184 only (06185 has no `ReplicatedMergeTree`). `long` not added: runs take 4-6 s in the release build.
  Positive control: the key is now `newest_manifest_has_projection`: the `p.proj/` entry is looked up only in the newest manifest directory of the pool (highest `<epoch>-<build>` name,
  i.e. the part the rebuild published last); `leftovers` still counts `.tmp_proj/` in every manifest. Red on the unfixed binary shows it (`leftovers 40..360`, `newest_manifest_has_projection 1`).
  References updated for the key. Row counts: comments name the source (`min_insert_block_size_rows`, 1048449 by default, kept by the tags); 06184 `ROWS` 2400000 = 2.29x; 06185 `t_levels` raised from 12M to 16M rows (1.5x the ten blocks that force a second level); `t_delete`/`t_dedup`/`t_packed` stay 2.4M (2.29x). 06185 header no longer says "plain merge".
- B2: `temporaryProjectionDirectory` (anonymous namespace): the routed file path without trailing slashes must be one component ending in `.tmp_proj`; the `/` check keeps `p.proj/other.tmp_proj` out. Comment cut to the constraint. New test `CASTransactionNestedRemove.LeavesTemporaryProjectionNestedInAnotherDirectory`.
  Red before the edit (`build/test_fix2_red.log`): `committedPaths ... Which is: { "a.bin" }` against `{ "a.bin", "p.proj/other.tmp_proj/x.bin" }`, the other 8 of the suite passed; green after. No shared constant for the suffix exists outside `src/Storages`, so the local one stays.
- B3: exception stated in the `.cpp` inventory (`Remove:` line) and in the `.h` `Remove` class description.
- B4: `MergeProjectionPartsTask.cpp` comment is two lines, with the stated reason.
- B5: suite header says temporary projection directories; `KeepsCommittedBaseEntries` now puts `p_1.tmp_proj/x.bin` in the committed base with nothing staged under it and expects it to stay (the code discards staged entries only; `StagedOverBase` covers base plus staged, so this case differs); `WorksWhileAdmissionRefuses` comment now says not gated, local staged payloads, store-side removal best effort.
- B6: section rewritten from A1/A2 (`ATTACH PART ... FROM`, no server stop, no `clickhouse-disks`, no lease seconds, no UUIDs, anchor kept).

## Part C evidence

- Build: `cd cas-pr1/build; flock ... ninja unit_tests_dbms clickhouse` under `MemoryMax=56G`, log `build/build_fix2.log` (exit=0); the red build log is `build/build_fix2_red.log` (exit=0).
- Unit: `./src/unit_tests_dbms --gtest_filter='CAS*:Cas*:ContentAddressed*'` -> 6177 tests, all passed, 2 disabled (`build/test_fix2_unit.log`). No `LOGICAL_ERROR` test added, so no sanitizer split needed.
- Stateless (runner copy `tmp/t4srv/root`, config `tmp/t6srv/`, `run.sh`, ports 29401-29405, scope 24G, `max_server_memory_usage` 16 GiB), new binary `build/programs/clickhouse`:
  06184 x3 OK (5.2 s each), 06185 x3 OK (4.4 s each) (`build/test_fix2_new_0618{4,5}_{1,2,3}.log`, `build/test_fix2_new_times.log`); both together with `--jobs 2`: both OK (`build/test_fix2_new_parallel.log`).
  Unfixed binary `clickhouse-38bfabf59d6a` on the same config: 06184 FAIL (`leftovers` 40/60/38/57/60/60, `check 0`), 06185 FAIL (`leftovers` 40/40/2/360, `check 0`), both with `newest_manifest_has_projection 1` (`build/test_fix2_unfixed_0618{4,5}.log`).
- Style: `bash ci/jobs/scripts/check_style/check_cpp.sh` (`tmp/fix2_cpp.out`): the only lines naming a changed file are 37 existing "Could not find setting" lines about `ContentAddressedMetadataStorage.cpp`, none from the changed lines. I did not run `check_style.py`.
- `free -g` minimum "available": 84 GiB at every check. Servers stopped by exact PID (263131, 264030, 264784, 265221, 269616, 279602); `ss -ltn | grep 2940` empty.

## Deviations and concerns

- The brief's A2 `ATTACH PART ... FROM` form worked, so the recipe is SQL-only. A prefix on a plain `MergeTree` part could not be produced by SQL; that case is only the plain-name `ATTACH PART` and `ATTACH PART ... FROM` with a plain directory.
- First positive-control query used `dirname`, which does not exist in this build; replaced by `replaceRegexpOne(_path, ...)`. Found by the first stateless run, fixed before any commit.
- "Newest manifest" is the highest-named manifest directory of the pool, which is the active part only while nothing else publishes after the rebuild; true in every case of the two tests (one table per pool). It would not catch a rebuilt part that is not the newest manifest.
- The docs sentence "a part attached from before a projection was added has no projection" was kept from the earlier section; I saw it in `DETACHED-RECIPE-REPORT.md`, not in a run of this round.
- `CHECK TABLE` on the fixed binary was not run on a `ReplicatedMergeTree` part freshly produced by the fixed binary in this round beyond the stateless tests (06184 `t_replicated` passes).
- The 06185 `t_levels` increase to 16M rows did not change the run time noticeably (4.4 s whole test).
