# Known issues on a CAS disk: reproduction report

Binary: `tmp/obs-eval/bin/clickhouse-a8e14e69ce1a`, `GIT_HASH` = `a8e14e69ce1ab168a500eece3c18d48807d5c6ee`, version 26.8.65.20001.altinityantalya.
Setup: single server, embedded Keeper, CAS disk `cas` = `object_storage_type=local`, `metadata_type=cas`, `cas_unsafe_remount_no_delay=1`.
Control = default local disk of the same server. All commands ran under `systemd-run --scope -p MemoryMax=16G -p MemorySwapMax=0`, `max_server_memory_usage` 10 GiB.
Configs: `srv/config.xml`, `srv/config.d/storage.xml`, `srv2/` (case 10 only). Case files: `cases/`. Raw output: `logs/`. Wrappers: `run.sh` (client, echo), `restart.sh`.

## Summary table

| # | Case | Task | Verdict | What the user sees on CAS | Default disk | Workaround |
|---|---|---|---|---|---|---|
| 1 | Persistent `Join` / `Set` | CAS-318 | REPRODUCED | `INSERT` fails: `Code: 48 ... Autocommit writes are not supported for content part files on a content-addressed disk. (NOT_IMPLEMENTED)`. The rejected rows stay visible in memory (`joinGet` returns `a`), after a server restart the table is empty (`joinGet` returns empty, `IN` matches 0 rows). `Log`, `TinyLog`, `StripeLog` work (insert, restart, append). | Insert works, data survives restart | Keep `Join`/`Set` with `persistent = 1` on a non-CAS disk |
| 2 | `TRUNCATE` then `INSERT` on `Join`/`Set` | CAS-194 | NOT REPRODUCED (unreachable) | The retry-later window cannot be observed: every `INSERT` into a persistent `Join`/`Set` on CAS already fails with the CAS-318 error, before and after `TRUNCATE`. `TRUNCATE` itself succeeds. `Log`/`TinyLog`/`StripeLog`: `TRUNCATE` then `INSERT` works at once. | works | none needed; goes away with CAS-318 only if that is fixed |
| 3 | `always_use_copy_instead_of_hardlinks = 1` | CAS-111 | REPRODUCED | Accepted at `CREATE` and at `ALTER ... MODIFY SETTING`. Then a mutation never finishes: `system.mutations` shows `is_done = 0`, `latest_fail_reason = Code: 48 ... Autocommit writes are not supported for content part files on a content-addressed disk. (NOT_IMPLEMENTED)`. For a `DELETE` that leaves a Wide part unchanged: `Code: 48 ... The operation 'generateObjectKeyForPath' is not implemented for a content-addressed disk ... (NOT_IMPLEMENTED)`. With `mutations_sync = 2` the client gets `Code: 341 ... Exception happened during execution of mutation ... (UNFINISHED)`. `ATTACH PARTITION FROM` and `REPLACE PARTITION` (setting on both tables, same disk) work. | Mutation completes (`sum(a)` 50005000) | `ALTER TABLE ... RESET SETTING always_use_copy_instead_of_hardlinks`; the stuck mutation then completes by itself (verified) |
| 4 | `encrypted` disk over the CAS disk | CAS-112 | NOT REPRODUCED as described (behaviour differs: refused at config load) | The server does not start: `Code: 48. DB::Exception: Encrypted disk cannot wrap a content-addressed disk (cas). Use server-side encryption of the object storage instead: Disk enc. (NOT_IMPLEMENTED)`. No table can be created. | n/a | Remove the `encrypted` disk from the config |
| 5 | Names `detached` / `moving`, `Ordinary` database | CAS-261 | REPRODUCED (Ordinary only) | Needs `allow_deprecated_database_ordinary = 1`. Ordinary DB, table `detached` or `moving`: `CREATE TABLE` fails `Code: 48 ... ContentAddressedTransaction::writeFile: not a part file path: data/k5o/detached/format_version.txt. (NOT_IMPLEMENTED)`, table is not created. Ordinary DB named `detached`: `CREATE TABLE` succeeds, first `INSERT` fails `Code: 49 ... ContentAddressed: moveDirectory from data/detached/t1/tmp_insert_all_1_1_0/ to data/detached/t1/all_1_1_0/ has an unsupported shape. (LOGICAL_ERROR)`. Atomic DB named `detached`, Atomic tables named `detached`/`moving`, ordinary-named Ordinary table: insert, merge, detach/attach partition and part all work. | All of them work | Use an `Atomic` database; do not name an Ordinary DB or its tables `detached`/`moving` |
| 6 | Second `FREEZE WITH NAME 'x'` | CAS-260 | REPRODUCED | Second `FREEZE WITH NAME 'x'` of the same table succeeds silently. With the same part name holding other files (Ordinary DB, table dropped and recreated with fewer columns, part `all_1_1_0` again), the latest shadow manifest holds the union: files of the old part (`junk.bin`, `junk.cmrk2`, `junk.size.bin`, `junk.size.cmrk2`) next to the new part's files. | `Code: 84 ... Directory .../shadow/x/data/k6/t_def/all_1_1_0 already exists and is not empty. (DIRECTORY_ALREADY_EXISTS)` | Use a fresh name for each `FREEZE` |
| 7 | `KILL QUERY ... SYNC` on `OPTIMIZE ... FINAL` | CAS-584 | REPRODUCED in kind, not CAS-specific here | The kill does not stop the merge. `KILL QUERY SYNC` returned after 12.96 s, when the merge finished (OPTIMIZE total 15.0 s, 24 parts, 2.8 GiB). Client gets `Code: 394 ... killed in pending state. (QUERY_WAS_CANCELLED)`. | Same behaviour: kill returned after 3.65 s = merge end (OPTIMIZE total 5.7 s). The CAS merge was about 2.7 times slower here, so the wait scales with merge time | `SYSTEM STOP MERGES db.t` cancels the merge: 0.05 s, client gets `Code: 236 Cancelled merging parts. (ABORTED)` (CAS and default alike) |
| 8 | Memory limit while reading | CAS-341 / CAS-523 | NOT REPRODUCED | `Code: 241 ... Query memory limit exceeded: would use 5.20 MiB ..., maximum: 976.56 KiB (MEMORY_LIMIT_EXCEEDED)` in 0.1 s, also right after a server restart (cold) and with limits from 100000 to 4000000 on six tables. No `Code: 210`. | same code 241, 0.07 s | none needed |
| 9 | Failed `DROP` blocks retries | CAS-544 | NOT CHECKED, needs a fault | See the task: needs 100 catalog conflicts or a memory-limit hit inside a catalog read after a failed `DROP`. Not producible by SQL alone. | | |
| 10 | Replica killed mid `MOVE PARTITION` | CAS-253 | NOT REPRODUCED in 3 attempts | 3 attempts, `kill -9` of replica r2 while `MOVE PARTITION ID 'all' TO VOLUME` ran over 600 parts: killed with 418/182, 512/88, 156/444 parts on local/CAS. After restart `count() = uniqExact(id) = 600000` on both replicas, all 600 parts on the local volume, empty queue. | n/a | |
| 11 | Needs a fault | CAS-393, CAS-113, CAS-177, CAS-417 | NOT CHECKED, needs a fault | | | |
| 12 | Tests excluded on CAS | see below | see table | | | |
| 13a | `DROP TABLE` then `CREATE TABLE` of the same name in an `Ordinary` DB | none | REPRODUCED (new) | `CREATE TABLE` right after `DROP TABLE ... SYNC` fails `Code: 210 ... CAS write could not be committed (CAS namespace 'ki_r1/data/k6/t_cas@cas@' is Removing in the catalog: writes are refused ...; retry later ...). (NETWORK_ERROR)`. Succeeded after about 1.5 to 3 min (GC round). Misleading code (a network error). | works at once; `Atomic` DB works at once too | Use `Atomic`, or retry after a few minutes |
| 13b | `BACKUP` of a table in an `Ordinary` DB | none (header of tests in case 12) | REPRODUCED | `Code: 344 ... BACKUP via temporary hard links is not supported on a CAS disk yet; use an Atomic database ... (SUPPORT_IS_DISABLED)` | `BACKUP` works; Atomic CAS table `BACKUP` works (`BACKUP_CREATED`) | Use `Atomic` |
| 13c | `use_reader_executor = 1` | none | Silently ignored on CAS | Results correct; the executor does not engage (`04327`: first six counters 0, `04328`: 0). | engages | none; setting is experimental |

A 40-statement DDL/mutation battery (`ADD/MODIFY/DROP COLUMN`, lightweight and heavy `DELETE`, `UPDATE`, index, projection, `OPTIMIZE`, `CHECK`, `DETACH/ATTACH TABLE`, `RENAME`, `EXCHANGE`, `CREATE ... AS SELECT`, `FREEZE`, `ATTACH PARTITION FROM`, `MOVE PARTITION TO TABLE`, materialized view, async insert, `TRUNCATE`) gave the same output on CAS and on the default disk (`cases/c13_cas.sql`, `cases/c13_def.sql`, normalised diff `logs/c13_cas.norm` vs `logs/c13_def.norm`: only the row order of one `CHECK TABLE` result differs). Seven statements errored identically on both (my partition expressions on an unpartitioned table).

## Per case: statements and outputs

### 1 and 2 (CAS-318, CAS-194)
Files: `cases/c1_join_set.sql`, `cases/c1_after_restart.sql`, `cases/c2_truncate.sql`; output `logs/c1_before_restart.txt`, `logs/c1_after_restart.txt`, `logs/c2.txt`.
```
CREATE TABLE k1.j_cas (k UInt64, v String) ENGINE = Join(ANY, LEFT, k) SETTINGS persistent = 1, disk = 'cas';
INSERT INTO k1.j_cas VALUES (1,'a'),(2,'b');   -- Code: 48 ... Autocommit writes are not supported for content part files ... (NOT_IMPLEMENTED)
SELECT joinGet('k1.j_cas','v',toUInt64(1));    -- a   (rows from the failed insert are in memory)
-- restart
SELECT joinGet('k1.j_cas','v',toUInt64(1));    -- (empty)   default disk: a
SELECT count() FROM numbers(5) WHERE number IN k1.s_cas;  -- 0   default disk: 2
```
`Set` identical. `Log`/`TinyLog`/`StripeLog` on `cas`: 1000 rows before and after restart, append gives 1010.
`TRUNCATE TABLE k1.j_cas; INSERT ...` gives the same NOT_IMPLEMENTED, so the CAS-194 "retry later" error is not reachable. I did not test how long that window lasts for the same reason.

### 3 (CAS-111)
Files: `cases/c3_copy_mode.sql`, `cases/c3c.sql`, `cases/c3d.sql`; output `logs/c3.txt`, `logs/c3c.txt`, `logs/c3d.txt`.
```
CREATE TABLE k3c.a_cas (id UInt64, a UInt64, b String) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas', min_bytes_for_wide_part=0;
ALTER TABLE k3c.a_cas MODIFY SETTING always_use_copy_instead_of_hardlinks = 1;     -- accepted
ALTER TABLE k3c.a_cas UPDATE a = a + 1 WHERE 1 SETTINGS mutations_sync = 0;        -- mutation_2.txt is_done=0, parts_to_do=1, NOT_IMPLEMENTED, never finishes
ALTER TABLE k3c.b_cas DELETE WHERE id = 1000000 ...  -- table created with the setting; latest_fail_reason: ... 'generateObjectKeyForPath' is not implemented for a content-addressed disk ... (NOT_IMPLEMENTED); parts_to_do = 2
ALTER TABLE k3c.a_cas RESET SETTING always_use_copy_instead_of_hardlinks;          -- stuck mutation completes (sum(a) 50005000)
```
One table (`k3.t_cas`, setting set by `ALTER`, then `UPDATE`, then `DELETE`) first failed and later completed both mutations; I did not find out why, so only the clean tables above are cited. Retries survive a server restart (`k3.t_cas3` mutation still `is_done = 0` after restart).

### 4 (CAS-112)
Config: `<enc><type>encrypted</type><disk>cas</disk><path>enc/</path><key>1234567890123456</key></enc>`. Server start aborts; log `logs/case4_encrypted_config_load_err.log`, line in `logs/case4_line.txt`. Impact: a config with this disk takes the whole server down at start-up, not only the table.

### 5 (CAS-261)
Files: `cases/c5_names.sql`, `cases/c5b.sql`, `cases/c5c.sql`; output `logs/c5.txt`, `logs/c5b.txt`, `logs/c5c.txt`. Messages are quoted in the table. Release build: the `LOGICAL_ERROR` is an exception (code 49), the server stays up.

### 6 (CAS-260)
Files: `cases/c6_freeze.sql`, `cases/c6b.sql`, `cases/c6c_phase1.sql`, `cases/c6c_phase2.sql`; output `logs/c6*.txt`.
Shadow manifests are under `srv/disks/cas_pool/ca/cas/manifests/ki_r1/shadow/y/data/k6w/w/`; the newest one (`...06e`) lists the old part's `junk.*` files plus the new part's files; the one before (`...06d`) lists only the new part's. I read file lists with `zstd -dc ... | grep -o '"path":"..."'`. I did not restore from the shadow, so "mixed" means the manifest content, not a failed restore.
`CREATE TABLE` of the same name in an Ordinary DB after `DROP` needed to wait for GC (case 13a); phase 2 ran about 100 s after phase 1.

### 7 (CAS-584)
Files: `cases/c7_setup.sql`, `cases/c7_setup_def.sql`, `cases/c7_kill.sh`, `cases/c7_stop.sh`; output `logs/c7_kill.txt`, `logs/c7_kill_def.txt`, `logs/c7_stop.txt`.
Data: 24 parts, 24 million rows, 2.78 GiB, local object storage. The task's 399 to 442 s was on a slow remote store; here the merge takes 15 s, so only the mechanism is shown (kill waits for merge end), not the long wait. `system.merges` showed the merge at progress 1 two seconds in on CAS (read finished, writing/uploading).

### 8 (CAS-341 / CAS-523)
Files: `cases/c8_memlimit.sql`, `cases/c8_cold.sql`, `cases/c8b_setup.sql`; output `logs/c8.txt`, `logs/c8_cold.txt`, `logs/c8b.txt`. Local object storage does not reproduce the S3 cold-manifest read the CI failure came from, so this says nothing about S3.

### 10 (CAS-253)
Files: `cases/c10_attempt.sh`, `c10_run.sh`, `pair.sh`; output `logs/c10_attempt6.txt`, `7`, `8` (the counted attempts); `1`, `2`, `4`, `5` were setup failures or a kill after the move had ended and do not count.
Setup: r1 on 127.0.0.1, r2 on 127.0.0.2 (same ports), one shared CAS pool directory, `cas_server_root_id` ki_r1 / ki_r2, policy `local_cas` (volumes `loc` local, `cvol` CAS, `move_factor` 0), merges disabled through `max_bytes_to_merge_at_*_pool = 1`. Both servers ran in one scope; `kill -9` by exact PID. Limits: local object storage moves 600 parts in about 0.5 s, so the kill window is narrow; the real defect was seen on S3 chaos runs only.

## Excluded tests (case 12)

The brief said 10 files; `grep -l "no-cas-storage" -r tests/queries/0_stateless` in `cas-pr1` finds 7. The tag means "do not run when the default MergeTree storage is itself CAS".

| Test | Reason (header) | Run on my server | Feature |
|---|---|---|---|
| `02980_s3_plain_DROP_TABLE_MergeTree.sh` | Ordinary DB `BACKUP` uses temporary hard links, not supported on CAS (code 344) | Not run (needs S3 plain). Claim reproduced separately: 13b | `BACKUP` in an Ordinary database |
| `02980_s3_plain_DROP_TABLE_ReplicatedMergeTree.sh` | same | same | same |
| `03350_alter_table_fetch_partition_thread_pool.sql` | 100-part `FETCH PARTITION` in parallel can read a torn shared `detached` ref (`CANNOT_READ_ALL_DATA` / `NO_FILE_IN_DATA_PART`) | Ran with `disk='cas'` 4 times: output equals the reference every time (100 / 100 / 1) | `FETCH PARTITION` fan-out |
| `04286_cas_remote_data_paths.sh` | Not a CAS defect: creates its own inline CAS disk; on CAS-default lanes `system.remote_data_paths` walks the whole shared pool and exceeds the 600 s timeout | Not run (needs the test harness variables) | `system.remote_data_paths` cost |
| `04316_reader_executor_basic.sql` | `use_reader_executor` never engages on CAS (`file_view` stage) | Ran with `disk='cas'`: data correct, last check `0` instead of `1` | `use_reader_executor` |
| `04327_reader_executor_metrics.sql` | same | Ran: first two checks and the fourth are `0`, reference `1` | same |
| `04328_reader_executor_kpi_async_metric.sql` | same | Ran: first check `0`, reference `1` | same |

Run method: table `SETTINGS` rewritten to add `disk = 'cas'`, executed with `clickhouse-client -d k12 -n`; I compared against the `.reference` files by eye, not with `clickhouse-test`.

## Limits

- Local object storage only. S3 timing, S3 cold manifest reads (case 8), long merge uploads (case 7) and S3 chaos (case 10) are not covered.
- `cas_unsafe_remount_no_delay = 1` was on, so restart behaviour with a mount lease delay was not seen.
- Case 9 and the four tasks in item 11 need a fault; not run.
- Case 10: three counted attempts, none reproduced; this is "not reproduced in 3 attempts", not "fixed".
- Case 2: the retry-later window could not be tested because inserts already fail; `Log`-family engines have no such window.
- Case 12: the three reader-executor tests and `03350` were run by hand against the `.reference`; the two `02980` tests and `04286` were not run.
- One unexplained observation (case 3, see above) and the `Ordinary`-DB tests all need `allow_deprecated_database_ordinary = 1`.
- Nothing was built, fixed or pushed. All servers were stopped by PID; `ss -ltn | grep 2930` is empty.
