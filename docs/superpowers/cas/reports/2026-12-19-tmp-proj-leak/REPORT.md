# Temporary projection files in the published CAS manifest

**Verdict: TRUE for the manifest, overstated for GC.** When a mutation rebuilds a projection from >= 2 temporary
projection parts, the published part manifest keeps every consumed `<proj>_<n>.tmp_proj/*` entry next to the final
`<proj>.proj/*`. The blobs stay referenced while that part version is alive. They are reclaimed after the part is
removed (merge/OPTIMIZE plus outdated-part cleanup, then GC). "Never reclaimed" is not what happens.
Also: `CHECK TABLE` fails on the affected parts.

GIT_HASH: 38bfabf59d6ada99ec40744d907a7b3a55ad538a (version 26.8.65.20001.altinityantalya)

## Ports
Own minimal config (`config.xml` here). Only `127.0.0.1:19731` (TCP) and `127.0.0.1:19732` (HTTP) were free before
start and were the only server listeners after start (`ss -ltnp`). Stopped by exact PID. No docker, no extra ports.

## Reproducer (default server settings; only the insert is shaped to give 1.1M-row parts)
```sql
CREATE TABLE t1 (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS disk = disk(type = object_storage, object_storage_type = local, metadata_type = cas,
  cas_unsafe_remount_no_delay = 1, name = 'dpl', cas_server_root_id = 'rootpl', path = '<dir>/pool/'),
  min_bytes_for_wide_part = 0;   -- Wide;  Compact: 1000000000000
INSERT INTO t1 SELECT number, number FROM numbers(1300000);
INSERT INTO t1 SELECT number + 1300000, number FROM numbers(1300000);   -- parts of 188047 and 1111953 rows
ALTER TABLE t1 ADD PROJECTION p_by_b (SELECT b, sum(a) GROUP BY b);    -- aggregating
ALTER TABLE t1 ADD PROJECTION p_sort (SELECT a, b ORDER BY b);          -- normal
ALTER TABLE t1 MATERIALIZE PROJECTION p_by_b SETTINGS mutations_sync = 2;
ALTER TABLE t1 MATERIALIZE PROJECTION p_sort SETTINGS mutations_sync = 2;
```
Threshold: `min_insert_block_size_rows` (default 1048449) of projection output per temporary part
(`MutateTask.cpp` ~2276-2305). Parts whose projection emits <= 1048449 rows (188047 rows here) produce 1 temporary
part and publish clean manifests.

## Evidence
- Server log: `MergeProjectionPartsTask: Selected 2 projection_parts from p_by_b_1 to p_by_b_2` / `Merged 2 parts in level 0 to p_by_b_4`
  for `all_2_2_0_5`, `all_4_4_0_5`; same for `p_sort` in `_6`. 1-part cases: `Selected 1 projection_parts`.
- Manifests (zstd JSON lines under `pool/ca/cas/manifests/rootpl/store/c53/...`), decoded with `zstd -dc`:
  the manifests of `all_2_2_0_5`, `all_4_4_0_5`, `all_2_2_0_6`, `all_4_4_0_6` contain 40 `tmp_proj` lines each;
  manifests of the 1-temp-part parts (`all_1_1_0_*`, `all_3_3_0_*`) and of the merged result contain none.
  Active `all_2_2_0_6` lists `p_by_b.proj/*`, `p_sort.proj/*` AND `p_sort_1.tmp_proj/{a,b}.bin, *.cmrk2, checksums.txt,
  columns*.txt, count.txt, primary.cidx, serialization.json ...`, `p_sort_2.tmp_proj/...` (blobs 4199418 B and 253804 B
  vs final 4453222 B: the temporaries are the same data again).
  The `_5` manifests list `p_by_b_1.tmp_proj/*` and `p_by_b_2.tmp_proj/*`.
- Wide and Compact both leak (Compact `t2`, 2.5M rows, one part: `Selected 3 projection_parts`, manifests 2 and 3 have
  57 `tmp_proj` lines). Aggregating and sorting projections both leak.
- `CHECK TABLE t1`: `all_2_2_0_6` and `all_4_4_0_6` fail with `Code: 107 ... file p_sort_2.tmp_proj not in manifest of
  store/.../all_4_4_0_6/p_sort_2.tmp_proj. (FILE_DOESNT_EXIST)`; the clean parts return 1. Same failure on Compact `t2`.
- `SYSTEM CAS FSCK`: `Ok`, 0 missing/mismatched, 0 unreferenced (the blobs are legitimately referenced).
- Query results are correct: projection vs `optimize_use_projections = 0` identical (1300000 groups, sum 3379998700000;
  Compact 2500000 / 3124998750000, also after DETACH/ATTACH).
- Bytes: Compact part of 2.5M rows: 3 unique temporary blobs, 20.0 MB, inside a manifest whose unique blobs total
  60.1 MB (digest overlap between a/b columns makes unique counts small in this synthetic data). Wide `all_2_2_0_6`:
  about 4.45 MB of extra unique blobs, i.e. about 100% of one projection's size per rebuilt projection.
- Reclaim: `OPTIMIZE ... FINAL` merged into `all_1_4_1_6` with a clean manifest (no `tmp_proj`; merge path is fine).
  The old part manifests stayed until the outdated parts were removed (`old_parts_lifetime=1`, removal ran about 5 min
  later because the adaptive cleanup interval was 300 s). After removal and 6 `SYSTEM CAS GC RUN`: 1 manifest left,
  12 blobs, FSCK `Ok`, 0 unreferenced.

## User impact
Any user: MATERIALIZE PROJECTION (or a mutation that rebuilds a projection) on a part whose projection output exceeds
1048449 rows, default settings, Wide or Compact. Part size on disk is inflated by roughly one extra projection copy
until the part is merged or dropped; `CHECK TABLE` reports the part as failed.

## Not run
Server restart (only DETACH/ATTACH), cloud S3 object store, packed parts, `UPDATE`/`DELETE` mutations that rebuild
projections (only MATERIALIZE), the reviewer's separate-transaction trace by code (not stepped through), replicated tables.
Files: `run1.sql`, `run2.sql`, `server.log`, `pool/`, `pool2/`.
