# Retained CAS transaction memory: measurement report

## Answer

On a CAS disk, a table with a projection keeps about **15 KB to 570 KB of heap per created part** that the same table without a projection does not keep. The amount equals the **inline files of the parent part**: `statistics.packed`, `serialization.json`, `columns_substreams.txt`, `columns.txt`, skip-index files. It is freed by `DETACH`/`ATTACH` and by restart.

| Table shape (compact parts, merges stopped) | Retained per part |
|---|---|
| 7 columns, 2000 rows, no skip index (S7) | 15 KB |
| + 1 bloom_filter index, 2000 rows (S1) | 28 KB |
| + 1 bloom index, 20000 rows (S2, N=500) | 67 KB |
| same, N=2000 (T2) | 78 KB |
| + 3 bloom indexes, 20000 rows (S3) | 166 KB |
| 57 columns, 2000 rows (S6) | 162 KB |
| 207 columns, 500 rows (S5) | 360 KB |
| 207 columns, 2000 rows (S4) | 569 KB |

Scaling:
- Linear in the number of parts: the A-B difference at creation is 88.5 KB/part at N=500 (S2) and 87.2 KB/part at N=2000 (T2).
- Linear in inline bytes. Heap profile of 200 parts with 207 columns: 28% of live sampled bytes sit under `ContentAddressedTransaction::convertBlobEntryToInline` (the `inline_bytes` string assign inside `applyManifestInlineBudget`, called from `commit`), the only CAS allocation site in the profile. A part of that table has `statistics.packed` 525 KB + `serialization.json` 19 KB + `columns_substreams.txt` 9.8 KB, about 555 KB inline, against 569 KB measured retained.
- About 2.7 KB per column at 2000 rows (`statistics.packed` grows with columns and rows: 1.7 KB per column at 500 rows).
- `.bin`, `.mrk*` and `primary.idx` are never inline (`partFileMustStayBlob`), so data size itself does not matter.

Whether this is negligible depends on width and part count. Assumptions: the memory lives as long as the part object (not measured: release after a merge removes the part), so the figure is per ACTIVE part, not per part ever created.
- 20 columns, 1000 active parts with projection: about 15 to 30 MB. Negligible.
- 100 columns, 10000 active parts with projection: about 100 columns x 2.7 KB x 10000 = 2.7 GB. Not negligible. Extrapolation from S4/S6, not measured.
- Tables without projections: no retained amount (B shows no growth; A-B isolates the projection).

## Runs

Binary `clickhouse-38bfabf59d6a`. A = CAS + projection `(SELECT a, b, c ORDER BY b)`, B = CAS without. Compact parts (`min_*_for_wide_part` huge), merges stopped. 7 base columns, +NCOL `String` columns, +NIDX `bloom_filter(0.0001)` indexes on `e`. `allocated` = `jemalloc.allocated` after `SYSTEM JEMALLOC PURGE`. "Retained" = (A-B at created) - (A-B at reattached). Raw data: `runs/<tag>.out`, summary script `summ.py`.

| Pair | N | rows | NIDX | NCOL | A-B created, B/part | A-B reattached, B/part | A-B restarted, B/part | Retained, B/part | manifest on disk (cas dir) per part A |
|---|---|---|---|---|---|---|---|---|---|
| S7 | 500 | 2000 | 0 | 0 | 36772 | 21870 | 17252 | 14902 | 14853 |
| S1 | 500 | 2000 | 1 | 0 | 40799 | 13197 | 10695 | 27602 | 20480 |
| S2 | 500 | 20000 | 1 | 0 | 88482 | 21838 | 18259 | 66645 | 70561 |
| T2 | 2000 | 20000 | 1 | 0 | 87185 | 9031 | 8722 | 78154 | 70655 |
| S3 | 500 | 20000 | 3 | 0 | 186065 | 19823 | 19357 | 166241 | 66119 |
| S6 | 500 | 2000 | 0 | 50 | 170163 | 8027 | 11597 | 162137 | 16524 |
| S5 | 500 | 500 | 0 | 200 | 365805 | 5834 | 5082 | 359971 | 14028 |
| S4 | 500 | 2000 | 0 | 200 | 577931 | 8858 | 6661 | 569072 | 19330 |

Notes:
- After DETACH/ATTACH and after restart, A-B is 5 to 22 KB/part: the projection part's own loaded metadata. It does not grow with inline bytes.
- The manifest on disk understates the heap: S3 has 3 identical bloom files (about 55 KB each, 166 KB in memory) and a 66 KB manifest; S4 holds about 555 KB inline against a 19 KB manifest. Disk manifests are compressed, the heap copy is not.
- Earlier runs (previous agent) A_500/B_500 (no cache drops, different stage order) give A-B at created of 35 KB/part, in the range of S7 (37 KB).

## C_500 watch (suspect for the host out-of-memory)

Repeated alone as `systemd-run --user --scope -p MemoryMax=12G -p MemorySwapMax=0` with a 1 s sampler of every process in the scope cgroup (`runs/C_500.samples`).
- Completed (`DONE`), all steps, no kill. Cgroup peak 391 MB.
- Peak per-process RSS: server 304 MB; other processes (`clickhouse client` invocations, `ClickHouseWatch` watchdog) at most 271 MB. Client and server share the process name `clickhouse-38bf` and I did not separate them by PID.
- Server `jemalloc.allocated` went 127 MB (before) to 137 MB (created) to 162 MB (loaded) and 160 MB (reattached). Nothing grew during `measure`.
- D_500 also completed. All 10+ later runs peaked at 4.2 GB cgroup at most (T2A 4153 MB, S4A/S4B about 4 GB, from the data volume of 200-column inserts). Host `available` stayed 83 to 84 GiB throughout.
- Conclusion: C_500 did NOT reproduce the host memory exhaustion. The cause of the earlier incident is not identified by this work.
- `SYSTEM JEMALLOC PURGE` calls `je_mallctl("arena.<all>.purge")`: it releases memory and does not allocate proportionally to host memory. `SYSTEM RELOAD ASYNCHRONOUS METRICS` calls `AsynchronousMetrics::update` with `force_update`, a read of `/proc` and jemalloc statistics. Neither allocates in proportion to host memory, arenas or threads by code reading (not measured). Neither explains an event of 35 GB.
- Note: variant C in `mkcfg.sh` still defines the CAS disk (unused by the table); it ran its GC thread.

## Method and limits

- Cache effects: before every measurement `SYSTEM DROP` of mark, uncompressed, primary index, index mark, index uncompressed, query condition and page caches (errors in `runs/*/drop.err`). The caches are not what the A-B difference measures; A and B were measured identically, and the difference at reattached/restarted is small.
- Order of stages in the new runs: created, DETACH+ATTACH, restart. Because `reattached` loads primary index and marks, `created - reattached` within one variant is negative; only the A-B difference is used.
- Single run per cell, no repeats. The A-B noise floor is about +-10 KB/part (compare S7 15 KB and the 7 to 22 KB residual).
- One heap profile (200 parts, 207 columns, variant A). No profile for B, no differential.
- Every command ran in a `MemoryMax=12G` scope; one run at a time; ports 38101 only; servers stopped by their own PID; `ss -ltn | grep 3810` empty at the end.

## Not measured

- Merges and mutations (merges were stopped in every run): whether the merged part's projection also retains a transaction, and whether a removed part frees it.
- Release of the memory when parts leave the active set.
- Wide parts, parts over 1 MiB per file, parts hitting the 16 MiB manifest inline budget.
- Replicated tables, S3 object storage instead of the local object storage backend.
- Whether production defaults produce `statistics.packed` the same way (it did on this binary with default settings).
- Cause of the earlier host out-of-memory event.
