# Retained CAS transaction memory after merges, mutations and in steady state

## Answer

In steady state with background merges the retained memory follows neither the number of parts ever created nor a measurable function of the active parts: after 5000 inserted parts (10M rows, 57 columns) the A-B difference (projection minus no projection) is 12.5 MB, against 11.1 MB after DETACH/ATTACH, so about 1.4 MB (0.3 KB per created part) is retained, where merges-stopped inserts retain about 171 KB per part (855 MB for 5000). Source parts of a merge or mutation release their retained memory when they are removed; merged and mutated parts retain at most about 0.9 MB each and the measurement cannot tell that from zero.

Per-part figures (A-B, 57 columns, 2000 rows per insert, 500 inserts, 10 partitions):

| Origin of the part | Retained per part |
|---|---|
| INSERT (merges stopped) | 171 KB (M2), 172 KB (M1) |
| MERGE output (10 parts of ~100 sources) | 114 KB (M2), 870 KB (M1): noise-limited, <= ~0.9 MB |
| MUTATION `UPDATE x1` output | 210 KB (M2), -490 KB (M1): noise-limited |
| `MATERIALIZE PROJECTION` output | not separable (no B counterpart; see table) |

Source parts released: A-B falls from 85.7 MB (500 insert parts) to 7.0 MB (M2) or 12.9 MB (M1) after the merge, i.e. 85 to 92% released; the remainder is no more than the loaded metadata that DETACH/ATTACH leaves too (4.2 to 5.9 MB).

## Tables

Binary `clickhouse-38bfabf59d6a`, A = CAS + projection `(SELECT a, b, c ORDER BY b)`, B = CAS without. Compact parts, `old_parts_lifetime=1`, `cleanup_delay_period=1`. `allocated` = `jemalloc.allocated` in bytes after the cache drops of the earlier runs and `SYSTEM JEMALLOC PURGE`. Active/inactive part counts at the measurement were as listed; every row below had 0 inactive parts (waited for it).

### Merge, mutation, materialize (run3.sh; 500 inserts into 10 partitions; M1 and M2 are repeats)

| Stage | Active parts | A M2 | B M2 | A-B M2 (MB) | A M1 | B M1 | A-B M1 (MB) |
|---|---|---|---|---|---|---|---|
| created | 500 | 234607240 | 148924904 | 85.68 | 234650792 | 148779840 | 85.87 |
| merged (`OPTIMIZE FINAL`) | 10 | 271168096 | 264143232 | 7.02 | 271548136 | 258668376 | 12.88 |
| mutated | 10 | 269704216 | 261687472 | 8.02 | 265636608 | 266376560 | -0.74 |
| matproj (A only) | 10 | 273868464 | - | - | 275325032 | - | - |
| DETACH+ATTACH | 10 | 274489384 | 268593456 | 5.90 | 273599392 | 269385792 | 4.21 |
| restart | 10 | 137876392 | 137907512 | -0.03 | 138135280 | 138077400 | 0.06 |

Retained per merged part = (A-B merged - A-B reattached) / 10: M2 114 KB, M1 866 KB. Per mutated part: M2 212 KB, M1 -495 KB. Repeat spread of A-B (up to 13.6 MB between M1 and M2 at one stage) is larger than the effect.

### Steady state (run4.sh; 5000 inserts of 2000 rows, 250 per client call, merges enabled, sampler every 3 s)

| Point | A allocated | B allocated | A-B (MB) |
|---|---|---|---|
| end (merges settled, 0 inactive; A 9 active, B 11) | 359021152 | 346485016 | 12.54 |
| DETACH+ATTACH | 358879704 | 347762616 | 11.12 |
| restart | 138173712 | 139311424 | -1.14 |

Samples (53 A, 50 B, after the first 5 s), `allocated` MB: A mean 519, min 327, max 927; B mean 486, min 347, max 741. Active parts ranged 9-63 (A) and 11-73 (B); correlation of `allocated` with active parts 0.54 (A), 0.43 (B); with time -0.32 (A), -0.09 (B); first half of the run vs second half: A 543 vs 496 MB, B 489 vs 483 MB. No growth over 5000 created parts. Raw: `runs/SSA/steady.tsv`, `runs/SSB/steady.tsv` (columns: seconds, allocated, active, inactive, running merges).

## Method

- Scripts: `common.sh`, `run3.sh`, `run4.sh`, `runq3.sh` (scope + 1 s cgroup sampler). Outputs `runs/M1A.out`, `M1B`, `M2A`, `M2B`, `SSA`, `SSB`.
- Every server and client command ran inside `systemd-run --user --scope -p MemoryMax=12G -p MemorySwapMax=0`; one run at a time; available memory 83 to 84 GiB before each run; port 38101 only; no scope was killed.
- Merge = `SYSTEM START MERGES` + `OPTIMIZE TABLE t FINAL`; mutation = `ALTER TABLE t UPDATE x1 = 'm' WHERE 1 SETTINGS mutations_sync=2`; then `ALTER TABLE t MATERIALIZE PROJECTION p SETTINGS mutations_sync=2` (A only). Each stage waited for `system.parts` to show no inactive part.

## Limits

- Merged and mutated parts: the noise (a few MB between repeats) exceeds the retained amount per part, so only an upper bound of about 0.9 MB per part holds. Two repeats per cell.
- Large residual common to A and B, not explained here: after the merge stage `allocated` is about 115 MB above the 500-part state in BOTH variants (B: 149 to 264 MB), and after the steady run about 220 MB above the restarted server. DETACH/ATTACH does not release it, restart does. It is not projection-related and was not attributed (no heap profile taken).
- Steady state: with at most 63 to 73 active parts the expected retained amount (about 170 KB per active part, 11 to 12 MB) is below the sample noise (range 330 to 930 MB), so the verdict rests on the end-of-run comparison (A-B at end vs after reattach) and on the absence of growth, not on the time series.
- Parts removal after `old_parts_lifetime=1` took 1 to 283 s (cleanup thread timing, unexplained); stages were measured only after zero inactive parts.
- The projection variant matproj has no B twin; the run only shows A went from 269.7 to 273.9 MB (M2), 265.6 to 275.3 MB (M1), within the noise.
- Compact parts, local CAS pool, single partition-key layout; no wide parts, no replication, no real S3.
- `ss -ltn | grep 3810` was empty at the end.
