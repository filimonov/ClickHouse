# CAS-321.3: GC under CREATE/DROP churn, build 87a4515908ab

## Verdict

**High, not critical.** No round failed in either run. Under heavy churn (16 loops) GC stops cycling for the whole load:
one round lasted 1013 s. The catalog grows during the load (about 22.8k `Removing` rows) and drains to 0 within
about 6 minutes of rounds after the load stops. Under the 2026-11-11 shape (2 loops) GC keeps up.

## Setup

- Binary `/home/mfilimonov/workspace/ClickHouse/cas-pr1/build/programs/clickhouse`, worktree HEAD `87a4515908ab2c728a7a07bbce0f8fdfff98ef02`,
  built 2026-12-21 17:50:59 +0100 (after the HEAD commit of 17:48:40). Version 26.8.65.20001.altinityantalya. Not rebuilt.
- Own scripts, not the old ones: the old `run.sh` has the 2 loops fixed and no catalog sampling. Config copied from the old `start.sh`
  (`start.sh` here): local object storage, `metadata_type=cas`, `cas_gc_interval_sec` 20, plain `MergeTree` (not Replicated), ports 39710-39713.
- Load (`run.sh`): 4 steady tables, `INSERT ... numbers(1000)` every 0.5 s each; N churn loops, each
  `CREATE TABLE m.churn_w_i (k UInt64) MergeTree; INSERT ... numbers(100); DROP TABLE ... SYNC`. 900 s load, 180 s idle. Servers ran in
  `systemd-run --user --scope -p MemoryMax=16G -p MemorySwapMax=0`; 78 G available at start; one server at a time.
- Run A: 2 loops (2026-11-11 shape). Run B: 16 loops (the per-server shape of `ddl16`; `ddl16` itself used 2 servers on one pool,
  RustFS and 50 steady tables, so B is not identical: one server, local storage, 4 steady tables).
- Catalog size = `namespaces_removing` of `system.cas_gc`, sampled every 60 s (30 s while idle). Caution: it is a statistic written at the
  end of a round, so it is frozen while one round runs.
- Round counts are from `system.cas_gc_log`, `event_type = 'RoundFinish'` (one per round). The first collection used a non-existent column
  `round_id` (see `gc_rounds.err`); re-collected from the kept state dirs: `gc_rounds_v2.tsv`, `gc_slow_phases.tsv`.

## Results

| | Run A (2 loops) | Run B (16 loops) |
|---|---|---|
| CREATE+DROP cycles in 900 s | 26821 (29.8/s, 1788/min) | 25679 (28.5/s, 1712/min) |
| Client errors | 0 | 0 |
| CREATE p50/p90/p99/max ms | 13/17/41/728 | 281/583/884/5810 |
| DROP p50/p90/p99/max ms | 4/5/10/741 | 180/374/553/4439 |
| Rounds total (load + idle, 18 min) | 49 | 2 completed during the run; round 3 was cut by the server stop |
| Rounds ok / failed | 49 / 0 | 2 / 0 (post-restart rounds 3-15: 13 ok, 0 failed) |
| Round duration, successful | median 2.3 s, max 3.3 s (load); 0.1-0.6 s (idle) | round 1: 8.3 s; round 2: 1012.7 s (whole load) |
| Catalog `Removing` during load | 637-664, flat | 2900 (frozen statistic), then 22769 at the end of round 2 |
| Catalog 3 min after load stop | 0 (reached 0 after 60 s) | 22769 (round 3 still running at the stop) |
| `ref_log_objects` end of load | 9967 | 14788 frozen, then 158668 |

Failed rounds: none, so no exception text. `system.errors` top: only the 2 `UNKNOWN_IDENTIFIER` from my bad query.
Events (`events.tsv`): `CASRefCatalogConflictPause` 339 (A) / 429 (B); `CASHotKeyQueueWaitMicroseconds` 14.8 s (A) / 7056 s (B, summed over waiters);
`CASHotKeyReadStarts` 489 / 2616. No `gave up` line in either server log.

### Run B: why `ns_removing` jumped 2900 -> 22769

Not a sampling bug and not growth after the load. Round 2 started at 19:00:56 UTC and finished at 19:17:49 UTC, about 2.5 minutes after the load
stopped. `system.cas_gc` statistics are refreshed only at a round end, so the 2900 stayed frozen for the whole load and the jump at 19:17:41 is the first
refresh. The real count grew throughout the load. Phase times of round 2 (`gc_slow_phases.tsv`): `ReconcileNamespaceCatalog` 872 s (the catalog
erase), `PlanFold` 98 s, `ReadRefChanges` 15 s, `DeleteRemovedNamespaceObjects` 20 s.

### Run B: drain after the load (idle2)

The first idle window was cut by the server stop at 19:18, so I restarted on the kept state and sampled once a minute (`idle2_samples.tsv`).
Round 3 ran 267 s (`ReconcileNamespaceCatalog` 176 s), after a `NotLeader` first attempt that waited for the old lease. The statistic read 0 after
that round, at about 17 minutes after the load stop, of which about 10 minutes were the restart pause. Rounds 3-6 took 267/62/38/8 s
(`ReconcileNamespaceCatalog`, `PlanFold` and `DeleteRemovedNamespaceObjects` shrinking), then rounds 7-15 took 0 s. `blobs_condemned` peaked at 9740 and returned to 0-2520.
So the catalog drains once the load stops; it was not seen draining during the load.

## Reading

- A: rounds do not fail; the catalog stays at about 650 and drains to 0 within 60 s of the load stop.
- B: rounds do not fail, but at 28.5 cycles/s over 16 loops one round absorbed the whole 15-minute load, so cleanup lags and the catalog
  reaches about 22.8k `Removing` rows; it drains in about 4 rounds (about 6 minutes) after the load stops.
- The 2026-11-11 "failed rounds over 80 s" (give-up at the policy deadline) did not reproduce on this build; its erase now binds a window per request
  (CAS-321.3 notes, PR 2970). The remaining problem is throughput: GC cannot keep up with sustained churn above about 10-30 cycles/s per pool.
  Critical needs GC stopped or an unbounded catalog; neither held after the load ended. A persistent churn above this rate was not tested beyond 15 minutes,
  so growth rate vs. drain rate under unbounded load is not known.

## Not measured

- Replicated tables, RustFS/S3 and two servers on one pool (`ddl16` shape); loads longer than 15 minutes.
- Catalog drain during the load (no round finished in B to refresh the statistic).
- The first 3 minutes of B idle: the server was stopped before round 3 ended, and my restart added a lease wait.

## Raw files

All under `/home/mfilimonov/workspace/ClickHouse/master/tmp/cas3213-churn/`: `run.sh`, `start.sh`, `both.sh`, `requery.sh`, `collect.sh`;
`runs/{A_2loops,B_16loops}/{samples.tsv,gc_rounds_v2.tsv,gc_slow_phases.tsv,idle2_samples.tsv,latency.tsv,events.tsv,errors_top.tsv,state/server.log}`.
Servers stopped by PID; ports 39710-39713 verified free (`ss -ltn`).
