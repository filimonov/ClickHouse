---
id: CAS-432
title: Make ASan CAS stateless shards finish within the CI timeout
status: To Do
assignee: []
created_date: '2026-11-04 23:11'
updated_date: '2026-12-23 00:24'
labels:
  - 'user-impact:none'
  - 'area:ci'
  - 'origin:ci'
  - 'theme:ci-stabilization'
  - 'area:testing'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:low'
  - 'estimate:2-3d'
dependencies: []
priority: high
type: bug
ordinal: 535000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Make the ASan CAS stateless shards finish within their CI time limit.

**Why.** Timeouts leave the test results incomplete. Worker shedding was one contributor, but later runs also timed out without it.

**Goal.** Measure memory and finish both shards within the limit on two consecutive PR runs.

**Details.**
- Current `ci/defs/altinity_jobs.py:88` uses `AMD_LARGE` for the ASan lanes. One green run is recorded in the notes; the second remains unverified.
- `Stateless tests (amd_asan_ubsan, cas s3 storage, parallel, 2/2)` hit the 12600 s job timeout on https://github.com/Altinity/ClickHouse/pull/2704 (head feefeca33d8, run 41807147619) with 2860 of 6929 tests done. The lane ran for the first time on a pull request there (before feefeca33d8 the CAS stateless lanes were deferred behind the core blocking jobs and skipped). Evidence in the job log (master/tmp/pr2704/asan22/job.clean.log): between 10:00:37 and 10:10:00 UTC `clickhouse-test` printed `Server memory at 80% of limit — signalling one worker to stop after its current test` seven times, tracked workers went 8 → 1, and nothing restores them; the per-test median stayed 3 s, so the pace fell eightfold (62-97 tests per 10 min against 500-640 in shard 1/2, which never shed a worker and finished 6889 tests in 117 min). `--memory-limit 10737418240` (10 GiB).

- At the time, it was unknown whether the server really held 8 GiB (CAS ledger state, caches, ASan quarantine) or a few tests in shard 2 (for example `03748_join_on_complex_condition_result_memory`, 143 s there) pushed it over the threshold once. No server log survives a timeout.

- Original options, cheapest first: (a) three or four batches for the ASan CAS S3 lane, as the MSan lane already has three (ci/defs/altinity_jobs.py); (b) a higher memory limit for the ASan CAS lanes; (c) a server-log capture on timeout so the next occurrence shows what held the memory. Pick after one measured rerun with memory metrics.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The ASan `cas s3 storage` shards finish inside the job timeout on two consecutive pull-request runs
- [x] #2 The peak server memory of the lane is measured (system.asynchronous_metric_log or the runner's memory line) and recorded in the task
- [ ] #3 If a batch or limit change is made, the job config change is in the same pull request as the measurement
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-11-05: third and fourth consecutive timeouts of the ASan cas-s3 lane. PR 2730 shard 2/2 (job 126955421110): no memory shedding at all, `--jobs 6`, 6175 of 6930 tests at the 12600 s cut, plus two 600 s `BROKEN` client timeouts (03800_autopr_reuse_index_analysis, 03634_autopr_input_bytes_estimation). PR 2773 shard 1/2 (job 126956051287): `--jobs 8`, shed to 1 worker between 07:53 and 08:03, timed out; shard 2/2 (job 126956051156): no shedding, `--jobs 6`, 4851 of 6930 at the cut. The lane does not fit the budget even without shedding; the batch count or the budget has to change, not only the memory limit.

2026-11-08: reproduced on PR 2805 head ad04f95e441: job 'Stateless tests (amd_asan_ubsan, cas s3 storage, parallel, 2/2)' timed out after 12600 s at test 2412/6933 (job 128213141054, run 42305105469).

2026-11-08, 26.6 vs 26.8 comparison of the ASan cas-s3 lane (result_pr.json + GH job logs, tmp/lanes/ci/cas_s3_lane.py): antalya-26.6 PRs 2806, 2812, 2577, 2802 finish both shards in 93-109 min with 5755 tests per shard, --jobs 8, no memory shedding. antalya-26.8 has 6931-6933 tests per shard (+20%) and ~10 s per test against ~8 s on 26.6; green runs (PR 2799) take 143-148 min per shard, i.e. ~70% of the 12600 s budget already. On 2805 @ad04f95e441 shard 2/2 shed 8 -> 1 workers between 23:58 and 00:02 UTC (24 min into the run, tests ~1030-1216 of 6933) while 03748_join_on_complex_condition_result_memory (133 s), 02475_bson_each_row_format (232 s), 03326_protobuf_schemas_race (189 s), 02448_clone_replica_lost_part (205 s), 02760_dictionaries_memory, 00084_external_aggregation and 00133_long_shard_memory_tracker_and_exception_safety ran concurrently; after that the shard crawled to 2412/6933 at the cut. The shedding code is present in clickhouse-test on both branches and never fires on 26.6, so the 26.8 server under ASan sits closer to the 8 GiB (80% of 10 GiB) threshold. The budget problem is 26.8-only.

2026-11-09 LOCAL REPRODUCTION (antalya-26.8-pr-2159, ASan+UBSan build of 2805 @ad04f95e441, praktika job 'Stateless tests (amd_asan_ubsan, cas s3 storage, parallel, 2/2)', --workers 8 as in CI, max_server_memory_usage pinned to the CI value 27.54 GiB by a local uncommitted patch; stateful preload skipped because the web-disk copy of test.hits stalls on this host's link - the 20 FAILs are tpc_ds/tpc_h return code 81, missing tpcds/tpch databases, an artefact of that skip). Server RSS (host /proc statm, 5 s sampler): 1.6 GiB at test start, 11.5 GiB after 3 min, 16.9 after 12, 21.7 after 21; clickhouse-test shed workers 8->7->6->5->4->3 at 81-83 percent every 30 s from minute 22 (CI 2805 2/2: minute 24, same 80-83 percent, 8->1 in 3.5 min) while RSS kept rising 21.6->22.8 GiB with clients down from 9 to 3. Shedding cannot lower this RSS: at the threshold MemoryTracking was 0.4-1.5 GiB and the rest is ASan runtime - /proc/pid/smaps: ~6 GiB fake stacks (detect_stack_use_after_return, one 11.1 MiB mapping per thread, ~7 MiB touched), ~2.6 GiB 8 MiB thread stacks, ~6 GiB ASan allocator regions, ~4 GiB other anonymous, 2 GiB shadow, 1.5 GiB binary; corr(threads, RSS)=0.87 at ~15 MiB per thread, 1237 threads (max_thread_pool_free_size default 1000 keeps idle threads and their fake stacks). 26.6 vs 26.8: same compiler-rt flag defaults and same ASan default options apart from allocator_may_return_null; the 26.8 lane runs 21 percent more tests (14485 vs 11996 files in 0_stateless) and 25 percent slower per test; 26.6 shard 2/2 peaked at 20.8 GiB (MemoryWorker resident), 26.8 shard 1/2 at 17.9, shard 2/2 crosses 22. Both branches sit within 10 percent of the bar on a 30.59 GiB runner. Root cause: clickhouse-test judges memory pressure by server RSS (comment in get_server_memory_fraction says MemoryTracking under-reports under sanitizers), but under ASan RSS is dominated by per-thread runtime state that shedding clients does not release, and the shed is irreversible, so the shard drains to one worker and hits the 12600 s limit. Fix options, in order of cost: (1) run the ASan cas-s3 lane with ASAN_OPTIONS detect_stack_use_after_return=0 or max_uar_stack_size_log=16 (cuts the ~6 GiB fake stacks; upstream CI does not set it either); (2) make the shedding reversible or base it on MemoryTracking plus a hard RSS guard near the OOM line; (3) lower max_thread_pool_free_size for sanitizer runs; (4) larger runner. Data: antalya-26.8-pr-2159/tmp/cas432/{rss_lane_2_2.tsv,mem_probe_*.txt,analyze_lane.py}, build_asan/test_cas_s3_2_2.log.

2026-11-10: fix attempt on PR 2805 @41d4a78eeb9: 2a4b5e72aa2 moves the two 'amd_asan_ubsan, cas s3 storage' shards from AMD_MEDIUM_CPU (16c/32 GiB, cap 27.5 GiB) to AMD_LARGE (16c/64 GiB, cap ~56 GiB), same remedy job_configs.py already applies to the plain ASan parallel lane; yamls regenerated in 41d4a78eeb9. PR excludes for arm/tsan/msan/coverage removed so the tsan/msan cas-s3 shards (still on 32 GiB) run too. Run: https://github.com/Altinity/ClickHouse/actions/runs/42864462634. Expected: no worker shedding, shards 130-170 min; peak RSS ~23 GiB = 40% of cap.

2026-11-10 result of the AMD_LARGE attempt (PR 2805 @41d4a78eeb9, run 42864462634, job logs tmp/lanes/ci/pr2805_logs/joblog_41d4a78_asan_cas_s3_{1,2}_2.log): both shards still hit the 12600 s cut. The runner was 64 GiB (TSAN_OPTIONS memory_limit_mb=41790 vs 20363 on the 32 GiB runner), --jobs 8 as before, and clickhouse-test never shed a worker. Shard 1/2 reached 6889 of 6890 tests at 12272 s of test time (one test short), shard 2/2 reached 6069 of 6933. Throughput per 30 min, shard 1/2: 1325, 1105, 1136, 963, 950, 841, 520; shard 2/2: 1222, 1092, 882, 767, 747, 718, 472. The green run on PR 2799 (32 GiB runner, 138 min) did 1763, 1394, 1281, 1332 with the same 8 workers, i.e. this run is 25% slower from the first full bucket and decays to 40% of that rate by the end without any shedding, so memory shedding was not the only cause: the lane is slower per test over time (ASan runtime growth, see the 2026-11-09 RSS note) and the 2-shard budget has no margin on 26.8. Server log is not captured on timeout. Next cheapest step: 3 shards on AMD_LARGE (as the MSan cas-s3 lane already has 3): 4600 tests per shard at this run's 30-34 tests/min is 135-155 min.

2026-11-10, same run 42864462634, the tsan/msan cas-s3 lanes enabled as a probe (32 GiB runners, no shedding anywhere): tsan 1/2 reached 3127 of 6890 tests and 2/2 5318 of 6933 at the 12600 s cut (--jobs 8, 450-950 tests per 30 min); msan 1/3 reached 1328 of 4660 (--jobs 4, 110-360 tests per 30 min), 2/3 and 3/3 still running at the cut. On antalya-26.6 the same tsan lane finishes in 155-178 min (PR 2801). On 26.8 the tsan lane needs 2-3x the budget and the msan lane about 6x: they cannot be run as full lanes on pull requests; either exclude them again (the PR template flags) or cut them to the upstream-style selected-tests set, as ci/workflows/pull_request.py already does for the plain sanitizer lanes.

2026-11-11 RCA of the in-run slowdown (why 41d4a78eeb9 went 1325 -> 520 tests per 30 min without shedding). Data: PR 2794 shard 2/2 metric_log, the only timed-out cas-s3 run that uploaded one (tmp/lanes/ci/pr2794_2_2_artifacts, q2-q7.sql), job logs of 2792/2794/2799/2805/2808/2810 and the 26.6 lanes (tmp/lanes/ci/lane_rca2.py), plain-ASan master run ab9c400, and a synthetic RustFS benchmark (antalya-26.8-pr-2159/tmp/cas432/rustfs_bench/{bench.py,bench2.py,result.tsv,result2.tsv}). Two effects stack. (E1) Runner variance: the same commit on the same day ran 1.6x slower on one AMD_LARGE runner than on another (PR 2808 shard 1/2 vs 2/2). (E2) A progressive slowdown inside every cas-s3 run on both branches: test wall time relative to the binary cas-s3 lane grows from 3.8x at the start to 6.6-7x after 2.5 h on 26.8 (2799: 3.8->6.7, 2810: 3.9->6.6, 2808 2/2: 4.4->7.0) and to 6.0-6.7x on 26.6; the plain ASan lane without CAS on the same runner type grows only 4.1->5.0. Short tests (2-5 s) slow the most (x1.36 -> x1.95); workers stay fully busy (~14400 worker-seconds per 30 min bucket), no shedding, identical clickhouse-test command line, same 4.5 min startup. Where the time goes (2794 2/2, 10-min buckets, 13:10 -> 15:30 UTC): server CPU flat at 3-4 of 16 cores, OSCPUWait ~1 core, IOWait 0, MemoryTracking <= 1.3 GiB, ContextLock/RWLock waits negligible, no S3 throttler sleeps, ~30 new HTTP connections per 20 min. The S3 request rate stays ~450-480 req/s while the query rate halves, and the server-measured per-request latency grows: HEAD 2.5 -> 14.5 ms, LIST 14 -> 58 ms, GET 1.5 -> 5 ms, PUT 4.9 -> 8.8 ms; summed S3 wait per query 0.11 -> 0.32 s, query time per query 0.21 -> 0.61 s; GlobalThreadActive 636 -> 1084 with fewer queries (threads blocked in S3 calls). The bucket receives 1.3M PutObject and ~0.37M deletes over the run, ~1M objects at the end. RustFS 1.0.0-rc.3 benchmark (same env vars as ci/jobs/scripts/clickhouse_proc.py, 1 KiB objects in the CAS key layout, 16 client threads): HEAD/GET/PUT/DELETE latency does NOT depend on the object count (HEAD p50 9.9-11.9 ms from 100k to 1M objects, PUT 17.5-20.4 ms), so the bucket size alone is not the cause; LIST costs ~0.15 ms per RETURNED key (3 ms empty, 56 ms for ~390 keys, 148 ms for 1000 keys, 200+ ms at 800k+ objects). bench2 on the filled bucket: 8 threads of HEAD+GET alone: p50 5.6 ms, p95 18 ms, 562 ops/s; with 4 background LIST threads (14.5 LIST/s of 1000 keys, i.e. the CI rate): p50 13.3 ms, p95 50 ms, 221 ops/s (2.4x slower, 2.5x less throughput); back to 5.6 ms / 563 ops/s when the LISTs stop. ROOT CAUSE: RustFS serves LIST by reading per-key metadata, and the server issues 10-15 LIST/s whose result sets grow over the run (every table open/recovery lists its ledger _log prefix, GC enumerates cas/ns/stream/ every 20 s, part-folder listings go to cas/roots/); the growing LIST work starves the HEAD/GET/PUT data path for all 8 workers, so every test waits longer on S3 the longer the run is. Why the ASan lane suffers most: it runs 3-3.5 h per shard (the binary lane 57 min), so the LIST result sets have more time to grow, and its per-test S3 wait is a bigger share because the CPU part is slow too. Why the ledger listings grow: CASRefCleanupObjectsDeleted stayed 0 for the whole 3 h while ~180k _log objects were published (one per CASRefBatchFlushes); see CAS-447. Fix directions: (1) make ref-log cleanup actually run (CAS-447), which bounds the _log listings; (2) 3 shards for the ASan cas-s3 lane as a budget measure independent of (1); (3) optional: cap GC enumeration rate for test configs (cas_gc_interval_sec 20 is 90 enumerations of cas/ns/stream/ per 20 min).

2026-11-11 CORRECTION to the RCA above: the LIST-starvation mechanism is proven in isolation but its magnitude in CI does not carry the whole slowdown. query_log attribution (q9.sql): queries issue 17-26k LISTs per hour, 98% of them CREATE ... MergeTree (exactly 10 LISTs per table, empty roots, 5.9 -> 12.3 ms per LIST over the run); the rest of the 36-54k LISTs per hour are background (async DROP of table roots, GC ref/blob enumeration and the janitor at ~1-2 pages of 1000 keys per second). That is ~10% of the LIST work that produced the 2.4x in bench2 (14.5 LISTs of 1000 keys per second), so LIST load explains a small part. Also excluded by the local data: RustFS xl.meta does not grow with overwrites (the _ckpt of a life overwritten 1656 times is 710 bytes, the catalog 10.5 KiB), and dead lives are removed (see CAS-447 correction), so cas/ns/stream/ is only 2-7k keys. What the data still says: per-request RustFS latency grows for every verb, most for pure metadata lookups (HEAD +12 ms, LIST +44 ms, PUT +4 ms, GET +3.5 ms), the server itself is not CPU/IO bound, and the slowdown is NOT a function of work done against the bucket: the binary cas-s3 lane does twice the work of an ASan shard in 57 min and slows only 0.9 -> 1.1, while both 26.6 and 26.8 ASan lanes slow 1.6-1.8x. Leading remaining hypothesis (unproven): page/dentry cache pressure on the runner. The ASan server holds 20-23 GiB RSS, writes multi-GiB trace-level logs, and RustFS keeps ~1M objects as one directory plus xl.meta each (7.7 GiB for 1M synthetic objects); when the cache no longer holds the RustFS tree, a HEAD/LIST becomes several dependent cold reads on the runner disk, which matches HEAD growing most and the ASan-only effect. The local benchmark ran with everything cached (32 cores, free RAM) and cannot reproduce it. Cheapest discriminator, to add to the cas-s3 lanes (ci/jobs/scripts/clickhouse_proc.py): a sidecar that every 10 s HEADs one fixed key and LISTs one fixed prefix against RustFS and logs the latency together with free/cached memory of the host (or system.asynchronous_metric_log OSMemoryCached, uploaded with metric_log); if the sidecar latency tracks the slowdown while cached memory falls, the fix is RAM/runner-side (smaller ASan logs, drop detect_stack_use_after_return fake stacks, bigger runner, or RustFS on a tmpfs-free budget); if the sidecar stays flat, the growth is inside the server's S3 client path under ASan.

2026-11-11 PR https://github.com/Altinity/ClickHouse/pull/2805 @3fa3a01203b (run 42921139681), `cas s3 storage` stateless lanes, job timeout 12600 s. asan 1/2 passed in 2:27 (6890/6890). asan 2/2 timed out at 5921/6933 with no clickhouse-test shedding lines; tests per 30 min 998/1035/1016/836/734/712/582. tsan 1/2 and 2/2 timed out at 6847/6890 and 6932/6933, no shedding. msan 1/3, 2/3, 3/3 timed out at 2026/4660, 1835/4640, 1706/4575 after clickhouse-test shed from 6 workers to 1 (CAS-223). arm_binary finished 13770/13770 in 2:17, but tests per 30 min fell 5254/5160/2963, then 393 in the last 17 min, and `00037_uniq_state_merge1` (303 s) and `00162_mmap_compression_none` (449.7 s) failed with `TOO_SLOW` on `test.hits`. So the in-run slowdown also shows on a lane without a sanitizer and without shedding. No sanitizer report, `Logical error` or `Server died` in any of the eight jobs. Runner type is not in the job logs.

2026-11-11: the LARGE-runner change for the ASan cas-s3 shards (`2a4b5e72aa2`, yaml regeneration `41d4a78eeb9`) is no longer in https://github.com/Altinity/ClickHouse/pull/2805: the branch history was rewritten without it, new head `2f89c5db182`. The PR is limited to the antalya-26.6 forward-port. The two commits are kept on the local branch `backup/pr2805-before-history-rewrite-20261111`; they need their own pull request against antalya-26.8. Expect ASan cas-s3 1/2 to time out again on the 2805 head until then (it passed in 2 h 27 min on the LARGE runner in run 42921139681).

2026-11-12: PR https://github.com/Altinity/ClickHouse/pull/2805 merged into antalya-26.8 as db0431e95cd (head 2f89c5db182, approved by mkmkme). The runner change (2a4b5e72aa2, regenerated workflows 41d4a78eeb9) was dropped from the PR and is not on antalya-26.8; it needs its own PR. The commits are on the local branch backup/pr2805-before-history-rewrite-20261111.

2026-11-12: PR https://github.com/Altinity/ClickHouse/pull/2831 @d8cbdfae3ec, run 43248330323 (triage: tmp/prbundle/wave1/ci/triage.md). job 131348217530 (ASan 2/2) timed out at 12600 s at 3413/6933 and job 131348217825 (ASan 1/2) at 4155/6890; both shed workers from 8 to 2 (7 shed lines each, from [1718/6933] and [2777/6890]), so the 2805-run note "no shedding" does not hold here. Base 43246617309 reached 2873 and 3397 with the same shedding. TSan 1/2 (job 131350839384) and 2/2 (job 131350839414) timed out at 5738/6890 and 5568/6933 with no shedding; tests that hit their own timeout as BROKEN: 03633_join_many_matches_limit 1200 s, 00169_contingency 1200 s, 04100_autopr_input_bytes_estimation_aggregation_in_order 678 s, 00084_external_aggregation 545 s, 00162_mmap_compression_none 485 s.

2026-11-13: PR https://github.com/Altinity/ClickHouse/pull/2831 @a3967637843, run 43379266824, job 131775013788 (ASan cas s3 storage 2/2), first run on the larger runner (runner 'github-runner-static-builder-x86-...'): no worker shedding (0 shed lines), reached 6342 of 6933 at the 12600 s job timeout (the same shard reached 3413 of 6933 with shedding 8 to 2 on the previous run 43248330323). The runner change removes the shedding and nearly doubles progress, but the shard still does not fit the timeout. One FAIL before the timeout, 03279_pr_3_way_joins_full_first, is the CAS-127 session warning.

2026-11-13: PR https://github.com/Altinity/ClickHouse/pull/2831 @a3967637843, run 43379266824 (triage tmp/prbundle/wave1/ci2/triage.md): asan 1/2 job 131775013692 PASSED 6891/6891 in 2 h 29 m on the larger runner; tsan 1/2 131780028303 5946/6891 no shedding; tsan 2/2 131780028435 6017/6933 with 7 shed lines (8 to 2). New BROKEN names on tsan 1/2: 04821_partial_merge_join_build_finalization, 03279_join_choose_build_table_statistics; tsan 2/2: 01037_polygon_dicts_correctness_fast.

2026-11-13: PR https://github.com/Altinity/ClickHouse/pull/2831 (branch head a3967637843, draft, not merged). Commit 3478d29a671 "Run the ASan cas-s3 stateless shards on the LARGE runner" covers: the runner change (`altinity-builder, 64g`, six `runs-on` lines in three regenerated workflows). Still open: #1 two consecutive green pull-request runs (shard 2/2 does not fit the job timeout yet); #2 peak server memory recorded (not in this change); #3 not triggered, the commit changes the runner only. Evidence on the head tree: `CAS*` gtests 3052 passed (release) and 3056 (ASan), 59 of 59 `*_cas_*` stateless tests.

2026-11-13: RCA on PR https://github.com/Altinity/ClickHouse/pull/2831 @a3967637843, run 43379266824 (report tmp/prbundle/wave1/ci2/sanitizer-rca.md): ASan ranked causes. (1) Shard 2/2 ran on a slow machine: median 6.69 s per test against 3.94 s on shard 1/2 (a WasmEdge MSan shard on the same machine type shows the same gap); at shard 1/2 speed it would finish in about 137 min; this explains about all of the 24 min it was short. (2) CAS costs 1.28x against the non-CAS twin on the fast runner, concentrated in MergeTree tests; three shards would remove the dependence on the runner. (3) Server resident memory climbs 14 to 31 GiB over the passed shard. Corrections: the 127-130 GB and 63 GB figures are docker --memory values (2x host RAM); hosts have 61-63 GiB (ASan runners) and 30.6-31.3 GiB (TSan, MSan); every job sets up zram swap at 200 percent of RAM; the last shed line leaves one worker, not two.

2026-11-17: Merged 2026-11-17 as 0aa837e942e into antalya-26.8 (https://github.com/Altinity/ClickHouse/pull/2831). Partly delivered; the task stays open. `3478d29a671` moves the ASan `cas s3 storage` shards to the larger runner. Run 44084349150 on `44fc40023c1`: both shards green (135 and 163 min). One run only; AC1 needs a second consecutive green run.

2026-12-23, checked at 65159a3eefb0. Still open. Since 2026-12-15, 12 of 211 finished ASan shard jobs hit the 210 min limit; the last is run 50959944261, shard 2/2, 2026-12-22, at test 7017 of 7101. Runners: 7 `static-builder`, 3 `dedicated.64g`, 2 `hetzner`. Memory is not the cause: host peak 40 to 51 GB of about 61 GB. It needs a fix or a decision for slow runners, see CAS-587.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: ci/defs/altinity_jobs.py:89-101 now runs the ASan cas-s3 lane on AMD_LARGE with 2 batches, but the last recorded run (2026-11-11, run 42921139681) still timed out for shard 2/2 (5921/6933), and AC #1 (two consecutive passing PR runs) has no record. Changes: label area:tests -> area:testing. Links: the AMD_LARGE runner change (2a4b5e72aa2 per task note) is now present in ci/defs/altinity_jobs.py on cas-blob-intents; the task note saying it needs its own PR is stale. Would settle it: results of two consecutive PR runs of the ASan cas-s3 shards on this branch since the AMD_LARGE change landed.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: unset -> M (label updated). Estimate: 1.5–3 d + CI.
Assessment: size M, estimate 1.5–3 d (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Qualify three ASan CAS S3 shards on the landed larger runner with peak-memory telemetry and a failing timeout that preserves diagnostics.
Finding: Large runners shipped and both shards passed once. Full-worker timeouts persist, and a graceful deadline can report green.
Remaining work: Keep ASan instrumentation and the large runner. Change only the ASan CAS S3 batch count to three in `altinity_jobs.py` and regenerate the workflows. Check hash partition coverage with the existing `--run-by-hash-*` path in `functional_tests.py:111–114`. Record process RSS peak, configured server limit, worker count, completed tests, host memory/swap and runner class per shard.
Links: Child of CAS-450. Share general timeout diagnostics with CAS-223 and CAS-321.2. CAS-127 explains some red completed runs. CAS-447 is separate cleanup work with no dependency on restoring shard budget.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-432
---
<!-- COMMENTS:END -->
