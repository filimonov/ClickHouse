# S11 `w2s11-T-r2`: one unreachable `_manifests` object — root cause

Run `w2s11-T-r2` (harness dir `20261209T005813_S11_seed20260930`), binary T = `ec9cbe86c4f0`, control A = `20c90ab6db33`.
Code citations are at T in `/home/mfilimonov/workspace/ClickHouse/cas-pr1`, paths under
`src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. The ch1 server log was read from
`harness/utils/ca-soak/logs/_archive_S11_end_of_batch_ch1.tgz` (covers 00:58:16-01:26 UTC, one server start).
`$W` = `/home/mfilimonov/workspace/ClickHouse/master/tmp/pr3000-rework`, `$H` = `$W/harness/utils/ca-soak`.

## Verdict {#verdict}

- **Not caused by the change.** The object is the staged manifest of an INSERT build whose `precommitAdd` was refused
  before any request was sent, during an object-store stall that paused ch1's mount lease. No ref-log record ever
  named it, so no GC fold can see it. Its only reclaimer, the orphan manifest sweep, cannot delete a manifest of the
  writer's current epoch (rule 1 of `manifestDeletionPremise`), and ch1 stayed in epoch 1 for the whole run.
- Every code path involved (writer, ref ledger, orphan sweep, sweep schedule, sweep work budget) is outside the T vs A
  diff. The precursor counter is 1 in this run and 0 in the other three runs of the cell.
- **Not the September `long-final-a` signature.** **No backlog item names this class**; nearest are CAS-446 (same
  trigger, different consequence) and the premise-first sweep spec, which lists "reclaiming orphans of the chain's
  current epoch" as out of scope.

## 1. The object and its timeline {#object}

| fact | value | label |
|---|---|---|
| key | `soak_pool/cas/manifests/ca_soak_ch1/store/46f/46fafb82-7520-4eff-a265-29b346e8083c@cas@/0000000000000001-0000000000000b20/000001.zst` | MEASURED `$H/scenarios/runs/20261209T005813_S11_seed20260930/forensics/fsck_detail_by_class.json` |
| size | 2871 bytes | MEASURED same file; also `WriteBufferFromS3 ... object size 2871` in the ch1 server log |
| identity | writer epoch 1, build sequence 0xb20 = 2848, ordinal 1 (`ManifestId` `1:2848:1`), namespace = table `default.s11_buckets` on ch1 | READ `Formats/CasLayout.h:327` (`manifestKey`); MEASURED `build_start` detail `{'build_seq':'2848','epoch':'1'}` |
| writer | INSERT query `4b40efc4-b054-46d5-b6df-879c4c35bbcb`, part `tmp_insert_31_2400_2400_0`, thread 280 | MEASURED `$W/runs/w2s11-T-r2/raw/ca_events_summary_ca-soak-ch1-1.tsv` |

Timeline, UTC (ca_events and the ch1 server log):

| time | event | label |
|---|---|---|
| 01:06:15.73, 01:06:46.12 | RustFS `503 Service Unavailable` on the mount renewal thread 241 | MEASURED server err log |
| 01:06:17.61 | ch1 mount renewal recovered after 10403 ms, `committed_by_read`, `remaining_confirmed_budget_ms=19597` | MEASURED server log, `watermark_renew` event |
| 01:06:34.16 | `build_start` seq 2848 | MEASURED ca_events |
| 01:06:37.17 | manifest PUT times out (`Poco::TimeoutException`), `WriteBufferFromS3 was canceled`; settle reads time out at 37.67, 42.67, 47.73; attempt 4 at 48.03 | MEASURED server log (13 lines name the key, all 01:06:37-01:06:48) |
| 01:06:51.12 | renewal read of `gc/server-roots/ca_soak_ch1/mount` times out again | MEASURED server log |
| 01:06:52.0676 | `manifest_put` `1:2848:1` ("stageManifest: part-manifest body written") | MEASURED ca_events |
| 01:06:52.0676 | `CasWriteRetryLater`: ref-log append txn `1-7819` "was refused BEFORE any request was sent" — the `precommitAdd` append | MEASURED err log; stack `CasRefLedger::commitRefChunk` <- `PartWriteTxn::precommitAdd` <- `ContentAddressedTransaction::precommitAndUpload` |
| 01:06:52.0697 | ch1 renewal recovered after 14457 ms — 2 ms after the refusal | MEASURED server log |
| 01:06:52.1925 | `precommit_removed` + `build_abort` (`staged=1`), thread 84; INSERT fails to the client with code 210 | MEASURED ca_events, err log |
| — | no `precommit` (ok) event for seq 2848; every other abort in all four runs has one (see §3) | MEASURED ca_events |
| 01:16:54.47 | orphan sweep page 3 (round 3) reaches ch1's keys at seq 0x7d1 and retains the whole namespace: "the round's recovery work budget ran out" | MEASURED server log (`CasOrphanManifestSweep` debug) |
| 01:23:40 | orphan sweep wraps (`orphan_manifest_sweep_completed=1`); later rounds `run_orphan_manifest_sweep=0` | MEASURED `$W/runs/w2s11-T-r2/predown/ch1/gc_log.tsv` |
| 01:23:54-01:26:25 | 9 forced rounds and the intent drain end with residual unreachable = 1 | MEASURED `$W/runs/w2s11-T-r2/report.md` (`gc_fixpoint_history` ... 25, 1, 1, 1) |

What referred to it: nothing durable. The precommit grant was never sent, so the ref log never named `1:2848:1`
(INFERRED from the refusal text plus the `!gave_up->sent_any` arm, READ `Pool/CasRefLedger.cpp:4704-4729`: the lane
is restored to `Ready` and the txn id is not consumed). The abandon's removal emitted no op: under `Uncertain` its
closure returns `{}` when the precommit is absent (READ `Pool/CasPartWriteTxn.cpp:1243`, `:1251`). The
`precommit_removed` event is emitted after `appendRefOps` returns either way (READ `:1270`), so it does not show that
a record was written.

Why the refusal: INFERRED. The last confirmed renewal at 01:06:17.6 left about 19.6 s of confirmed budget, so it
lapsed near 01:06:37. The next renewal confirmed only at 01:06:52.0697. The precommit append arrived 2 ms earlier.
`CASRefAppendPreAttemptRefused` is documented as "the mount fence or the operation deadline rejected while zero
attempts had been made". The exact `GaveUp` reason is not logged, so lease fence vs. operation deadline (the build
had spent 18 s in `stageManifest`) is not distinguished. Either one gives the same outcome.

## 2. Why no GC round condemned it {#why-not-reclaimed}

Two reclaimers exist. Neither could take it.

**Fold path (blob/manifest edges).** The fold reclaims a manifest body only after it folds a ref-log removal that
names it. No record names this one (§1). INFERRED; no code path is needed to show it, because nothing named the body
in the first place.

**Writer cleanup.** `precommitAdd` sets `precommit_state = Uncertain` before the append (READ
`Pool/CasPartWriteTxn.cpp:836`). It reverts only on `RefAdmissionRefusedException` (READ `:892`). The not-sent
refusal is raised as a plain `CasWriteRetryLater` (READ `Pool/CasRefLedger.cpp:4725`, `makeCasWriteRetryLaterExceptionPtr`),
so the state stays `Uncertain`. `cleanupStagedManifestDebrisBestEffort` then skips the body on purpose, because the
precommit is `attempted` (READ `:1329`, `:1334`). Its comment says "an unreferenced body is ordinary orphan-sweep
debris".

**Orphan sweep** — `planManifestCursorPage` (`Gc/CasOrphanManifestSweep.cpp:707`), called from `Gc::fold`
(`Gc/CasGc.cpp:4446`). Three independent conditions kept the key out. Any one is enough.

1. **Rule 1 (decisive, by design).** `manifestDeletionPremise` retains every manifest whose writer epoch is not
   strictly below the sealed fold cursor's epoch: `if (!(manifest.prefix.writer_epoch < cov.last_folded_ref_id.writer_epoch))`
   (READ `Gc/CasOrphanManifestSweep.cpp:508`). ch1 had one server start and writer epoch 1 throughout. MEASURED:
   one `Starting ClickHouse` in the log; `epoch '1'` on every `build_start` and `watermark_renew`; txn ids `1-*`. So
   every page of every round would retain this key as `UnconsumedSeal`. It is reclaimable only after ch1 enters epoch
   2 (restart or remount) and the fold crosses the epoch-1 seal. The premise-first spec says the same ("Reclaiming
   orphans of the chain's current epoch. Needs a new premise.", `docs/superpowers/specs/2026-12-03-cas-orphan-sweep-premise-first-design.md`, section "Not in this spec").
2. **Work budget on the one page that covered it.** Page 3 started ch1's keys at 0x7d1 = 2001 at 01:16:54. Page 2
   started at 0x3e9 = 1001 and page 1 at 1: one key per sequence (MEASURED server log). Every ch1 manifest in the
   visible events has ordinal 1, and seqs 2001..2848 hold 848 keys (MEASURED ca_events). So the 1000-key page covered
   0xb20 (INFERRED by arithmetic). On that page `activeManifestKeys` hit `gc_round_sweep_recovery_op_budget`
   (READ `:270`, `:887`). The namespace went into `errored_namespaces`, and every later ch1 key on the page was
   skipped with the cursor advanced (READ `:917`). MEASURED: `retained_work_budget=1`, `skipped=1000`.
3. **Schedule.** The wrap at 01:23:40 set `orphan_manifest_sweep_completed_at_ms`. `orphanManifestSweepDecisionOf`
   returns `SkipUntilIntervalElapsed` for `orphan_manifest_sweep_interval_sec` = 3600 (READ
   `Gc/CasOrphanManifestSweepSchedule.cpp:13-34`, `ContentAddressedSettings.cpp:69`). So the nine forced rounds never
   listed `_manifests` again. MEASURED `run_orphan_manifest_sweep: 0` in every `defer_decision` row after 01:23:40.

No round was suppressed, no hold was set, and no namespace or incarnation rule applied. MEASURED: `retained_hold=0`
and `retained_no_coverage=0` on all 10 pages; all 19 rounds `Success` or `Deferred`; `GC no Failed rounds` passed.

## 3. Does the path differ between T and A? {#t-vs-a}

- **No line on the path is in the diff.** MEASURED:
  `git diff 20c90ab6db33 ec9cbe86c4f0 --name-only` restricted to `Pool/`, `Backend/`,
  `ContentAddressedTransaction.cpp` and `Gc/CasOrphanManifestSweep.cpp` is empty.
- **The diff never mentions the sweep budget.** MEASURED: `sweep_recovery`, `max_sweep` and `sweep_namespaces` occur
  0 times in it.
- **The only `Gc/CasGc.cpp` hunk next to the sweep call is blob-only.** It is the `touched_blobs` /
  `referenced_blobs` read-ahead sets (`fold`, hunk `@@ -4466`). The `planManifestCursorPage` invocation is unchanged.
  `settleBlob`, `closeBlob`, `classifyBlobBody`, `CasRetiredEntry.h`, the held run records, `flush_shard` and the
  merge's emit path all act on blob rows and source-edge runs. A manifest with no ref record never enters them.
  READ (diff); INFERRED that none can affect it.
- **The read-ahead change cannot move the budget.** `CasGcReadAhead` changed, and the sweep's `ReadAheadKeyReader`
  uses it. But the recovery budget is charged once per replayed record (READ `Gc/CasOrphanManifestSweep.cpp:285`,
  `:364`), not per read. Rule 1 retains the key in either case.
- **T's code was not running during the stall.** ch1's round 1 finished at 01:05:08 and round 2 started at 01:10:08.
  ch2 only probed the lease (`NotALeader`). MEASURED both `predown/ch*/gc_log.tsv`. The stall (01:06:15-01:06:52) fell
  between rounds, so T's GC requests did not load RustFS at the time.
- **The change cannot produce this leak.** The orphan is created on the writer by a not-sent precommit refusal. Its
  reclaim is blocked by rule 1. Both are identical in A.

Why one run in four: the precursor is a store stall that lapses the mount lease while an INSERT's precommit is in
flight. Only T-r2 had it.

| run | `CASRefAppendPreAttemptRefused` ch1/ch2 | `CASMountRenewalRecovered` ch1/ch2 | aborts without a preceding `precommit` | leak |
|---|---|---|---|---|
| A-r1 | 0/0 | absent/absent | 0 of 10 | 0 |
| A-r2 | 0/0 | absent/absent | 0 of 8 | 0 |
| T-r1 | 0/0 | absent/absent | 0 of 10 | 0 |
| T-r2 | **1**/0 | **2/2** | **1 of 9** (seq 2848) | 1 |

MEASURED `$W/runs/<run>/predown/ch*/events.tsv` (counters cover the whole server life) and `raw/ca_events_summary_*.tsv`.
The abort column covers only the first ~12 minutes of each run (the summary is capped at 100000 rows). The counter
column covers the whole run. The passing runs did not have the precursor; they were not lucky. Had they had it, they
would have failed too: rule 1 makes this class unreclaimable within one epoch (INFERRED). The aborts that did occur
everywhere are fetch builds with a durable precommit (`precommit_ok`). The fold reclaims those through the removal
record.

## 4. Same as September `long-final-a`? Backlog? {#history}

**Not the same failure** (READ `docs/superpowers/reports/2026-09-30-cas-gc-request-cuts/04-leak-verdict-rca-and-head-window.md`):

| | September `long-final-a`, `-a2` | here |
|---|---|---|
| count | 9 and 63 (in batches of 3 x late removals) | 1 |
| origin | committed parts removed by outdated-part cleanup after the last round's ref listing | a build that never committed; no ref record |
| behaviour | reclaimed by further forced rounds on a live stack (15677 -> 0) | stable at 1 through 3 forced rounds plus the drain; no round can reclaim it in epoch 1 |
| verdict there | harness timing artefact | real (bounded) storage leak, product side |

**Backlog** (`docs/superpowers/cas/backlog/tasks`, searched for orphan sweep, current epoch, `Uncertain`, S11):

- No task covers "a not-sent `precommitAdd` refusal leaves the manifest body to a sweep that cannot reclaim the
  current epoch".
- Nearest:
  - **CAS-446**: same trigger. A lease pause made an INSERT fail with code 210 and nothing sent. Its scope is the
    message text and the client-visible failure, not the orphan.
  - **CAS-36** and **CAS-358**: orphan sweep correctness and cost.
  - **CAS-387**: rule 1 rests on the epoch in the key.
  - **CAS-545**: pre-send throws in the ref lane, the opposite direction (wedging).
- The current-epoch gap is recorded only in the premise-first spec's "Not in this spec" list.

## Findings for the owner {#findings}

All pre-exist in A; none is caused by T.

1. **CODE — not-sent refusal is classified as uncertain.** `CasRefLedger::commitRefChunk`'s `!gave_up->sent_any` arm
   completes items with a plain `CasWriteRetryLater`. `PartWriteTxn::precommitAdd` cannot tell it from an ambiguous
   give-up, so it keeps `Uncertain`, and abandon keeps a body that provably has no owner.
   - Fix direction: raise the type `precommitAdd` already treats as "refused before queueing"
     (`RefAdmissionRefusedException`), or a distinct not-sent type. The state then restores `NotAttempted`, and
     `cleanupStagedManifestDebrisBestEffort` deletes the body.
   - Needs a check that `sent_any` is exact for every item of the chunk.
2. **CODE — the orphan sweep cannot reclaim a current-epoch orphan.** Any `Uncertain`-abandoned body that really
   never landed stays until the writer's next epoch, plus the 3600 s sweep interval. It is bounded by the number of
   such aborts, but unbounded in time on a server that never restarts. No backlog item owns it.
3. **CODE (observability) — the abandon events overstate what happened.** When the tolerant closure appended nothing,
   `precommit_removed` ("precommit binding removed") and the `build_abort` reason ("appended a precommit-removal event
   for the live precommit (body left for GC)") both claim a removal and a GC hand-off that did not happen.
4. **TEST (harness) — the forensics and the leak verdict miss this class.**
   - `object_lifetimes.json` says "manifest key carries no queryable id", but the key carries epoch and build
     sequence (`Layout::parseManifestKey`). Joining on `build_seq` found the whole history in seconds.
   - The leak verdict cannot distinguish this class from a GC defect.

## Evidence gaps {#gaps}

- The `GaveUp` reason (lease fence vs. operation deadline) of the refused append is not logged.
- The ca_events summary is capped at 100000 rows (ends 01:10:09 on ch1). The page-3 coverage of 0xb20 is inferred from
  cursor arithmetic, not from a logged LIST response.
- The sibling runs' server logs are unreadable (`syslog`-owned, 0-byte archives). Sibling comparison uses
  ProfileEvents counters and ca_events.
