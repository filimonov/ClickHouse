# Second review of the follow-up design spec (revision 2)

Spec: `docs/superpowers/specs/2026-12-21-cas-review-findings-followup-design.md` (800 lines).
Code: every claim below read at `87a4515908ab`. `CA/` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.
Citations are by symbol first; a line number is given only where it was read at the base commit.

## Verdict

**Approve with changes.** No blocker, no major. The design holds; the lost-and-restored manifest ruling is right,
and the rebuild is in fact more conservative than the ruling says (check 1). 19 findings: 4 CODE/TEST (a step or a
test that cannot be built as written, one YAGNI), 15 PROSE (5 FALSE, 10 IMPRECISE). None changes a decision. The
spec can lose about 150-200 lines without losing a decision (check 5).

## Findings, most severe first

### F1. minor, CODE/TEST. A1 new tests and A2 tests: no token can be injected on `stream`

- Spec: A1 "New tests", row "One-attempt and code assertions of the request layer: invalid raw token on `read`,
  `head`, `list`, `stream`"; A2 tests, row "Store answer on an adopted run fails the rebuild: answer refused by `mint`
  on the stream open".
- Code: `CasOperation::stream` runs only `owner.backend->stream(key, access)` inside its `readLoop` lambda; no `mint`.
  `Backend::stream` returns a `std::unique_ptr<ReadBuffer>` with no token value. `ObjectStorageBackend::stream` says
  so: "a stream observes no incarnation to answer with", and it is not marked `NativeConditional`, so the GCS dialect
  check (`applyGcsConditionalDialectToResponse`) does not run on it either.
- Consequence: both injections are unbuildable. The A2 "Order" paragraph ("Before step 1 a store answer on an adopted
  run is read as a corrupt run") is moot for runs: no token-less answer exists on that path. A2 depends on step 4
  (`algoFromByte`) and on the refill conversion, not on the `mint` conversion.
- Fix: `stream` row: "a backend `stream` that throws a malformed-record code at open" and "a refill that throws".
  A2 row: keep only the refill injection. "Order": "A2 lands after A1 step 4 (run record key) and the refill
  conversion of step 1."

### F2. minor, CODE/TEST. A2 mechanism 3: the fsck "callback" is a per-run retry policy, not a stop check

- Spec: "`AdoptedRunReader` with the round's `throw_if_stopped` as its callback, as fsck passes a deadline
  (`CasFsck.cpp:854-856`)"; test "the read returns within one stop-check interval".
- Code: `AdoptedRunReader::RunPolicy` is `std::function<Retry()>`. `openNextRunChecked` calls it once per run open
  (`run_policy ? run_policy() : Retry::standard()`), to bound the open. fsck passes `deadline.bound(...)`, a `Retry`.
  Refills of the body (`AdmittedBodyReadBuffer::nextImpl`) check the fence and liveness only; `CasOperation::gate`
  says "A query's or a background owner's stop never feeds it". A stop during one long run is not seen.
- Fix: "The row loop of the new reader calls `throw_if_stopped` every `kMergeRowsPerStopCheck` rows; the run policy
  wraps it at each run open." The test stays as written; it fails if only the run policy checks the stop.

### F3. minor, PROSE (FALSE) and TEST. B3: SQL panel 47 has no query of its own and already shows "unknown"

- Spec: B3 "SQL sibling: panel 47 ... gets the same value where it drops such a disk. Panels 5 and 30 there ... filter
  `statistics_generation IS NOT NULL` on purpose." Series B tests: "extracts `targets[].query` from the JSON by panel
  id".
- Code: `cas-sql-overview.json` panel 47 target is `{"datasource": "-- Dashboard --", "panelId": 5}`: it reuses
  panel 5's result. Panel 5 does not filter disks out: `has_stats` uses `statistics_generation IS NOT NULL` only as an
  `argMaxIf` condition, and `stats_complete = countIf(has_stats) = arrayUniq([$disk])` makes `sums_unknown` NULL for a
  selected disk without statistics. Panel 47 maps NULL to "unknown" (blue). It never shows "all known" for that disk.
- Fix: "Panel 47 reuses panel 5; a selected disk without statistics already shows `unknown`. No change, or rename the
  NULL text to `no statistics` to match panel 44 (open decision 9)." The test evaluates panel 5's `sums_unknown`; the
  extraction must follow `panelId`.

### F4. minor, PROSE (IMPRECISE). A4 table misses one loop exit with a queued request

- Code: `CasGcScheduler::loop` calls `exit_if_pool_terminal()` right after the wait, before `gc_round_mutex`, and
  returns with `rebuild_request` still set. The spec lists only the exits under the round mutex (teardown and the
  second `exit_if_pool_terminal`).
- Fix: add that exit to the row "loop exits on teardown or a terminal pool".

### F5. minor, PROSE (IMPRECISE). A1 tables 1 and 2 miss exits

- `resolveRefCursorSuccessor`: `ordinary_successor` throws `CORRUPTED_DATA` "cursor ... has no representable
  successor" (`CasRefProtocol.cpp:1086-1088`), reached at `:1115` and `:1131`. Today and new: chain end. Retry: no.
- `chooseRecoveryGrounding` (`CasRefCkpt.cpp:20-57`) has exits beyond "absent or without `life_epoch`":
  `INVALID_STATE` for a `Creating` or unsupported catalog state, and `CORRUPTED_DATA` for `checkRefCkptInvariants`,
  a checkpoint without `committed_through` that names a snapshot, a snapshot equal to the epoch seal, a base with no
  successor. All end the round today and after.
- Fix: one row in table 2, one row in table 1.

### F6. minor, PROSE (IMPRECISE). A1 Decision contradicts table 4, row "held life"

- The Decision and "Failure asymmetry" say a cause a retry can change ends the round. Table 4 marks the held life
  Retry `yes` and keeps the chain end. Only the `store` rows have a stated exception.
- Fix: state the exception and its reason in the Decision ("a held life keeps the chain end: a hold is what the
  rebuild resolves"), or mark it for open decision 1 next to the `store` rows.

### F7. minor, PROSE (IMPRECISE). A1 Retry `yes` for "store answer without a valid incarnation"

- Two of the three sources are properties of the stored object: the GCS response whose `x-goog-meta-*` and
  `x-amz-meta-*` headers differ (`GCSConditionalDialect.cpp:246`) and an emulated store that reports no etag
  (`emuMintToken`, `CasObjectStorageBackend.cpp:541`). A retry returns the same answer until the object changes.
- The outcome (round fails) is right. The column and the cost are wrong: such an object fails every rebuild.
- Fix: Retry `store` or "until the object is rewritten"; add the cost to open decision 1.

### F8. minor, PROSE (FALSE). A1 impact table, row "Write settlement": the write path does see the new code

- Code: `CasOperation::observe` reads back through `headUnder` / `readUnder`, which step 1 converts. It is called by
  write settlement (`CasRequests.cpp:1437`, `:1793`). Its `catch` rethrows a local fault, so classification is
  unchanged, but a write whose read-back meets a token-less answer now surfaces the new code.
- Fix: "Write settlement: the read-back (`observe`) sees the new code and rethrows it as a local fault, as today for
  `CORRUPTED_DATA`; the write lambda keeps `CORRUPTED_DATA`." The pin test "a conditional write that observes a
  token-less object keeps `CORRUPTED_DATA`" must inject in the write (`emuObserveToken` under the conditional write),
  not in the read-back.

### F9. minor, PROSE (FALSE). A2 table "What a later regular round does with a carried row"

Against `decideIntentStep` and `decisionHeadNeed` (`CA/Gc/CasIntentRules.cpp`):
- "Every transition needs ... an untouched zero" is false for the spare (decided when `at_zero` is false) and for the
  re-condemn on `HeadSeen::Other`, which is decided at any zero, touched or not.
- The re-condemn applies to every row state, not only `pending`.
- Missing: `candidate` with a `HEAD` that shows no body is dropped ("No intent is created for a body that is gone");
  `standing` with `HEAD` `Same` is an anomaly and carried.
- "Row states": `standing` also comes from orphan-intent adoption when the `HEAD` shows another identity
  (`adoptOrphan`, `CasBlobInDegree.cpp:873-878`), not only "body found absent".
- Fix: replace the table by one sentence and a pointer to `decideIntentStep` (see check 5).

### F10. minor, PROSE (IMPRECISE). Goals and Anti-goals misstate what A2 drops

- Goal 2 lists "a life sent to its chain end" as an exception to keeping rows. Rows are per shard and are kept
  whatever the lives do; what a chain-end life loses is the reclamation of its window's removals (no row is minted).
- Anti-goal: "after A2 it drops only the rows of a run that fails its checks twice" leaves out the seal found by
  listing, which A2's own state table drops.
- Fix: Goal 2 exceptions: "a seal found by listing, a refused run"; add "removals after the cursor of a chain-end
  life are not condemned" as a separate sentence. Anti-goal: add the listed seal.

### F11. minor, PROSE (IMPRECISE). A3 omits STOP during FORGET

- Code: `forgetDisk` holds `lifecycle_mutex` and `gc_scheduler_mutex` for its whole run and moves the scheduler out of
  the member under `pointer_mutex` before calling `Pool::forgetDisk`. A STOP that arrives first takes its early
  snapshot before the move and calls `requestStop` before FORGET's fence.
- Harmless: START needs `lifecycle_mutex`, so no restart can follow, and FORGET's callback stops the same object.
  It is still the "GC stopped, pool not fenced" state that "Not in this change: `forgetDisk`" names as the reason not
  to reorder.
- Fix: one row in the A3 interleaving table: "FORGET running, then STOP: signalled before the fence; no START can
  run; FORGET joins."

### F12. minor, PROSE (IMPRECISE). A5: the proxy branch does not exist

- `tests/integration/test_cas_cross_table_copy_gc/test.py` starts both nodes with `with_rustfs=True`; the disk
  endpoint is `http://rustfs1:11121/...` directly. No S3 proxy, no rebuild or `ReplayOwners` failpoint at the base.
- Fix: drop the proxy branch. State that A5 adds a product failpoint (a pausable one in `ReplayOwners`) and its
  tag rules.

### F13. minor, PROSE (FALSE in 2 rows, incomplete). A1 table "every decoder of a blob hash algorithm"

- "fsck manifest, `CasFsck.cpp:1385` ... no `catch`": false. The decode sits in the per-namespace `try` of the refs
  walk; its `catch (const Exception &)` records the namespace as unchecked ("fsck could not examine this namespace"),
  for any code. Same before and after.
- "Pool meta ... `CasPool.cpp:156` ... mount or command fails": false for that site. It is a `catch (...)` that
  returns `StayTransient`.
- Missing decoder: `algoFromPathSegment` (`CA/Formats/CasLayout.cpp:43`, behind `parseBlobKey` and
  `parseBlobIntentKey`) returns `nullopt` for an unknown algorithm. A newer-algorithm blob key reads as "not a blob
  key" and an intent key as malformed (fsck counts `intent_malformed`, `CasFsck.cpp:643`). Unchanged by step 4; the
  table claims to list every decoder.
- Missing: the own-encoding round trip in `Parts/PartFolderAccess.cpp:767` (cannot meet an unknown algorithm).
- Fix: correct the two rows; add the two decoders as "unchanged".

### F14. minor, CODE/TEST. A1 test "Store answer during the walk": name the read

- The replay reads the record at the cursor (when the cursor is above the snapshot), the epoch heads and the records
  after the cursor before `ownerChangesAbove` reads them again (`planRefStops`,
  `recoverRefTableDetailedFromAuthorityBounded`). An injection on the first read of the key fires in the replay,
  where the base already fails the round, so the test passes at the base.
- Fix: "on the read by `resolveRefCursorSuccessor` or the window walk, after the replay read the same key".

### F15. minor, CODE (YAGNI). A1 step 2: five `hold_cause` values, one reader

- Only step 3 reads the cause, and only `NewerFormat`. The fold and the orphan sweep read only `kind` (spec says so).
  `Absent`, `Malformed`, `NoBacklink`, `BacklinkBelowCursor` have no reader; the test "reports each `hold_cause`"
  pins them.
- Fix: one flag (`newer_format`) or a two-value cause, and the test for that value.

### F16. nit, PROSE. Decode-only list includes a site with a store read

- `CasBlobInDegree.cpp:242` (`nextInRunChecked`) wraps `view->next(rec)`, which refills from the store (the comment
  there says so). After step 1 a converted refill skips the `addMessage` branch only. Move it to the other table with
  "message only".

### F17. nit, PROSE. Counts and names

- A2 Docs: "12 and 16 lines": both `alerts/tests/*.test.yml` files have 12 lines with the annotation.
- A2 mechanism 5: `ShardFoldOptions::parent_rows` does not exist at the base; say "a new field".
- A1 mechanism 1: `AdmittedBodyReadBuffer::nextImpl` is at `:476` (the class is at `:457`).
- Table 3: `:815` is the runtime backstop for a new enumerator; the shape check that throws is
  `classifyOwnerTransitionShape` (`CA/Formats/CasRefLogFormat.cpp:586`).

### F18. nit, PROSE. Statistics citation

- `statisticsMetrics` is at `ContentAddressedMetadataStorage.cpp:449-478`; `:436-447` is `poolStatisticsView`.

### F19. nit, PROSE. Predicate table "pins the old code"

- `gtest_cas_decode_errors.cpp:126-132` pins nothing that changes: the new code is not in
  `isMalformedStoredRecordError`. It gains a negative entry; it does not change.

## Check 1. The lost-and-restored manifest

**Ruling confirmed. A2 adds no exposure, no earlier deletion and no row state that regular folds cannot reach on
that sequence.** The rebuild is stricter than the ruling says.

Without a rebuild (traced):
- `foldManifestEdges` returns `nullopt` for an absent body (`CasGc.cpp:2541-2543`).
- The `+1` precommit with an absent body and a build under the floor is skipped: no edge, no touch, no hold
  (`CasGc.cpp:4497-4521`). The promote emits no edge (`manifestEdgesOfTxn`, `OwnerTransitionShape::Promote`).
- The blob stays an untouched zero. `candidate` creates the intent without a `HEAD` (`decisionHeadNeed` returns
  `None` for a non-pending row at an untouched zero); `pending` with `HEAD` `Same` decides `DeleteBody`
  (`CasIntentRules.cpp:146-147`).

With a rebuild, by when it runs:
- After the skip, manifest still absent: the skipped precommit is behind the adopted cursor, so its part is a counted
  owner at the cursor (`Precommit` or `Committed` role in `planOwnerReads`). Its body is read; absent means
  `rep.refusal` ("DATA LOSS" for committed, the precommit refusal otherwise). No commit.
- After the skip, manifest back: the rebuild counts its edges; the row is dropped as referenced. The rebuild
  repairs the count the fold lost. This holds today and with A2.
- Before the skip (precommit after the cursor): an unfinished precommit is not read (`planOwnerReads`,
  `take_at_cursor` false); the next fold reads it exactly as without the rebuild. A promoted one is a committed owner
  not counted at the cursor, but its body is still checked: absent means refusal.
- Life sent to its chain end: every owner at the chain end is counted and read; absent body means refusal.

What A2 changes on this sequence: only the "before the skip" case. Today the rebuild drops the row, and the later
skip leaves the blob with no row: leaked, never deleted. With A2 the row is carried and regular folds take the same
steps as in a pool that never rebuilt. The spec's sentence "today the rebuild drops the row, so that one blob is
leaked" is true for that ordering only; the other orderings refuse or repair.

Row states: A2 carries rows unchanged, filtered to a subset (`suppress_destructive`, no hooks, no nominations), with
`condemn_round` below the next parent round (`round = max(state.round, max_gen) + 1`), so `checkRow` accepts them.

One state difference outside this sequence, for the gate's scope: a chain-end life's window is never folded, so a
key that window touched is an untouched zero in the rebuilt run. A regular fold would mark it touched for one round
(and a `pending` row would carry). I find it safe on a conforming store: a writer that reused the body did so with
its precommit durable before its `HEAD`, and that precommit is either an owner at the chain end (counted) or after
the replay end (folded by the next round); with a confirmed intent a writer does not reuse the old incarnation. Today
the same `pending` rows lose the touch too (dropped, then adopted by the intent sweep at zero). Name it in "Gate
before the code".

## Check 2. New tables against code (summary)

| Table | Result |
|---|---|
| A1 tables 1-5 | Rows and codes correct; two missing exits (F5); held-life contradiction (F6); Retry of store answers (F7); `:815` (F17) |
| Status of the reused callee | Correct: fold `CasGc.cpp:4222-4240`, sweep `CasOrphanManifestSweep.cpp:322-336` read only `kind` |
| Impact: classification users | Correct except write settlement (F8). `isTransientGcRoundError` and `isErrorCodeImportant` rows verified |
| Impact: `== CORRUPTED_DATA` sites | Partition verified by an untruncated grep (also `DB::ErrorCodes::` spellings and the `failureJudgedAgainstCkpt` / `restartsOnMovedBase` callers): every site is in one of the two lists; one misfiled (F16) |
| Other 9 callers of the predicate | Verified: every read sits outside its `try` (`:3062`, `:4046`, `:4404`, `:7023`, `:7044`, scheduler `:269`, sweep `:974`, `:1075`) |
| Hash algorithm, 13 rows | Two rows false, two decoders missing (F13) |
| A2 transitions and invariants | Transition table wrong in places (F9); the four input invariants hold against `decisionHeadNeed` and the merge contract |
| A3 proof | Holds: `requestStop` no-op when `Stopped`, `start` joins then sets `Running` and resets `gc_stopped_since`, `stopRequested` is the state; no throw between the locks in `gcStop`. FORGET row missing (F11) |
| A4 state table | One exit missing (F4); `NotLeader`, `start` failure, force OR, `:914` verified |
| B2, 17 rules | Verified: exactly the 17 rules that aggregate with no pool label; all other rules are `by (instance)` or per series |
| B3 table | Verified: no scheduler means no `CASGCIsLeader` and no generation series (`ServerAsynchronousMetrics.cpp`, `gcHealth` nullopt). SQL sibling wrong (F3) |
| B4 | Verified: 8, 4, 4 timeseries targets with `extrapolate: true` |

## Check 3. Ledger honesty

Sampled 52 accepted or accepted-in-part rows, including every first-round blocker and major:
O-1, O-2, O-3, O-4, O-5, O-6, O-7, O-8, O-10, O-11, O-13, O-14, O-15, O-16, O-17, O-18, O-19, O-21, O-22, O-N2,
O-2b, O-4e, O-4h, O-5b, X-1a, X-2, X-2a, X-2b, X-3, X-3a, X-3b, X-3c, X-3d, X-3e, X-4, X-4a, X-5, X-5a, X-5b, X-7,
X-8, X-9, X-10, X-11, X-12, X-13, X-14, X-15, X-16, X-17, X-18d, X-C6.

- In the spec and right: 45.
- In the spec, partly wrong:
  - O-1: conversion placed right; `stream` test unbuildable (F1).
  - O-4, X-2: census still misses two exits (F5).
  - O-13, X-12: one loop exit missing (F4).
  - X-7: transition table still stronger than the code in places (F9).
  - X-8: the "callback as fsck" mechanism does not exist (F2).
  - X-5: step-4 table has two false rows (F13).
  - X-T1 (sampled with these): injection point still ambiguous (F14).
- Owner-decision rows X-1, X-1b, X-8a: the options and costs in open decision 1 are stated correctly, except the cost
  of F7.

Rejected rows, all 6:
- O-4d: sound. `BlobRefFields::build` has two production callers (`CasGcOutcomesFormat.cpp:123`, part manifest);
  ref log bindings use their own fields, so step 4 touches no ref log enum.
- X-6a: sound. My trace (check 1) shows no sequence where A2 adds a deletion, so a test of the restored-manifest
  outcome belongs to CAS-648 / CAS-634.
- X-C4, X-S3: rulings 10 and 1; outside this review.
- X-T18: sound but thin. `06037_cas_runbook_queries_analyse` checks that the new C5 queries analyse, not that they
  answer the question asked. Acceptable for runbook text.
- X-S1: owner decision 12; sound.

"Already true" rows: O-20 verified (`debugging.md:278-279`, `:299`); X-6 verified (check 1).

Ten citations taken over without a re-read: all ten verified at the base. `CasGc.cpp:1870-1890` (standing rows not in
condemned bytes, `:1886`), `:5166-5206` (parent confirmation), `:4222`, `CasOrphanManifestSweep.cpp:322`,
`CasBlobIntents.cpp:16-48`, `CasBlobInDegree.cpp:848-881`, `CasPool.cpp:1436` (the stop call inside `forgetDisk`; the
function goes on after it, the spec's range `1395-1436` is right), `CasFormat.cpp:107-111` (`UNKNOWN_FORMAT_VERSION`
for a newer compatibility version), `CasTextFormat.cpp:338` (critical key), `gtest_cas_wire_vocab.cpp:328` (dialect
word, correctly left out under ruling 4).

Unverified points of the ledger, now checked:
- Disk without a scheduler exports no leader series: verified.
- Try context of `CasGcScheduler.cpp:269`, `CasGc.cpp:3062`, `:4046`: reads outside the `try`, verified.
- Fold scope above `:4478`: no `catch` between `foldManifestEdges` and the caller of `walkNamespace`; "the exception
  leaves the fold" holds.
- SQL panel 47: read; finding F3.
- Stateless job and `utils/`: other stateless tests read `$CURDIR/../../../utils` (`03203_grpc_protocol.sh`), so the
  tree is there.
- Proxy in the A5 cluster: none (F12).
- Annotation counts: 12 and 12 (F17).
- GCS dialect exception: `PocoHTTPClient::makeRequestInternal` rethrows a `DB::Exception` after `account_error`, and
  `S3::Client` has no `catch` that converts it. The AWS SDK frames between them were not read; the spec's test
  decides it.

## Check 5. Size

The spec can lose about 150-200 lines with no decision lost:
- A1 decode-only list and the "other 9 callers" paragraph (about 12 lines): grep output. Move to the plan; keep one
  sentence ("every other comparison is decode-only; the plan repeats the grep").
- A2 table "What a later regular round does" (14 lines): restates `decideIntentStep` and is wrong in places (F9).
  Replace with "a carried row meets `decideIntentStep` as any parent row" plus the one new population (candidate
  without a manifest).
- A2 "Considered and not taken", A3 "Considered, not taken" and "Approaches considered" overlap. Keep one list.
- "Review comments with no product work" (10 lines) and the backlog rows that say "nothing" or "unchanged" (CAS-635,
  CAS-638, CAS-133, CAS-33.3, CAS-144, CAS-145, CAS-648, CAS-634): PR text, not design.
- C2 "no change" row: one line in the dispositions table.
- Open decisions 6, 7, 13, 14 are confirmations of recommended defaults. One line "confirm: ..." each, or one list.
- Open decision 2 repeats A2 "Residual exposure". Keep one.
- A1 test table and A2 test table: the pins can be one line each ("pins: ...").

Items that are not a defect a user can hit and could leave this change:
- A1 step 2 beyond `NewerFormat` (F15).
- A1 step 5 (`LOGICAL_ERROR` in two unreachable branches): code hygiene, no user effect.
- A5 bullet 1 (`std::move(owners_at_cursor)`): no functional effect. Keep only if the review comment must be answered
  in code.
- Not user-facing but answering review comments, so they stay: C1, C3, C4, B4.

## Not verified

- Whether a whole-object read or a body stream can end early without an exception (the reason for A2's second read).
- The AWS SDK frames between `PocoHTTPClient` and `readSmallObjectAndGetObjectMetadata` for the GCS dialect exception.
- That removals of a chain-end life are reclaimed later by the orphan manifest sweep when the manifest exists.
- The exactness of the rebuilt edge runs at their cursors (left to the gate, as the spec says).
- The query of `cas-sql-overview.json` panel 48 beyond its first 1800 characters; B1's description of it is taken as
  stated.
- How the FSCK scan is parked in a gtest (A3 test 2).
- Size estimates of A1 and A2. No build, test, `promtool` or Grafana was run.
