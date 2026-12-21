# Opus review: CAS review findings follow-up design

Spec: `docs/superpowers/specs/2026-12-21-cas-review-findings-followup-design.md` (329 lines, read in full).
Code: commit `87a4515908ab` in `/home/mfilimonov/workspace/ClickHouse/cas-review-followups`, read-only. Line numbers
below are at that commit. `CA/` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.
Nothing was built, run, checked out or pushed. The only file written is this report.

## Verdict

**Approve with changes.** No blocker. 9 major findings, 12 minor, 3 nits.

- The safety-critical claim of A2 ("the rebuilt seal with carried rows is a valid parent of a regular fold") is
  **not refuted**. I tried 12 scenarios against the code (finding 9). It still needs the adversarial review the spec
  plans, because my check does not cover the exactness of the rebuilt edge runs.
- The A1 **decision** (which causes fail the round) is right. The A1 **mechanism** needs a rewrite of steps 1 and 4
  before a plan is written: step 1 misses a third store-layer throw site and changes behaviour at about 11 sites the
  spec does not name; step 4 changes the decode contract of about 14 enums in one sentence, breaks a relink fallback
  and removes the repair path for one class of damaged bytes.
- B2, B3 and C2 are partial or reversed fixes as written.

### Failure asymmetry per decision

| Decision | Fails one way | Fails the other way | Safe direction | Spec picks it |
|---|---|---|---|---|
| A1: chain end or fail | chain end on a curable cause: removals after the cursor of one life are never reclaimed, silently, and the new generation is committed | fail on an incurable cause: the recovery command refuses forever | fail for causes a retry or an upgrade cures; chain end only for causes that are stable in stored bytes | yes for store answers and `UNKNOWN_FORMAT_VERSION`; **no for step 4** (finding 3) |
| A2: carry or drop a row | carry a row that should go: the next merge drops it beside an edge; a delete still needs `HEAD`, the token and zero edges | drop a row that should stay: the body leaks for good | carry | yes |
| A3: signal early | signal with no completed STOP: the scheduler is stopped although another command decides the final state | no signal: the rebuild runs to its end, with no time limit | signal early | yes |
| B3: missing statistics | false "missing": a red tile that never clears, operators learn to ignore it | false green | neither; the expression must separate "not expected" from "missing" | **not addressed** (finding 15) |
| C2: `wait_upstream_ok` | strict: a flaky control | relaxed: a retry hides the failed attempt the helper exists to catch | strict until a flake is seen | **no** (finding 19) |

## 1. Coverage: review comment to spec item

| PR | Comment | Spec item | Verdict |
|---|---|---|---|
| 3144 | 1a. Store read failure (`mint`, invalid ETag) reaches the chain-end fallback | A1 table row 1, step 1 | Covered. Mechanism incomplete: findings 1, 2 |
| 3144 | 1b. `UNKNOWN_FORMAT_VERSION` turned into `Hold` in `resolveRefCursorSuccessor` | A1 row 3, steps 2-3 | Covered. `hold_cause` matches the five `hold` sites (`CasRefProtocol.cpp:1038-1134`) |
| 3144 | 1c. Regression tests for both, generation and cursor unchanged | A1 tests | Covered |
| 3144 | 2. Outstanding candidates in a planned rebuild: "check the adopted seal and at least warn" | A2 | Covered, beyond the ask: rows are carried. The spec rejects warn-only with a reason. Findings 5-9 |
| 3144 | 3. START in the queue keeps STOP from signalling; extend `StopEndsARebuildThatAManualRoundWaitsBehind` | A3 | Covered. Findings 10-12 |
| 3144 | 4a. SQL `argMax` skips `NULL` | B1 | Covered. Sites confirmed: panel 25 has 10 bare columns, panel 30 has 2 |
| 3144 | 4b. PromQL maximum generation across disks | "already done" (PR 3166) and B2 for alert rules | Dashboards: done according to `FACTS2.md`, not re-checked. Alert rules: partial, finding 14 |
| 3144 | 5a. Joined requests; STOP drops a request without the documented line | A4 | Covered. Missing rows: finding 13 |
| 3144 | 5b. `is_leader` is a local hint, cleared after a failed round | C8 | Partly: 1 of 4 code texts, procedure not stated (finding 21) |
| 3144 | Minor: `std::move(owners_at_cursor)`; 20 ms margin in the two-server test | A5 | Covered |
| 3122 | 1a. `debugging.md` queries for slow inserts, S3 latency, retries, deduplication efficiency, GC progress | C5 | Covered for the two the spec says are missing. I did not check that the other three exist |
| 3122 | 1b. Limits of `system.cas_log`; which metrics to check (a slow first-attempt `HEAD` leaves no `BlobProbe`) | none | **Not covered** (finding 20) |
| 3122 | 1c. Queries name columns that no longer exist | "already done" | Not re-checked; relies on `FACTS2.md` |
| 3122 | 2. Double `diskSnapshot` traversal | "already done" (PR 3167) | Not re-checked |
| 3122 | 3. Will clickhouse-regression PR 188 merge first | none | Not applicable: a question, answered in the thread |
| 3133 | Metrics of different pools aggregated together: leader, last good GC, fsck panels | B2 (alert rules only) | **No disposition line** for the dashboards, and the alert rules with exactly these three examples are outside B2's range (finding 14) |
| 3165 | 1. `HeadOfAMissingKeyIsNotARequestError` for both values of `single_attempt_control_plane` | C1 | Covered |
| 3165 | 2. Correction of the PR description | none | Not applicable: text of a merged PR. Say so in the spec |
| 3166 | 1. Disk without `CASPoolStatisticsGeneration` drops out; use `CASDiskIsLive` as the baseline, report "unknown" | B3 | Partly: a different design (tile and rule), expression has false positives (finding 15) |
| 3166 | 2. Disable `extrapolate` | B4 | Covered. Count confirmed: 8 + 4 + 4 = 16 timeseries targets with `extrapolate: true` in the three SQL dashboards |
| 3174 | 1. `wait_upstream_ok` fails on a first-attempt transient error: "watch it in CI; if it shows up as a flake, we can relax it" | C2 | **Over-covered**: the spec relaxes it now (finding 19) |
| 3174 | 2. `_paced_body` closes the connection: one line in the description | none | Not applicable: text of a merged PR. Say so in the spec |
| 3174 | 3. Merge, mutation and move controls keep the 1 s margin | C4 | Covered. Test lines not checked |
| 3174 | Small: pattern `resume.*complete` | C3 | Covered |

Items in the spec with no review comment behind them: B5 (panel 38), C6 (old model wording), the backlog closures.
B5 and C6 are small; see finding 16 for B5 and finding 22 for the closures.

## 2. Premises checked in code

| Premise | Result |
|---|---|
| A1 "Today": one `try` over reads and decodes, catch sends everything malformed except `UNKNOWN_FORMAT_VERSION` to chain end | True. `CasGc.cpp:6739-6822` |
| A1: three more exits reach the fallback | Undercounted. The `nullopt` exits are: checkpoint names no life epoch, `Hold`, `Terminal` with a mismatching replay, walk end differs from the replay; plus five `fail` exits of `walkRefChain` that arrive as `CORRUPTED_DATA` (finding 4) |
| A1: `mint` and `emuMintToken` are the store-layer sources | Incomplete. Third source on the read path: `src/IO/S3/GCSConditionalDialect.cpp:246` (finding 1) |
| A1: "`classifyReadFault` keeps returning `Propagate`" is enough | False for the other users of `isStoreAnswer` and `isLocalFault` (finding 2) |
| A1: "other callers of `isMalformedStoredRecordError` keep the read outside the `try`" | True for the six I re-read: `CasGc.cpp:3052`, `:4038`, `:4412`, `:7011`, `:7494`, `CasOrphanManifestSweep.cpp:966`. Not re-read: the rest of the 11 |
| A1: fold and orphan sweep ignore the new field | True: `CasGc.cpp:4222`, `CasOrphanManifestSweep.cpp:322` read only `kind` |
| A1 row "record at the cursor absent stays chain end" is stable under a retry | True, by an argument the spec does not give: only a GC leader deletes ref logs, after its commit (`CasGc.cpp:5166`, `planRefCleanup` caller `:5891`), and the rebuild commits by a conditional replace of `gc/state` (`:7727`) |
| A2: under `suppress_destructive` every row state is carried at zero and dropped beside an edge, with no `HEAD` | True. `CasIntentRules.cpp`, read in full: `standing`, `pending`, `candidate` all decide `Carry` at zero; `decisionHeadNeed` is `None`; without the flag a `standing` row decides `DeleteIntent`, as the spec says |
| A2: carried rows pass the next round's row check | True: the rebuilt round is `max(state.round, max_gen) + 1`, and `checkRow` refuses only `condemn_round > parent_round` |
| A2: `previewAdoptedShard` reads one shard | True. `CasBlobInDegree.cpp:1170-1186` |
| A2: writer order (durable precommit before `ensureBlobPresent`, intent read after the `HEAD`) | True. `CasPartWriteTxn.cpp:373-377`, `:509-513` |
| A3 "Today": `gcStop` takes `lifecycle_mutex` and only then signals | True, with one precision: at this commit it signals **before** `gc_scheduler_mutex` (`ContentAddressedMetadataStorage.cpp:1153-1164`), so one row of the A3 table is already fixed (finding 11) |
| A3: a stop signal raised before `start` cannot survive a start | True and can be stated now (finding 10) |
| A4 "Today" cells | True: `requestStop` resets silently (`CasGcScheduler.cpp:192-205`); `start` failure resets (`:176-183`); loop catch logs "the request is dropped" (`:914`) |
| B1 sites and counts | True (script over the exported dashboard files) |
| B2 range "lines 229-367 (8 rules)" is all the cross-pool rules | False (finding 14) |
| B3: `CASDiskIsLive` exists wherever statistics should | False: `poolStatisticsView` is empty without a `gc_scheduler` (finding 15) |
| B4 count 16 | True |
| C2: the strict behaviour is unpinned | False: a test and a docstring pin it (finding 19) |
| C7 doc lines `debugging.md:594-596`, `:541-547`, `monitoring.md:494-497`, `:515`, `garbage-collection.md:1468` | Lines exist and hold the sentences meant. `garbage-collection.md:1468` is the table header; the rows are `:1470-1473` |
| A2 doc lines `monitoring.md:488-489`, `:496-499`, `:517`, `debugging.md:607`, `:613-614`, `garbage-collection.md:1473` | Match. `health.md:144` and `garbage-collection.md:1101-1103` not checked |

Stale citations (the fact base `FACTS.md` was read at `74746eea3555`, the spec branches from `87a4515908ab`):
`CasFsck.cpp:555` is `:561`; fsck `:1693` is `:1731`; `CasObjectStorageBackend.cpp:859` is `:869`;
`CasInMemoryBackend.cpp:201` does not exist at the base (the file was removed; `CasInMemoryBackend.h` has no
`CORRUPTED_DATA`).

## 3. Findings

Each finding: severity, label (DESIGN / FACT / PROSE), spec section, evidence, proposed change to the spec text.

### Series A1

**1. major, DESIGN. A1 step 1 closes the store-layer class by naming two throw sites; a third exists on the read path.**
- Evidence: `src/IO/S3/GCSConditionalDialect.cpp:246` throws `CORRUPTED_DATA` on a response whose `x-goog-meta-*` and
  `x-amz-meta-*` headers differ. `src/IO/S3/PocoHTTPClient.cpp:912-917` rethrows a `DB::Exception` unchanged. Neither
  the spec nor `FACTS.md` names it. `mint` (`CasRequests.cpp:413-417`) is called inside the `readLoop` lambda of
  `readUnder`, `headUnder`, `listUnder` (`CasRequests.cpp:770-805`), so `readLoop` (`CasRequests.h:691-697`) is the one
  place every request of these kinds passes.
- Prediction if I am right: with step 1 as written, a GCS-dialect response with mismatching metadata headers during
  the walk still commits a rebuild at the chain end. A gtest with a backend that throws `CORRUPTED_DATA` from a read
  (not from `mint`) shows it.
- Proposed text for step 1: "No malformed-record code leaves the request layer. `readLoop` rethrows an
  `isMalformedStoredRecordError` that escapes the request lambda as `CAS_INVALID_STORE_ANSWER`, keeping the message.
  `mint` and `emuMintToken` throw the new code directly. Test: a backend that throws each of the four codes from a
  read fails the rebuild." The plan must first confirm that no caller-supplied decode runs inside the lambda (not
  checked for `CasOperation::stream` and the read-ahead path).
- Minimum alternative: add the GCS site to the table and state that the enumeration of throw sites is the mechanism,
  with a grep of `CORRUPTED_DATA` under `src/IO/S3` and `CA/Backend` in the PR text.

**2. major, DESIGN. "An explicit branch in `classifyReadFault`" does not keep today's behaviour at the other users of the classification.**
- Evidence: `isDeterministicLocalFailure` lists `CORRUPTED_DATA` (`CasRequests.cpp:257-261`); `isStoreAnswer` is "Poco
  exception and not deterministic-local" (`:322`). A new code is therefore a store answer everywhere unless added.
  Users: `classifyWriteFailure` (`CasRequests.cpp:1167`, `:1270`, `:1284`, `:1521`: `LocalFault` becomes `Ambiguous`),
  `observer.on_failure` (`CasRequests.h:699`, `:712`), `isLocalFault` at `CasBackend.h:368`,
  `CasObjectStorageBackend.cpp:748`, `:769`, `CasRefCatalog.cpp:301`, `:666`. `emuObserveToken`, which reaches
  `emuMintToken` (`CasObjectStorageBackend.cpp:541`), runs on the write path (`:843`, `:943`).
- Consequence: a write that gets an answer without an incarnation changes from a local fault to an ambiguous write.
  The spec states no such change and has no per-status table for it.
- Side effect to state: `Exception::isErrorCodeImportant` (`src/Common/Exception.cpp:312-318`) forces an ERROR log
  line for an unlogged `CORRUPTED_DATA`. The new code loses that line.
- Proposed text: "The new code is added to `isDeterministicLocalFailure`, so `classifyReadFault`,
  `classifyWriteFailure`, `isStoreAnswer` and `isLocalFault` answer as they do today for `CORRUPTED_DATA`. The only
  predicate that changes is `isMalformedStoredRecordError`." Or, if a change is wanted, a table of the 11 sites with
  old and new answer.

**3. major, DESIGN. Step 4 changes the decode contract of about 14 enums in one sentence, and the census is deferred to plan time.**
- Evidence: `EnumWireTable::fromWord` (`CasEnumWireTable.h:64-70`) serves `ProvenanceOp`, `MetaState`, `HoldReason`,
  `CoverageClass`, `OutcomeKind`, `EntryPlacement`, `RunMarker`, `NsState`, `RefOpKind`, `RefOwnerKind`, the token
  type and dialect, `ObjectKind`, `BlobHashAlgo`. The review comment and CAS-649 concern `BlobHashAlgo` only.
- Regressions I can name:
  - Relink: `ContentAddressedMetadataStorage.cpp:2590-2601` turns only `CORRUPTED_DATA` from `decodePartManifest`
    into `MechanismFallbackAllowed` (a byte fetch). With `UNKNOWN_FORMAT_VERSION` the fetch throws. In a rolling
    upgrade an older replica that today fetches the part by bytes then fails the fetch.
  - `CasManifestReader.cpp:109` reports `ManifestInvalid` only for `CORRUPTED_DATA`: the error class of a part read
    changes. CAS-649 acceptance criterion 2 asks for a test of exactly this; the spec lists none.
  - `CasGc.cpp:7023` and `:7043` rethrow `UNKNOWN_FORMAT_VERSION` from the fold seal and from `gc/state`. If one of
    the enums occurs in those objects (`HoldReason` is a candidate; not verified), a damaged word there turns
    "undecodable `gc/state`, rebuild it" into "rebuild refuses".
  - Pins: `gtest_cas_wire_vocab.cpp:82` expects `CORRUPTED_DATA`; several headers document "unknown word is
    `CORRUPTED_DATA`".
- Asymmetry: the spec says "failing is the safe reading of both". That holds for a newer build (an upgrade cures it).
  For damage it does not: a ref log record with a damaged enum word at or after the cursor now fails every rebuild
  forever. The spec rejects "no chain-end fallback at all" for exactly this reason (Approaches considered, A1).
- Proposed text: narrow step 4 to `blobHashAlgoFromWord`, with the reason "an algorithm is admitted per pool without
  a format version change, so an unknown word under a known version was written by a newer build". Add a table of
  its callers (rebuild manifest catch, relink `:2597`, `CasManifestReader.cpp:109`, fsck `:840` and `:1731`, the
  fold) with old and new behaviour and one test per caller, as CAS-649 requires. Decide the relink row explicitly
  (keep the byte fetch, or fail the fetch) and put it in the open decisions.
- If the owner wants all enums: one table row per enum with the objects it occurs in and the catch sites reached.

**4. major, PROSE. The cause table is not the closed list its title promises.**
- Missing rows, all reaching the catch of `ownerChangesAbove` (`CasGc.cpp:6739-6822`) as `CORRUPTED_DATA` and taking the chain end today:
  - the five `fail` exits of `walkRefChain` (`CasRefProtocol.cpp:906-1036`): chain passes the replay end, log absent
    at or below the checkpoint frontier, log absent below the replay end, terminal record below the frontier,
    frontier not on the chain;
  - structure errors of a record that decodes (`validateRefChainLink`, `manifestEdgesOfTxn`);
  - a manifest that decodes but names another ref or namespace (`decodeFoldedManifest`, `CasGc.cpp:2557-2563`);
  - the `nullopt` exit "the checkpoint names no life epoch" (the table has only "life has no checkpoint").
- Missing column: why a retry cannot change the outcome. For the "absent" rows the reason is not "a retry reads the
  same bytes" (line 67-68) but: only a GC leader deletes ref logs, after it commits a newer `gc/state`, and the
  rebuild commits by a conditional replace, so an absence caused by another leader fails the commit. This also
  assumes a `GET` of an existing object never answers 404; say so.
- Why it matters: an implementer who meets a cause with no row decides it alone, which is how the current catch
  came to be.
- Proposed change: add the rows above with "chain end, commit" in both columns, add the column "stable because",
  and add a last sentence: "A cause with no row fails the round."

**18. minor, PROSE. The sibling list names 2 of about 25 sites that test `== CORRUPTED_DATA`.**
- Sites: `CasBlobInDegree.cpp:212` (`reportingRefusal`, the read is inside the `try`), `:242`, `:266`;
  `CasRefProtocol.cpp:137`; `CasFsck.cpp:561`, `:840`, `:1113`, `:1155`, `:1216`, `:1244`, `:1731`;
  `CasGcMaintenanceState.cpp:24`; `CasManifestReader.cpp:109`; `CasPool.cpp:2245`; `CasRefLedger.cpp:199`, `:1914`;
  `CasGc.cpp:5535`, `:6562`; `CasInspect.cpp:653`; `CasMigratePool.cpp:114`, `:502`; `CasTextFormat.cpp:156`;
  `ContentAddressedMetadataStorage.cpp:2597`.
- For each, step 1 changes what a store-layer failure does when the read is inside the `try`. The direction is the
  safe one (a store failure stops being read as corruption), but the anti-goal on line 37 asks for the reason next to
  every site left as is.
- Proposed change: one table, columns "site / read inside the `try` / store failure today / after step 1 / unknown
  enum word after step 4". The list above came from an untruncated grep of `CORRUPTED_DATA` under `CA/`; I verified
  the "read inside the `try`" answer only for `CasBlobInDegree.cpp:212`.

### Series A2

**5. major, PROSE with a bug behind it. Step 3 names the wrong condition.**
- Spec: "The last flush also runs for a shard with rows and no edge."
- Evidence: `flush_shard` returns early on an empty bucket (`CasGc.cpp:7298-7300`); the final loop is at `:7615`. A
  shard whose edges were all written by earlier budget flushes ends with an empty bucket and does have edges.
- Consequence of the literal reading: the rows of such a shard are never merged and are dropped silently. This is
  the leak A2 fixes, back on large pools only, where the edge budget triggers. No listed test reaches it.
- Proposed text: "The last flush runs for every shard that has parent rows, whether or not its final bucket is
  empty." Add a test with a small `rebuild_edge_budget_override`: one shard flushed early that ends with an empty
  bucket; its row of an unreferenced blob is carried, its row of a blob whose edge went into the early flush is
  dropped.

**6. minor, DESIGN. Step 1 holds the rows of every shard for the whole rebuild.**
- Evidence: step 1 reads "for each shard with `condemned_total != 0`" after the lease; the rows are consumed in the
  final loop. `previewAdoptedShard` holds one shard in memory (`CasBlobInDegree.cpp:1170-1186`); the spec multiplies
  that by the shard count for the round's duration. Rebuild memory is a non-goal (CAS-638), so the change should not
  add to it.
- Proposed text: "Read a shard's adopted run just before that shard's last flush. Peak memory: the rows of one
  shard." Cost to state: a store error on that read then fails the round after the replay, not before it.

**7. minor, DESIGN. A2's failure table depends on A1 step 1; the spec does not order them.**
- Evidence: `AdoptedRunReader::reportingRefusal` (`CasBlobInDegree.cpp:212`) converts `CORRUPTED_DATA` to `refused`
  with the read inside the `try`. Until step 1 lands, a store answer without an incarnation on the adopted run is
  "refused: rows dropped, rebuild continues", the opposite of row 2 of the failure table.
- Proposed change: state "A2 lands after A1 step 1" and name the injected error of the test "a store error fails the
  rebuild": it must be the store-layer one. With a generic S3 error the test passes whatever `reportingRefusal` does.
- Also: "absent" is in the refused list. An adopted run can be absent only after a newer `gc/state` was committed,
  so the rebuild's commit fails anyway. Failing at once with the "state moved" message is more exact than dropping
  the rows and working to a commit that cannot succeed.

**8. minor, DESIGN. Decisions A2 makes without listing them.**
- `REBUILD FORCE` on a pool with a readable `gc/state` now reads the adopted runs and keeps their rows. Open
  decision 2 mentions only the test contract. Say in the Decision paragraph that `FORCE` does not mean "distrust the
  adopted runs", and why that is safe (rows are hints; the delete conditions on line 150-152 do not use them alone).
- A `candidate` whose manifest is deleted is today never deleted. After A2 the next rounds delete it on the strength
  of the rebuilt run having no edge. The safety paragraph covers `pending` rows by the existing intent sweep; add one
  sentence that the same trust now applies to this new population.
- Time to delete after a rebuild drops from "sweep plus several rounds" to one or two rounds. Not a defect; state it
  in the docs change.
- The sweep cursors: the docs say both sweeps restart after a rebuild. The spec does not say whether that stays.

**9. result, not a finding. The safety claim "a rebuilt seal with carried rows is a valid parent" is not refuted.**
- Scenarios tried against the code, each ending in "no body deleted that a writer can still name":
  rule table under suppression for `standing`, `pending`, `candidate`, at zero and beside an edge; several flushes of
  one shard; a writer that adopts the body during the rebuild (edge in the window, row dropped by the next merge); a
  writer that republishes the body (token differs, conditional delete does not match); a copy without bytes; a life
  rebuilt at its chain end; a held life (the hold rides through and suppresses the next round); a rebuild after a
  rebuild; shards with and without rows; a deposed leader that deleted or created without committing; `condemn_round`
  against the next reader's check.
- What it rests on, and I did not re-verify: the rebuilt edge runs are exact at their cursors. This is already
  load-bearing today (intent sweep), as the spec says.
- What it does not cover: store consistency assumptions; the timing of a deposed leader's ref cleanup; every hold
  path beyond `CasGc.cpp:5163-5205`.

### Series A3

**10. minor, PROSE. "The plan must show" can be a statement of fact now.**
- Evidence: `CasGcScheduler::start` joins workers that a `requestStop` left and sets `Running`
  (`CasGcScheduler.cpp:139-158`; its comment says so). `requestStop` is a no-op on a stopped scheduler (`:192-205`).
  `gcStop` has no throwing check, so an early signal is always followed by its own `stop` under `lifecycle_mutex`
  (`ContentAddressedMetadataStorage.cpp:1142-1187`). The stop signal is `scheduler_state == Stopped`; there is no
  separate flag that could stay set.
- Proposed text: replace lines 217-219 by these three facts.

**11. minor, FACT. One "new" row already works, and two tests hang instead of failing.**
- Row "Second REBUILD waiting, then STOP": at the base commit `gcStop` signals before `gc_scheduler_mutex`
  (`ContentAddressedMetadataStorage.cpp:1153-1164`). Its test passes without the change. Mark the row "signalled /
  signalled" or drop it.
- Rows "RUN waiting, START waiting, then STOP" and "FSCK running, then STOP": without the change STOP blocks while
  the rebuild is parked in the hook, so a test that waits for `Cancelled` before releasing the hook hangs. A hung
  gtest is not a red test. Proposed text: "Each test waits with a deadline for the stop signal while the hook is
  still parked, then releases the hook." The FSCK row needs a named way to park a scan; the spec names none.
- Row "FORGET": after FORGET the scheduler is destroyed, so "the final `gc_stopped_since`" cannot be asserted. Name
  the assertion for this row.

**12. minor, PROSE. Side effects of the early signal that the docs must carry.**
- Between the early signal and the join, `gc_stopped_since` is set and `is_leader` is still 1 (`i_am_leader` is
  cleared only after the join, `CasGcScheduler.cpp:207-222`). With FSCK in front this lasts for a whole scan.
- The STOP query still waits for the scan; the round is cancelled long before the query returns.
- A waiting manual `GC RUN` is not cancelled: it runs its own round to the end after the rebuild is cancelled
  (`debugging.md:524` says STOP does not interrupt a manual run).
- FORGET now stops GC before the fence. A failed FORGET already destroys the scheduler today, so nothing new is
  lost, but the spec should say it in one line, since the review did not ask for the FORGET change.
- Proposed change: add `debugging.md:500-524` to C7.

### Series A4

**13. minor, DESIGN. The event table misses paths, and `requestStop` cannot know the reason.**
- `requestStop` is reached from STOP, FORGET (`pool->forgetDisk` callback), teardown and the destructor through
  `stop`. The reason list has no FORGET, and the function needs a reason argument.
- With A3, STOP calls `requestStop` twice. The second call returns early, so the line is logged once; say that the
  line is logged in the call that changes the state and only when a request was set.
- The loop returns at `CasGcScheduler.cpp:794` and `:823` (teardown, terminal pool) with `rebuild_request` still set.
  The test "the column returns to 0" needs the request reset there; the table says only "log line".
- A rebuild that is already running when STOP arrives is not a queued request. Add the row: "running rebuild
  cancelled: `RoundFinish` with `Cancelled`, no 'dropped' line".
- The column reference of `system.cas_gc` (docs and the column comments in `StorageSystemCasGc.cpp`) is not in C7.

### Series B

**14. major, DESIGN. B2 is a partial fix and adds a second scoping convention.**
- Evidence: `utils/cas-monitoring/alerts/cas-alerts-prometheus.yml` has pool-wide aggregates without grouping also
  at lines 136 (`CasNoGcLeader`), 145, 154, 172, 181 (`CasGcSuccessStale`), 199, 238, and the fsck rules at 268 and
  277 (`scalar(min(...))`). These are the three examples of the PR 3133 review: leader, last good GC, fsck. B2 covers
  "lines 229-367 (8 rules)" with the generation pattern only.
- Rules 301, 311 and 322 use `absent(...)`, which cannot take `by (job)`; they need the `unless` form.
- The rule files already have a convention: the header says to scope each rule to one pool by `job` (native) or
  `chi` (operator), and `alerts/tests/cas-alerts-scoped.rules.yml` tests that form for `CasGcNoFirstSuccess`. B2
  adds `max by (job)` for 8 rules next to it.
- Proposed change: pick one. Either "every rule of the native file groups by `job`; the `absent` rules are
  rewritten with `unless`; the scoped copy and its test go away", with the full rule list, or "the rule file stays
  one pool per copy, as its header says; B2 only fixes the docs examples". Give PR 3133 its own line in the table,
  with the residual cases named: two pools in one `chi`, the native endpoint without per-pool jobs, the SQL
  dashboards with one disk name on two clusters.

**15. major, DESIGN. B3's expression has no state table and fires for disks that never have statistics.**
- Evidence: `poolStatisticsView` returns nothing without a `gc_scheduler`
  (`ContentAddressedMetadataStorage.cpp:440-500`; emission in `ServerAsynchronousMetrics.cpp:396-452`). A read-only
  disk or a disk with GC disabled exports `CASDiskIsLive` and never `CASPoolStatisticsGeneration`.
- `unless` compares series, not values: a disk with `CASDiskIsLive == 0` matches too.
- The `on (...)` labels are not given. Matched per server, the rule fires for every server that shows no
  statistics. The comment of the existing rule says that happens: "The rule fires only when no server shows
  statistics: a server that keeps an older generation silences it."
- After an upgrade the figures are `NULL` until `REBUILD FORCE` (`monitoring.md:515-517`). If the generation series
  is absent in that state (not checked), `for: 1h` fires on every upgraded cluster.
- A rule named `CasPoolStatisticsMissing` already exists in both files (native line 322, operator line 310):
  `max(...CASGCIsLeader_cas) == 1 and on () absent(...CASPoolStatisticsGeneration_cas)`, `for: 30m`, severity
  `ticket`. It already requires a leader, which keeps read-only clusters silent. The spec adds
  `CASPoolStatisticsMissing`, which differs by case only, and does not mention the existing rule.
- The fixture "two disks, one without statistics" passes for this expression and for a correct one.
- Proposed change: a table "disk state / `CASDiskIsLive` / generation series / wanted tile / expression result" with
  the rows: statistics present; upgraded, not rebuilt; read-only; GC disabled; not live; server that is not the
  leader. Change the existing rule to "per disk: some server leads and no server shows statistics" instead of
  adding one, and build the tile on the same expression. Fixtures for the read-only, the not-live and the
  "leader shows statistics, follower does not" rows.
- Not checked: whether a non-leader server exports the statistics series.

**16. minor, FACT. B5 needs a decision, not a fixture.**
- `CASBlobsDeletedBytes` is a profile event without a disk label, so "group by disk" cannot be written. Proposed
  text: "panel 38 shows deleted bytes per cluster; remove it from the per-disk row".

**17. minor, PROSE. The B1 test must say how a dashboard query becomes runnable.**
- The panel SQL holds Grafana macros and variables and reads `system.cas_gc`. "Extracted from the JSON by the test"
  needs the substitution list and the way the fixture table replaces the system table. Without it the test checks a
  hand copy of the query, which passes while the dashboard stays wrong.
- The lint "no statistics column under a bare `argMax`" needs the source of the column list; name it.

### Series C

**19. major, DESIGN. C2 reverses a behaviour that a test and a docstring pin, against the reviewer's text.**
- Evidence: `tests/integration/helpers/cas_paced_body.py`, `wait_upstream_ok`: "A retry to the same key must not
  hide a failed attempt after the proxy read the entire body." `test_paced_body.py` has
  `test_successful_retry_cannot_mask_failed_put`. The PR 3174 review says "Let's watch it in CI: if it shows up as a
  flake, we can relax it".
- No flake is cited in the spec or the fact base.
- Proposed change: drop C2, or make it conditional: "only after a CI flake of this control, with its report link;
  then the pinned test and the docstring change in the same commit".

**20. minor, PROSE. PR 3122 item 1b has no spec item.**
- The review asks to explain what `system.cas_log` does not show and which metric to read instead (a slow `HEAD`
  that succeeds on the first attempt leaves no `BlobProbe` event). Proposed change: one sentence in C5, naming
  `S3HeadObjectMicroseconds`.

**21. minor, PROSE. C8 changes one of four texts and does not say what the paragraph tells the operator.**
- Same instruction at `CasPool.cpp:989`, `CasServerRoot.cpp:684` and `:691`, and a comment at
  `InterpreterSystemQuery.cpp:1150`.
- `system.cas_gc` has `gc_id` and `leader_gc_id` (`StorageSystemCasGc.cpp:63-110`). Proposed text for the paragraph:
  "the server whose `gc_id` equals `leader_gc_id` holds the lease, whatever `is_leader` shows; run the command
  there, after `SYSTEM CAS GC START` if it was stopped".

### Backlog and goals

**22. major, PROSE. Three "Closes" lines claim more than the series deliver.**
- CAS-637: A1 covers the rebuild catch. The task also lists the fsck late recheck with three answers, a lagging
  manifest `GET`, and its items D8 and D9. "Stay as notes if not covered" closes a task with open items, which is
  how a deferred finding was lost before (`RETRO.md`, rule 4).
- CAS-636: the task also says a life counted at its chain end is reported only by a WARNING. A3 and A4 do not
  change that. A count in the `ReplayOwners` row would; A2 step 5 already touches that row.
- CAS-649: acceptance criterion 2 (a read of such a manifest, with a test) has no test in the spec.
- Proposed change: "Closes" only where every acceptance criterion maps to a spec item; otherwise "Partly: <items>;
  the rest moves to <task>".

### Nits

- **N1, FACT.** Stale citations, listed at the end of section 2. Line 7 says the fact base has "file and line for
  every site named here"; `FACTS.md` was read at another commit.
- **N2, PROSE.** `TOO_DEEP_RECURSION` has two sources: JSON depth (`src/IO/ReadHelpers.cpp:1897`) and the thread's
  stack (`src/Common/checkStackSize.cpp:125`). The table row says "from decode"; the catch cannot tell them apart.
- **N3, PROSE.** Goal 5 ("never shows a value ... of another pool") is wider than B2 delivers. Scope it to the
  panels and rules the series changes.

## 4. Internal consistency

- **A2 failure table against A1 order.** Row "store error: round fails" is true only after A1 step 1 (finding 7).
- **Anti-goal "no new fallback" against A2.** "Refused run: rows dropped, rebuild continues" is a fallback. It is
  defensible (the rebuild exists to replace damaged runs) and it has its table, but the spec should say that this is
  the one fallback it adds and why failing is worse there.
- **Anti-goal "every item lists its sibling sites" against A1 and B2.** Findings 18 and 14.
- **Non-goal "no change to the fold's handling of a held namespace" against step 4.** The fold holds on both codes,
  so its behaviour stays; the hold reason text changes. One line is enough.
- **Goal 1 against the "absent" rows.** "An error it cannot attribute to the stored bytes of the life" and "record
  absent: chain end" agree only with the argument of finding 4.
- **A3 table against the code.** One row is already "signalled" (finding 11).
- **"Three pull requests: rejected, C7 depends on A".** True for C7 only. B and C1-C6 share no file with A.
- **Size.** Only A2 has a size. A1 touches the request layer, an error code, a struct of the ref protocol and, as
  written, a shared enum table; it is the largest item by review surface and has no estimate.

## 5. Scope and size

One PR with three series is acceptable **if** the changes below are taken; otherwise split A2.

- A1 and A2 change GC safety logic and need the ASan lane and an adversarial review. B and C are JSON, YAML, tests
  and docs. In one PR the dashboard fixes wait for A2's gate. That is a cost in days, not in risk.
- Cut to keep the PR reviewable: step 4 narrowed to `BlobHashAlgo` (finding 3); C2 dropped (finding 19); B3 reduced
  to changing the existing rule and one tile (finding 15); the FORGET reorder kept only if stated (finding 12).
- If A2's adversarial review returns a finding that needs design work, move A2 to its own PR. A1, A3 and A4 do not
  depend on it. C7's A2 lines move with it.
- The publish-side sites ("read each; move to the new code only where the message describes a store answer") are
  open-ended work inside A1. At the base commit they are `CasBackend.h:164`, `:193` (payload digest and size:
  local data, not a store answer) and `CasObjectStorageBackend.cpp:869` (payload source returned no reader: local).
  None describes a store answer. Proposed text: "no publish-side site moves", with these three reasons.

## 6. Testability: named tests that pass without the change

| Test | Why it passes anyway | Change to the spec |
|---|---|---|
| A1 "fsck does not report `namespaces_chain_broken` for a store-layer failure" | With a generic injected S3 error it passes at the base | Name the injection: an answer without an incarnation, from `mint` |
| A1 "one case per read kind the walk uses" | The kinds are not named | List them (`read` of a ref log, of a snapshot, of an epoch head; `HEAD` or `LIST` if the walk sends any) |
| A1 "bad bytes at the cursor still rebuild at the chain end" | A pin, by design | Say "pin" next to it |
| A2 "`pending` and `standing` rows carried" | Today the blob is reclaimed too, through the intent sweep | Assert the row in the rebuilt seal and the `ReplayOwners` count, not the reclaim |
| A2 "a store error fails the rebuild" | With a generic error it passes whatever `reportingRefusal` does | Finding 7 |
| A2 "four shards with one that has rows and no edge" | Passes with the wrong condition of step 3 | Finding 5 |
| A2 "sends no `HEAD`, no create, no delete"; "rows of a listed seal are not carried"; "a stopped rebuild leaves the adopted rows"; "two rebuilds write the same seal" | Pins | Say "pin" |
| A3 "second REBUILD waiting, then STOP" | Already signalled at the base | Finding 11 |
| A3 START and FSCK rows | Hang, not fail, at the base | Finding 11 |
| B3 "two disks, one without statistics" | Passes for the wrong expression | Finding 15 |
| B2 "two pools with different generations" | Does not reach the rules outside lines 229-367 | Finding 14 |
| A4 stateless test "reads the two columns" | Checks the schema only | Fine as a schema pin; the behaviour is in the gtests |

Tests that should fail at the base, as the spec predicts (my reading of the code; nothing was run): `CandidateRowWithoutIntentIsCarriedAndReclaimed`, the
newer-format epoch head across epochs, the store answer during the walk, the unknown hash algorithm word, the
START row of A3 (as a timeout), the A4 log lines, the B1 `NULL` fixture.

C1 has an unstated branch: the spec says the test "also settles whether the expected-answer flag survives the client
clone". If it does not survive, the fix is in the S3 client code outside `CA/`. Say what happens then: fix in this
PR with its reason, or a separate change.

## 7. Open decisions

The three listed are real.

1. **New error code or exception subclass.** Recommend the code. A type is lost when a `catch` rethrows by code
   (`Exception(e.code(), ...)`), and the copy then carries `CORRUPTED_DATA` again, which fails toward the chain end,
   the unsafe direction. A code survives. `ErrorCodes.cpp` already has three CAS codes (1037-1039), so the shared-file
   edit is one line next to them. The decision must also say which retry class the code has (finding 2).
2. **A2 store error.** Recommend "fails the rebuild": a retry cures it, and dropping the rows is the leak A2 exists
   to close.
3. **`job` as the pool label.** Real, and wider than stated: it conflicts with the scoping convention the rule files
   document today (finding 14).

Decisions the spec makes without listing them:

4. Step 4 covers every wire enum, not `BlobHashAlgo` (finding 3). With it: does relink keep the byte fetch for a
   manifest with an unknown word.
5. Store-layer class by enumerated throw sites or by conversion at `readLoop` (finding 1).
6. `REBUILD FORCE` reads and trusts the adopted condemned rows; a `candidate` without a manifest becomes deletable
   (finding 8).
7. A refused adopted run drops its rows and the rebuild continues: the one new fallback (section 4).
8. FORGET gets the early stop signal; no review asked for it (finding 12).
9. Two new columns in `system.cas_gc`, a public table (A4).
10. B3 answers "use `CASDiskIsLive` as the baseline" with a tile and a rule; severity and colour of "missing"; a new
    rule next to an existing one of the same name (finding 15).
11. C2 relaxes a control the owner asked to watch first (finding 19).
12. Closing CAS-637, CAS-636 and CAS-649 with open items; closing CAS-506 (finding 22). I did not read CAS-506,
    CAS-547 or CAS-141.
13. What happens if the C1 test is red (section 6).

## 8. What was not checked

- Exactness of the rebuilt edge runs at their cursors, on which the A2 claim rests.
- Store consistency assumptions (`GET` after `PUT`, 404 for an existing object).
- Timing of a deposed leader's ref cleanup beyond "cleanup follows its commit".
- Whether a caller-supplied decode runs inside the `readLoop` lambda (`CasOperation::stream`, read-ahead workers).
- Which wire enums occur in `gc/state` and in the fold seal.
- "Read inside the `try`" for the sites of finding 18, except `CasBlobInDegree.cpp:212`; 5 of the 11 other callers
  of `isMalformedStoredRecordError`.
- Hold to suppression in every hold path beyond `CasGc.cpp:5163-5205`.
- gtests that pin `CORRUPTED_DATA` for an unknown word, beyond `gtest_cas_wire_vocab.cpp:82`.
- Whether a non-leader server exports the pool statistics series; whether the generation series exists while the
  figures are `NULL`.
- The Prometheus dashboard JSON (B3 panel lists, B5 panel 38): taken from `FACTS2.md`. The SQL dashboards were
  checked by script for B1 and B4 only.
- The operator rule file beyond the existence of `CasPoolStatisticsMissing`.
- `health.md:144`, `garbage-collection.md:1101-1103`, the seven code comments of `ITEM2.md`.
- C1 (`gtest_s3_expected_answers.cpp:1763`), C4 (`test.py:1614`, `:1626`, `:2318`), C6 lines, the three existing
  `debugging.md` queries of PR 3122 item 1a, the "already done" items.
- Existence of the dashboard lint and of a `promtool` step in CI.
- Backlog tasks CAS-506, CAS-547, CAS-141 and the "Unchanged" list.
- The codex review (`REPORT_codex.raw` held only a run header when I looked).
- No build, test or server was run. Every claim above is from reading code at `87a4515908ab`.

## Verdict, restated

**Approve with changes.** Before the plan: rewrite A1 steps 1 and 4 and complete its cause table (findings 1-4), fix
the condition of A2 step 3 (finding 5), give B2 and B3 their full site and state tables (findings 14, 15), drop or
condition C2 (finding 19), and correct the "Closes" lines (finding 22). The A2 safety claim stands after my check and
still needs the planned adversarial review.
