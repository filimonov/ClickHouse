# CAS GC one reader: stages A0 and A implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The regular GC round reads ref logs through `walkRefChain` and the shared record check, with request
sequences, holds, events and sealed bytes unchanged.

**Architecture:** A0 pins today's behaviour: goldens of the round's intake (Tasks 1-5) and contract tests of
today's `walkRefChain` exceptions (Task 6). A adds one record check (`checkRefRecord`, Task 7), gives
`walkRefChain` result ends instead of throws, a `covered` bound and a visitor that can reject (Task 8; recovery, the
sweep and `cas-fsck` keep today's exceptions through a throwing wrapper), then walks each life of the round through
`walkRefChain` with a take-only reader, a per-key gate and a visitor that holds today's per-record code (Task 9).

**Tech stack:** C++ (`CAS/Pool/CasRefProtocol.{h,cpp}`, `CAS/Gc/CasGc.cpp`, three callers), gtest.

**Spec:** `docs/superpowers/specs/2026-12-05-cas-gc-rebuild-aligned-with-regular-round-design.md`, sections
`#why-own-reader`, `#one-reader`, `#tests`, `#stages`. Stages B, R, C, D are out of scope.

`CAS/` is `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. Line numbers were taken at `497e57f2a796`;
every site the spec cites at `35f00b97455d` in `Gc` below 5893, `Ref` and `Ref.h` is at the same line there. The base
moved to `d00f2a65dfd0` (stop checks in the slot and ref listings): `Gc` lines past about 865 sit up to ~17 lower
there; find each site by the function the plan names.

## Global constraints {#constraints}

- **No behaviour change**, including error texts of holds and logs. Every golden of Tasks 1-5 and every test of
  Task 6 stays byte for byte equal through Tasks 7-9. After Task 5 the golden file is frozen:
  `git diff --exit-code <Task 5 commit> -- src/Disks/tests/gtest_cas_gc_intake_goldens.cpp`. After Task 6 the
  baseline test bodies in `gtest_cas_ref_protocol.cpp` are frozen; Task 8 may change only the helpers at `:150-157`,
  the call at `:441`, and add tests.
- **Other callers keep their exceptions.** Recovery (`Ref:1232`), writer recovery (`Ledger:1331`), the orphan
  sweep (`Sweep:345`), `cas-fsck` and the rebuild (both through `Ref:1232`) throw the same code and text, and read
  `_ckpt` at the same points, as today.
- **No stored format change**, no new request, no new setting.
- **Worktree:** `/home/mfilimonov/workspace/ClickHouse/cas-gc-one-reader`, branch
  `work/antalya-26.8/cas-gc-one-reader` from `d00f2a65dfd0`. Never touch `cas-pr1`. No PR, no push.
- **Git:** `git add` with exact file paths, never `-A` or a directory; no rebase, no amend. Commit messages: plain
  English, point first, ending with exactly these two lines and nothing after them:
  `Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>` and
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **Gates per task**, on the committed tree, each log in its build directory, one `ninja` at a time, no `-j`:
  1. `ninja -C build unit_tests_dbms > build/ninja_t<N>.log 2>&1; echo NINJA_EXIT=$? >> build/ninja_t<N>.log`
     then `build/src/unit_tests_dbms --gtest_filter='CAS*' > build/test_cas_t<N>.log 2>&1; echo EXIT=$? >> build/test_cas_t<N>.log`.
  2. The same in `build_asan` (ASan+UBSan).
  3. Fast test, for tasks that touch non-test sources: `ninja -C build_fast -t targets all | grep -E '<touched .cpp>\.o:'`
     gives the object targets; `ninja -C build_fast <targets> > build_fast/ninja_t<N>.log 2>&1`.
  The gtest filter is exactly `CAS*`. A test log is valid only after a `NINJA_EXIT=0` of the same tree.
- **Comments** say why, not what; never name a plan, stage, spec, review or task. Allman braces.

## Review focus {#review-focus}

Inputs the spec implies that no existing test pinned, most likely to break first, and the task that pins each:

1. **Check order at a key boundary:** stop request, then planned stop, then plan bound, then slice. A stop at the
   record before the stop leaves the life unproven; the slice there proves it; an uncovered successor is
   `DiscoveryIncomplete` without a clock read. Task 4.
2. **A seal below the stop that planning never read**, leading to an epoch past `fixed_end`: today
   `DiscoveryIncomplete`, not `CORRUPTED_DATA`. Tasks 2 and 8.
3. **A life held by a missing manifest in pass 1:** pass 2 reads the record again, never commits it even if the
   manifest appeared meanwhile, and a multi-edge record leaks none of its earlier edges. Task 3.
4. **Validation precedence inside one record:** decode, link, owner transition, successor. The hold's detail text
   reaches `system.cas_log` and the server log. Tasks 2 and 7.
5. **`old_frontier` and `fixed_end` together** (the rebuild passes both): an absent key at or below the frontier
   fails even at `fixed_end`. Tasks 6 and 8.

---

### Task 0: Worktree and build directories

**Files:** none in the repository.

- [ ] **Step 1: Create the worktree** (several minutes; log it):
  `cd /home/mfilimonov/workspace/ClickHouse && nohup bash create_subtree_branch.sh cas-gc-one-reader d00f2a65dfd0 > master/tmp/cas-gc-one-reader-wt.log 2>&1`
  then `git -C cas-gc-one-reader branch -m cas-gc-one-reader work/antalya-26.8/cas-gc-one-reader`.
  Expected: `git -C cas-gc-one-reader rev-parse HEAD` prints `d00f2a65dfd0...`; `build/` is configured.
- [ ] **Step 2: Configure `build_asan` and `build_fast`** with the flags of `cas-pr1`'s directories, compiler
  `clang-21`/`clang++-21`, ccache as the script sets it:
  - `build_asan`: `-DSANITIZE=address,undefined -DCMAKE_BUILD_TYPE=None -DENABLE_TESTS=1 -DENABLE_UTILS=0 -DENABLE_RUST=OFF -DENABLE_THINLTO=OFF`
  - `build_fast`: `-DENABLE_LIBRARIES=0 -DENABLE_RUST=0 -DENABLE_TESTS=0 -DENABLE_EMBEDDED_COMPILER=OFF -DENABLE_THINLTO=0 -DENABLE_UTILS=0`
- [ ] **Step 3: Baseline gate.** Gates 1 and 2 at `d00f2a65dfd0`. Expected: `EXIT=0` in both. A red here is
  reported before Task 1 starts, never carried as "pre-existing".

### Task 1: Golden harness and the intake without holds

**Files:**
- Create: `src/Disks/tests/gtest_cas_gc_intake_goldens.cpp` (suite `CASGcIntakeGolden`)

**Interfaces:**
- Consumes: `CountingBackend::journal`/`mark` (`src/Disks/tests/cas_test_helpers.h:2141`), `publishAt`, `writeTxnAt`,
  `writeSealAt`, `writeRecoverableCkptForRawFixture`, `refCkptOf`, `fixture::admitLive`, `fixture::fixtureLife`,
  `seedFoldCursorForTest` (`:1575`), `ScopedLogCapture` (`:170`), `SharedEventLog`, `Gc::setPhaseSink`,
  `Gc::setRoundPointHookForTest`.
- Produces (file-local, used by Tasks 2-5):
  - `PoolPtr openGoldenPool(std::shared_ptr<BackendT> backend, uint64_t width)`: `PoolConfig{.pool_prefix = "p",
    .server_root_id = "test", .gc_fold_max_defer_rounds = 0, .gc_io_concurrency = width}`.
  - `std::unique_ptr<Gc> makeGoldenGc(PoolPtr, std::function<uint64_t()> mono_ms = {})`: fixed id, a constant
    `now_ms_fn`, `mono_ms` or a constant.
  - `struct GoldenRecorder { GoldenRecorder(Gc &, CountingBackend &, const Layout &, std::vector<RootNamespace> lives); std::function<void(const Gc::RoundPointSiteForTest &)> on_round_point; std::function<uint64_t()> * counted_clock; std::vector<String> round(); }`.
    `round()` runs one `runRegularRound`, asserts `acquired_lease`, returns the rendering below. `on_round_point`
    runs after the recorder's own marks.
  - `void expectGolden(const std::vector<String> & actual, const std::vector<String> & golden)`: on mismatch fails
    and prints `actual` as a C++ initializer list, one quoted line per element.

**Rendering of one round** (the golden format; lines, in this order):

```
round <report.round>
-- planning
  GET p/cas/...<key, every life id replaced by <ns>>
  HEAD|LIST|PUT create|PUT replace|DELETE|BULKDELETE <keys...>
-- walk                                   (pass 1 and pass 2; `-- pass 2` before the first pass-2 request)
  GET ...
seal <every line of the fold seal `gc/state` names, ids named, `ref_life` rows sorted>
object <key> <cityHash128 hex of the bytes>   (every object the round PUT under `gc/gen/`, by key)
metric <name>=<value>                    (ReadRefChanges row, sorted; no `*_microseconds`, no `*_takes_waited`)
report proven=<namespaces_proven>/<namespaces_in_frontier> suppressed=<0|1> unproven=<deficit note or ->
anomaly <ns> <reason>                    (report.anomalies, in order)
event <type> <status> <reason_code> <ns> <manifest_id> <ref_log_id> error_code=<n> attempts=<n> error=<text>
      life=<ns> round=<n> gen=<n> version=<object_version> stored=<n> blobs=<blob_files>:<sorted blob_hashes>
      payload=<blob_payload_bytes> inline=<inline_files>:<inline_payload_bytes>   (every populated field, `Gc:1814-1822, 3774-3776`)
polls clock=<n> stop=<n>                 (only when the test supplies counting functions)
```

- Requests: the journal between the `LoadFoldState` mark and the `ReadRefChanges` mark (the phase sink writes both,
  as `runRoundReadingRows` does at `gtest_cas_gc_read_ahead.cpp:1730`); the `AfterDiscovery` round point writes
  `-- walk`; the last pass-1 `AfterNamespaceWalk` (`Gc:4000-4002`, the hook that already names the first pass-2
  life) writes `-- pass 2`, so it precedes every pass-2 request. Width 1: in issue order.
- Ids: fixture lives have deterministic incarnations, so nothing needs normalizing for stability; for reading, each
  life's `fixture::fixtureLife(ns).incarnation` is shown as `<ns>` in keys, seal lines and events (both
  `u128ToHex` and `renderIncarnation` forms, as `normalizeIds` at `gtest_cas_gc_read_ahead.cpp:878`).
- Objects are hashed raw, before any renaming. If two identical runs differ in any line, find the field and
  normalize it in the renderer with a comment saying why; never drop the line.
- Unproven note: the text after `unproven: ` in the round's summary line (`Gc:4434-4436`), from `ScopedLogCapture`.
- Events: `NamespaceFoldHold`, `PrecommitSkip`, `ManifestActivate`, `ManifestRelease`, in emission order; enums
  by name; empty fields as `-`.

- [ ] **Step 1: Write the harness and `SeveralLivesFoldAtWidthOne`.** Width 1. Lives: `00/hot@cas@` with
  `{1,1}..{1,6}` (birth on `{1,1}`), `_ckpt` `refCkptOf(1, RefTxnId{1, 6})`; `01/empty@cas@` admitted with
  `refCkptOf(1)` and no record; `02/epochs@cas@` with `{1,1}..{1,3}`, `writeSealAt({1,4})`, `{2,1}` with
  `prev_epoch_seal {1,4}`, `{2,2}`, `_ckpt` `refCkptOf(1, RefTxnId{2, 2})`.
  Rounds: R1; append hot `{1,7},{1,8}`, R2 on the same `Gc` (memo path; `empty` and `epochs` are quiet lives); append
  hot `{1,9}`, R3 on a new `Gc`: `hot` and `epochs` resume cold through `resolveRefCursorSuccessor`, `empty` keeps
  cursor `{0,0}` and starts at `{1,1}` (`Gc:3387-3388`).
  Assertions besides the golden: every round `namespaces_proven == 3`; sealed cursors hot `{1,6}`, `{1,8}`, `{1,9}`,
  epochs `{2,2}`, empty `{0,0}`; R1 never requests hot `{1,8}`; hot's stop `{1,7}` is read once in R1.
- [ ] **Step 2: Run it at the base.** It fails and prints the rendering. Read every line against the assertions;
  paste it as the golden. A line you cannot explain is a finding to report, not to paste.
- [ ] **Step 3: `ReadAheadAcrossLivesAtWidthEight`.** The same three lives, hot with `{1,1}..{1,40}`; one round at
  width 8. Request order is not deterministic at width 8, so the two request sections become
  `count <n> <verb> <key>` lines sorted by key; the rest is as above. Assertions: no key requested twice;
  `ref_log_reads_issued == ref_log_takes`, `manifest_reads_issued == manifest_takes`.
- [ ] **Step 4: Determinism.** `--gtest_filter='CASGcIntakeGolden.*' --gtest_repeat=20` in `build` and `build_asan`.
  Repetition only catches instability; the excluded counters are excluded because they depend on worker timing
  (`CasGcReadAhead.cpp:142`), not because a run showed them unstable.
- [ ] **Step 5: Gates 1-2, commit** the test file: `Pin the GC round's ref intake requests with goldens`.

### Task 2: Goldens of new holds, the plan's bound and validation precedence

**Files:** Modify `src/Disks/tests/gtest_cas_gc_intake_goldens.cpp`.

**Interfaces:** Consumes Task 1's harness. Fixture shapes to copy: `UndecodableBodyNamesTheRecordItCouldNotRead`
(`gtest_cas_gc_hold_grammar.cpp:785`), `UnconsumedSealCrossingNamesTheAbsentPosition` (`:754`),
`AnUndecodableCheckpointHoldsOnlyItsOwnNamespace` (`:1005`), `ColdCursorWhoseLogIsGoneHoldsTheNamespace`
(`gtest_cas_gc_bounded_walk.cpp:1314`), `writeSealNaming` (`gtest_cas_gc_read_ahead.cpp:1790`), a malformed owner
transition `writeTxnAt(..., {ownerTransitionOp(std::nullopt, std::nullopt)})` (`gtest_cas_gc_undercount_repro.cpp:390`).
All width 1, goldens generated at the base as in Task 1 Step 2.

- [ ] **Step 1: `ABadRecordHoldsOnlyItsLife`.** One round, four lives, each `{1,1}` a birth publish:
  - `00/body@cas@`: `{1,2}` = `"this is not a cas_ref_log object"`, `{1,3}` published. Hold `BodyUndecodable` at
    `{1,2}`, cursor `{1,1}`.
  - `01/clean@cas@`: `{1,2}`, `{1,3}`. Cursor `{1,3}`, no hold.
  - `02/link@cas@`: `writeSealAt({1,2})`, `{2,1}` with `prev_epoch_seal {1,1}`, `{2,2}`. Hold `BodyUndecodable` at
    `{2,1}`, error text says the chain link is invalid.
  - `03/shape@cas@`: `{1,2}` with one owner transition naming neither binding, `{1,3}`. Hold `BodyUndecodable` at
    `{1,2}`.
  Also: `deletion_suppressed`; the walk section requests no key of a held life above its hold.
- [ ] **Step 2: `ValidationPrecedenceInsideOneRecord`.** R1 folds `00/max@cas@` `{1,1}`; write an ordinary record
  at `{1, UINT64_MAX - 1}` and at `{1, UINT64_MAX}` a record with a malformed owner transition (no representable
  successor either); `seedFoldCursorForTest(cursor {1, UINT64_MAX - 1})` at R1's generation and attempt. R2 on a
  new `Gc` (cold resume reads the cursor record): hold `BodyUndecodable` at `{1, UINT64_MAX}`, and the event's error
  names the owner transition, not the missing successor (`Gc:3634-3636` derives edges first). A second life
  `01/linkfirst@cas@` with a record whose backlink is wrong and whose owner transition is malformed: the error
  names the link (`Gc:3623` runs before `:3634`).
- [ ] **Step 3: `AnAbsentKeyBelowThePlannedStopHolds`.** `00/gap@cas@`: `{1,1},{1,2},{1,4},{1,5}`, `_ckpt`
  committed through `{1,5}`: hold `GapBelowWitness` at `{1,3}`, cursor `{1,2}`. `01/terminal@cas@`: `{1,1}`, a
  `RemoveNamespace` record at `{1,3}`, no `{1,2}` (the plan has no stop): hold `GapBelowWitness` at `{1,2}`.
- [ ] **Step 4: `AWitnessAboveTheStopHolds`.** `00/committed@cas@`: `{1,1}..{1,4}`, `_ckpt` committed through
  `{1,5}`: hold `GapBelowWitness` at `{1,5}`. `01/crossing@cas@`: the shape of
  `UnconsumedSealCrossingNamesTheAbsentPosition`: hold `UnconsumedSealCrossing` at `{1,2}`.
- [ ] **Step 5: `TheWalkReadsNothingPastThePlan`.** One round:
  - `00/terminal@cas@`: `{1,1},{1,2}`, `RemoveNamespace` at `{1,3}`, a publish at `{1,4}`. Proven, cursor `{1,3}`,
    the walk section never requests `{1,4}`.
  - `01/malformed@cas@`: `{1,1}`, garbage at `{1,2}` (planning ends there without a stop). Hold `BodyUndecodable`.
  - `02/backward@cas@`: `{1,1},{1,2}`, a seal at `{1,3}` naming epoch 1. The encoder refuses `next_epoch <=
    writer_epoch` (`CasRefLogFormat.cpp:254-257`), so `writeSealNaming` cannot build it: encode the seal with
    `next_epoch` 7, replace the one-byte value of `!next_epoch` with `1` (a decimal string field, no checksum,
    `CasRefLogFormat.cpp:134-142`) and PUT the bytes raw. Record in a comment what the round does (from the first
    run); if the decoder rejects the seal this case equals `01`, say so.
  - `03/sealbelow@cas@`: `{1,1},{1,2}`, `writeSealAt({1,3})`, publishes at `{1,4},{1,5}`, `{2,1}` with
    `prev_epoch_seal {1,3}`. Planning reads `{1,5}` and stops at `{1,6}`; the walk crosses at `{1,3}`. Unproven
    (`discovery_incomplete=1` in the unproven note), no hold, cursor `{1,3}`, `{2,1}` never requested.
  - `04/crossings@cas@`: 66 epochs, epoch `e` = head `{e,1}` (backlink `{e-1,2}` for `e > 1`) and seal `{e,2}`;
    planning stops at `kRefPlanMaxCrossings` (`Gc:2197`). Unproven, no hold; the first key of an epoch planning
    did not reach is never requested.
- [ ] **Step 6: `AnUndecodableCheckpointHoldsWithoutAWalk`.** R1 folds `00/bad@cas@` (`{1,1},{1,2}`) and
  `01/good@cas@`; then replace `00/bad`'s `_ckpt` with garbage and add `02/fresh@cas@` (`{1,1}`, garbage `_ckpt`).
  R2: `00/bad` holds `CheckpointUndecodable` at `{1,3}`; `02/fresh` has an anomaly and no hold; neither's `_log` is
  requested in R2.
- [ ] **Step 7: `AColdCursorThatCannotResumeHolds`.** The fixture of `ColdCursorWhoseLogIsGoneHoldsTheNamespace`,
  second round on a new `Gc`. Hold `UnconsumedSealCrossing` at cursor + 1.
- [ ] **Step 8: Determinism (`--gtest_repeat=20`), gates 1-2, commit** the test file:
  `Pin GC intake holds, the plan's bound and record validation order with goldens`.

### Task 3: Goldens of carried holds and of every missing-manifest decision

**Files:** Modify `src/Disks/tests/gtest_cas_gc_intake_goldens.cpp`.

**Interfaces:** Consumes Task 1's harness; `seedFoldCursorForTest(..., hold, generation, attempt)` seeds a carried
hold after a first real round; `HintHoleBackendOn<CountingBackend>` hides keys from LIST; fixtures to copy:
`HoldRidesARoundWhoseHintOmitsTheNamespace` (`gtest_cas_gc_hold_grammar.cpp:1183`),
`HoldClearsOnlyByFoldingThroughTheOffendingPosition` (`:1234`), `writeHoldingRecord`
(`gtest_cas_gc_read_ahead.cpp:1986`), `DeadPrecommitWithMissingBodyIsSkippedNotClampedForever`
(`gtest_cas_gc_fold.cpp:483`, `setWatermarkMinActive`), `writeDropAt` (`gtest_cas_gc_bounded_walk.cpp:215`).
Width 1.

- [ ] **Step 1: `AHoldIsRetriedCarriedAndCleared`.** `00/gap@cas@`: `{1,1},{1,2},{1,4}`, `_ckpt` committed through
  `{1,4}`. R1: hold `GapBelowWitness` at `{1,3}`, `retry_count 0`. R2: same position, `retry_count 1`. Hide `{1,4}`
  from LIST (hint hole); R3: still held, the carried hold is the witness (`Gc:3097-3098`). Write `{1,3}`; R4:
  cleared, cursor `{1,4}`, unsuppressed if nothing else holds. Every round's rendering is the golden.
- [ ] **Step 2: `ACarriedHoldRidesASliceBelowIt`.** `00/carried@cas@` `{1,1}..{1,6}`; after R1 seed cursor `{1,1}`
  with hold `{GapBelowWitness, {1,5}}`. R2 with a counted clock that the `AfterDiscovery` point moves past the
  slice: pass 1 takes `{1,2}`, pass 2 is cut; the hold rides verbatim with its carried event
  (`Gc:3852-3880`), retry fields as `Gc:3894-3896`.
- [ ] **Step 3: `AnInheritedWitnessDisappearedHold`.** Only the rebuild mints `WitnessDisappeared` (`Gc:6032`), but
  a round carries it. `00/through@cas@` `{1,1}..{1,6}`, seeded cursor `{1,2}` with hold
  `{WitnessDisappeared, {1,5}}`: the walk folds through `{1,5}` and clears it. `01/stopsbelow@cas@` `{1,1}..{1,3}`,
  seeded cursor `{1,2}` with the hold at `{1,5}`: the stop `{1,4}` has the carried hold as a same-epoch witness, so
  the round holds `GapBelowWitness` at `{1,4}`. `02/carried@cas@` `{1,1}..{1,6}`, seeded cursor `{1,1}` with hold
  `{WitnessDisappeared, {1,5}}`, in its own round on its own pool with the Step 2 clock (the deadline applies to the
  whole round, `Gc:2884, 3572-3574`, so sharing a round would also cut `00/through`): pass 1 takes `{1,2}`, pass 2
  is cut, the hold rides unchanged.
  Golden: carried reason `WitnessDisappeared`, its event (`RefLogWitnessLost`, `CORRUPTED_DATA`; `Gc:3121-3123,
  3851-3865`), retry fields, suppression.
- [ ] **Step 4: `AMissingManifestHoldsAndPassTwoNeverCommitsTheRecord`.** At width 1 pass 1 takes one record per
  life, so the hold sits at the first record. `00/held@cas@`: `{1,1}` the birth op and `publishCommittedOps` for a
  manifest that is not written, `{1,2}` published. `01/clean@cas@`: `{1,1},{1,2}`. The `AfterNamespaceWalk` point
  after `00/held`'s pass-1 walk publishes the missing manifest. Pass 2 reads `{1,1}` and its manifest again, finds
  it present, and still commits nothing: hold `ManifestBodyMissing` at `{1,1}`, cursor `{0,0}`, one hold event, no
  `ManifestActivate` for that manifest. R2 folds `{1,1},{1,2}` and clears the hold.
- [ ] **Step 5: `AMultiEdgeRecordLeaksNoEarlierEdge`.** `writeHoldingRecord` at `{1,1}` of `00/twoedges@cas@` (first
  manifest present, second absent): no delta, no `ManifestActivate`, blob `1010` at in-degree 0 after the round. A
  second life `01/tworemovals@cas@` folds two committed publishes in R1, then gets one record removing both where the
  second manifest was deleted: R2 holds `ManifestBodyMissing` with event `ReleasedManifestMissing`, `Failed`,
  `error_code` `CORRUPTED_DATA`, and no `ManifestRelease` event and no manifest delete for the first.
- [ ] **Step 5a: `AReleaseFoldsWithItsSign`.** `00/release@cas@`, no hold anywhere. R1 folds a committed publish
  of manifest `M` (blob `1010`, one inline file). R2 folds one record removing `M`. Golden of R2: the negative delta
  (blob `1010` at in-degree 0 and condemned as a candidate), the `object` lines of the artifacts R2 PUT, the
  `ManifestRelease` event with every populated field. Manifest cleanup runs after adoption in
  `DeleteRemovedPartManifests` (`Gc:1566-1578, 1608-1638`), outside the golden's request window, so a separate
  assertion over the whole round's journal requires a delete carrying `M`'s key after the `ReadRefChanges` mark.
  A wrong sign to `foldManifestEdges` changes the golden; a dropped cleanup entry (`Gc:1843`) fails the assertion.
- [ ] **Step 6: `EachMissingManifestDecision`.** One round, width 1, each life followed by one more published
  record so the golden shows whether the walk went on:
  - `00/removedprecommit@cas@`: a record removing a precommit whose manifest never existed: skipped, the walk
    continues (`Gc:3686-3687`).
  - `srv/deadprecommit`: watermark floor `{1, 10}` via `setWatermarkMinActive`; a precommit of build `{1,5}` with no
    body: `PrecommitSkip` with `WriterDead`, the floor lookup's requests in the walk section, the walk continues
    (`Gc:3696-3710`).
  - `01/liveprecommit@cas@`: the same without a floor: hold `ManifestBodyMissing`, event `PrecommitManifestPending`.
  - `02/committedremoval@cas@`: covered by Step 5's second life; not repeated.
- [ ] **Step 7: Determinism, gates 1-2, commit** the test file:
  `Pin carried GC holds and missing-manifest decisions with goldens`.

### Task 4: Goldens of the check order at a key boundary

**Files:** Modify `src/Disks/tests/gtest_cas_gc_intake_goldens.cpp`.

**Interfaces:** Consumes Task 1's harness with a counted clock and a counted stop signal (`Gc::setStopSignal`);
`setWalkRecordDecodeProbeForTest` (runs once per record the walk takes present; at width 1 counted from 1 in
pass 1); `Gc::kRefIntakeBudgetMs`. Pass 2 starts at `round mod n` (`Gc:3993-3999`); each golden shows the order,
and assertions name lives by role ("the life pass 2 walks first"), not by name.

- [ ] **Step 1: `TheSliceCutKeepsAPartialCursor`.** `00/a@cas@`, `01/b@cas@`, each `{1,1}..{1,6}`. The probe moves
  the clock past the slice at the walk's 4th decode (`{1,1}` of each in pass 1, then `{1,2}`, `{1,3}` of the first
  pass-2 life). R1: that life's cursor `{1,3}`, the other's `{1,1}`, proven 0, no delete request. R2 on the same
  `Gc`, probe removed: both `{1,6}`, proven 2.
- [ ] **Step 2: `TheSliceAtTheLastRecordStillEndsAtTheStop`.** Two lives `{1,1}..{1,4}`; the clock passes the
  slice at the decode of `{1,4}` of the first pass-2 life. That life is proven (planned stop before slice); the
  other is cut at its first pass-2 key.
- [ ] **Step 3: `AStopAtTheLastRecordLeavesTheLifeUnproven`.** `00/x@cas@` `{1,1}..{1,4}`; the probe sets the stop
  at the decode of `{1,4}`. Cursor `{1,4}`, unproven (`intake_slice_cut=1`), no delete request (stop before planned
  stop). Model: `CASGcStopRequest.AStopAtTheLastWalkSuppressesARoundWhoseFrontierIsComplete`.
- [ ] **Step 4: `AnUncoveredSuccessorIsNotASliceCut`.** The `03/sealbelow` shape of Task 2 alone; the clock passes
  the slice at the decode of the seal `{1,3}` (pass 2). Unproven as `discovery_incomplete=1`, not
  `intake_slice_cut`; no clock read for `{2,1}` (`polls` line). Variant `AStopAtAnUncoveredSuccessor`: the stop is
  set at the same decode: `intake_slice_cut=1` (stop before plan bound).
- [ ] **Step 5: `PausesRightAfterASeal`.** `00/pause@cas@`: R1 folds `{1,1},{1,2}`; append `writeSealAt({1,3})`,
  `{2,1}` (backlink `{1,3}`), `{2,2}`.
  - R2 on the same `Gc`: pass 1 takes only the seal, pass 2 resumes at `{2,1}` with the open transition. Cursor
    `{2,2}`, no hold.
  - Repeat on a fresh pool with the clock passing the slice at the seal's decode in pass 2 (put the seal second:
    R1 folds `{1,1}`; append `{1,2}`, seal `{1,3}`, ...): R2 cursor `{1,3}`; R3 on a new `Gc` resumes cold from the
    seal (`resolveRefCursorSuccessor`, `Ref:1038-1134`) and validates `{2,1}`'s backlink: cursor `{2,2}`, no hold.
- [ ] **Step 6: `AColdResumeBelowANewerSnapshot`.** Both variants of `CursorBelowTheSnapshotIsNeverRead`
  (`gtest_cas_gc_bounded_walk.cpp:1131`): the second round never requests `{1,2}` or `{1,3}` and reaches `{5,2}`.
- [ ] **Step 7: Determinism, gates 1-2, commit** the test file: `Pin the GC intake's check order with goldens`.

### Task 5: Goldens with read-ahead abandoned

**Files:** Modify `src/Disks/tests/gtest_cas_gc_intake_goldens.cpp`.

**Interfaces:** Consumes Task 1's harness at width 4 (window 16). Ref-log and checkpoint hints are decided from
the plan and from counts (`topUpLookahead`, `Gc:3185-3206`; `reads.pending()` counts untaken slots), so their
request multiset is exact. Manifest hints ahead depend on which bodies have arrived (`peekRead`, `Gc:3231`), so
manifest requests are pinned as bounds, not as a golden: every manifest of an applied record exactly once, and none
past the point where today's scanner stops: the first body that fails to decode (`Gc:3243-3248`) or the record that
changes epoch (`Gc:3250-3253`). Readiness is controlled where the scanner looks: manifest hints ahead are issued
for ref-log bodies whose futures are ready (`Gc:3247-3251`, `CasGcReadAhead.cpp:293-301`). The stop poll runs
before `topUpLookahead` (`Gc:3547, 3580`), and a backend answer precedes the ready future (`CasGcReadAhead.cpp:74`),
so neither can synchronize. Task 1 adds a test-only round point `BeforeManifestScan`, called right before
`hintManifestsAhead`; there the test waits with `waitUntilVisible` (`gtest_cas_gc_read_ahead.cpp:1466`) until every
issued ref-log future is ready. At each scan the set of ready bodies is then the issued set, which is exact. Manifest GETs are never
held: the walk takes each record's manifests before it moves on (`Gc:3682-3701, 1783`). Positive control in every
case: at least one manifest request is issued before the walk takes its record (journal order).

Each case: the golden holds the ref-log and checkpoint `count` lines, seal, objects, metrics without manifest
`reads_issued`, report and events; the assertions check the manifest bounds.

- [ ] **Step 1: `AHoldWithReadAheadOutstanding`.** `00/held@cas@` `{1,1}..{1,30}` with garbage at `{1,8}`; a
  `CountingBackend` subclass throws `Exception(CORRUPTED_DATA)` from the worker read of `{1,12}`. A transport error
  would enter the retry loop with random backoff (`CasRequests.h:644-699`, `CasRetry.cpp:11-17`) and make the
  attempt count depend on timing; a non-transport error is not reissued. Positive control: the subclass threw
  exactly once and the journal has exactly one attempt at `{1,12}`. Hold `BodyUndecodable` at `{1,8}`; the round
  does not fail (the abandoned read's error is dropped, `CasGcReadAhead.cpp:191`); no manifest of `{1,8}` or above.
- [ ] **Step 2: `ASealBelowThePlanBoundWithReadAheadOutstanding`.** The `03/sealbelow` shape with ten ordinary
  records after the seal in epoch 1: hinted keys above the seal are dropped at the crossing
  (`Gc:3798-3802`), each requested at most once, `{2,1}` never, no manifest of a record above the seal.
- [ ] **Step 3: `AStopWithReadAheadOutstanding`.** `00/long@cas@` `{1,1}..{1,60}`; the stop is set at the walk's
  10th decode. No key requested twice; cursor and unproven note pinned.
- [ ] **Step 4: Determinism (`--gtest_repeat=50` in `build` and `build_asan`), gates 1-2, commit** the test file:
  `Pin GC intake read-ahead that a hold, a crossing or a stop abandons`.
  Record this commit's id: every later task diffs the golden file against it.

### Task 6: Contract tests of today's walkRefChain exceptions

**Files:** Modify `src/Disks/tests/gtest_cas_ref_protocol.cpp` (suite `CASRefChainWalk`, the fixture and helpers
at `:61-157`).

Each test asserts the complete exception: code and the full message (`CAS ref chain of namespace 'w': ...` from
`Ref:936`, or the decoder's own message), the number of `_ckpt` GETs (`f.backend->getCount(ckptKey)`), and, with a
token, the outcome when `_ckpt` is unchanged (throw) and when it moved (`BaseMoved`).

- [ ] **Step 1: Write** `TodaysExceptionsOfTheChain`, one `SCOPED_TRACE` per shape: garbage body at `{1,2}`; broken
  link at a head `{2,1}`; `{1,3}` absent below `fixed_end {1,4}`; a walk passing `fixed_end {1,2}` over a seal;
  absent at or below `old_frontier`; terminal below `old_frontier`; `old_frontier` not on the chain; a decoder error
  of another malformed code (`UNKNOWN_FORMAT_VERSION`, as `:310`) with a moved token: rethrown, no `BaseMoved`.
- [ ] **Step 2: Write** `OldFrontierIsCheckedBeforeTheFixedEnd`: `old_frontier {1,3}` and `fixed_end {1,3}` with
  `{1,3}` absent: `CORRUPTED_DATA` "log 1-3 is absent at or below the checkpoint frontier 1-3" (`Ref:979-981`),
  not an `AbsentKey` end; with `fixed_end {1,4}` above the frontier and `{1,4}` absent the walk ends `AbsentKey`
  at `{1,4}`.
- [ ] **Step 3: Run** at the base: they pass as written. A failure means the test is wrong; fix the test.
- [ ] **Step 4: Gates 1-2, commit**: `Pin today's walkRefChain exceptions before changing it`.

### Task 7: One record check

**Files:**
- Modify: `CAS/Pool/CasRefProtocol.h:73` (after `validateRefChainLink`), `CAS/Pool/CasRefProtocol.cpp:127` and the
  walker's decode at `:988-1006`
- Modify: `CAS/Gc/CasGc.cpp:2260-2289` (`classifyPlannedRecord`), `:3234-3248` (`hintManifestsAhead`)
- Test: `src/Disks/tests/gtest_cas_ref_protocol.cpp`, suite `CASRefRecordCheck`

**Interfaces:**
- Produces, in `CasRefProtocol.h`:

```cpp
/// A stored ref-log record, decoded and placed on its chain.
struct CheckedRefRecord
{
    RefLogTxn txn;
    std::vector<RefManifestEdge> edges;             /// empty unless derived
    std::optional<RefTxnId> successor;              /// `refChainSuccessor(txn)`
    std::optional<RefEpochTransition> transition;   /// `refEpochTransitionOf(txn)`
};

/// Why a stored record cannot be placed on its chain. `error` is the caught exception, so a caller that does not hold
/// a life rethrows it unchanged.
struct RefRecordFault
{
    enum class Kind : uint8_t { Body, Link };
    Kind kind = Kind::Body;
    int code = 0;
    String message;
    std::exception_ptr error;
};

enum class RefRecordEdges : uint8_t { Skip, Derive };

std::expected<CheckedRefRecord, RefRecordFault> checkRefRecord(
    const String & bytes, const String & ns, const RefTxnId & id, RefRecordEdges edges);
std::expected<CheckedRefRecord, RefRecordFault> checkRefRecord(
    const String & bytes, const String & ns, const RefTxnId & id, RefRecordEdges edges,
    const std::optional<RefEpochTransition> & open);
```

  Order: decode (`decodeRefLogTxn(openObject(FormatId::RefLog, bytes), ns, id)`); link (second overload,
  `validateRefChainLink(open, txn)`, a `Link` fault); edges (`Derive`, `manifestEdgesOfTxn`); successor;
  transition. Decode, edges, successor and transition faults are `Body`. Only `isMalformedStoredRecordError`
  becomes a fault; every other exception propagates. This is the round's order today (`Gc:3613`, `:3623`,
  `:3634-3636`). Planning and the manifest read-ahead use the first overload: they read keys out of chain order and
  have no open transition, and a link check there would end planning early and change its probes.
- Sites: walker (`Skip`, link checked: other callers derive edges in their visitors, outside the walk's fault
  handling, as today); `classifyPlannedRecord` (`Skip`); `hintManifestsAhead` (`Derive`: today it derives edges
  before the successor, `Gc:3238-3240`).

- [ ] **Step 1: Failing tests** in `CASRefRecordCheck`, over `birthAt`/`ordinaryAt`/`terminalAt` bytes
  (`gtest_cas_ref_protocol.cpp:125-141`) and a tombstone:
  - `PropagatesAnErrorThatIsNotMalformed`: the decode probe inside `checkRefRecord`'s guarded block throws
    `MEMORY_LIMIT_EXCEEDED`, then `TIMEOUT_EXCEEDED`; each propagates with its code, no `Body` fault
    (`CasRequests.h:66`). Task 9 adds the reader's own probe and keeps this one, so this test still reaches the
    checker after the move.
  - `DerivesTheSuccessorOfEachKind`: ordinary `{1,2}` → `{1,3}`, no transition; tombstone `{1,3}` naming epoch 2 →
    `{2,1}`, transition `{seal {1,3}, next 2}`; terminal → no successor; `Derive` fills `edges` as
    `manifestEdgesOfTxn` does.
  - `AMalformedBodyIsABodyFaultWithTheDecodersException`: `"not a ref log"` → `Body`; `code` and `message` equal
    what `decodeRefLogTxn` throws for the same bytes (call it directly in the test and compare).
  - `ABrokenLinkIsALinkFaultOnlyWhenAsked`: `ordinaryAt({2,1}, RefTxnId{1,1})` with open `{seal {1,3}, next 2}` →
    `Link`; the first overload accepts the same bytes.
  - `TheOwnerTransitionIsCheckedBeforeTheSuccessor`: a malformed owner transition at `{1, UINT64_MAX}` with
    `Derive` → `Body` with `manifestEdgesOfTxn`'s message; with `Skip` → `Body` with the successor's message.
- [ ] **Step 2: Run** `--gtest_filter='CASRefRecordCheck.*'` in `build`: fails to compile.
- [ ] **Step 3: Implement** `checkRefRecord` and switch the three sites:
  - walker (`Ref:988-1006`): on a fault with `origin.ckpt_token`, `restartsOnMovedBase` must run inside a handler
    (it reads `std::current_exception`): `try { std::rethrow_exception(fault.error); } catch (const Exception & e) { if (restartsOnMovedBase(e.code(), ...)) { BaseMoved } throw; }`;
    without a token rethrow `fault.error`.
  - `classifyPlannedRecord`: `planned_record_decode_probe.run()` and the call stay inside one `try`, so a malformed
    code from the probe still ends planning; a non-malformed one still gets `while GC planning decodes the ref log ...`
    and propagates. A fault returns `{}`.
  - `hintManifestsAhead`: a fault sets `scan_stop_at`, as a malformed record does today.
- [ ] **Step 4: Run** `CASRefRecordCheck.*:CASRefChainWalk.*:CASGcIntakeGolden.*:CASDecodeErrors.*:CASGCBoundedWalk.*`.
  Expected: pass; golden file and Task 6 test bodies unchanged.
- [ ] **Step 5: Gates 1-3, commit** the four files: `Decode GC ref records through one shared check`.

### Task 8: Walker ends for a caller that holds a life

**Files:**
- Modify: `CAS/Pool/CasRefProtocol.h:757-812`, `CAS/Pool/CasRefProtocol.cpp:906-1036`, `:1287`
- Modify: `CAS/Pool/CasRefLedger.cpp:1331`, `CAS/Gc/CasOrphanManifestSweep.cpp:345`
- Test: `src/Disks/tests/gtest_cas_ref_protocol.cpp:150-157`, `:441`, new tests in `CASRefChainWalk`

**Interfaces:**
- Produces:

```cpp
struct RefChainOrigin
{
    ... fields unchanged ...
    /// Unset: every key is read. Set: a key it rejects ends the walk `OutsidePlan` without a read.
    std::function<bool(const RefTxnId &)> covered;
    /// Derive each record's manifest edges inside the record check, so a malformed owner transition is a fault of
    /// that record found before its successor.
    bool derive_edges = false;
};

enum class RefChainEnd : uint8_t { AbsentKey, Terminal, Stopped, BaseMoved, Invalid, AbsentBelowEnd, OutsidePlan, Rejected };

struct RefChainWalk
{
    ... fields unchanged ...
    std::optional<RefRecordFault> fault;   /// `Invalid` only
};

enum class RefChainStep : uint8_t { Continue, Stop, Reject };
using RefChainStepVisitor = std::function<RefChainStep(CheckedRefRecord && record, uint64_t stored_bytes)>;

RefChainWalk walkRefChain(CasOperation &, const Layout &, const NamespaceLifeId &, const RefChainOrigin &,
                          const RefChainStepVisitor &, KeyReader * reader = nullptr);

/// Today's contract: `RefChainVisitor` (bool, unchanged) stops after a record; `Invalid` rethrows the record's
/// exception and `AbsentBelowEnd` throws `CORRUPTED_DATA` with the text the walker threw before. `origin.covered`
/// must be unset and `origin.derive_edges` false.
RefChainWalk walkRefChainOrThrow(CasOperation &, const Layout &, const NamespaceLifeId &, const RefChainOrigin &,
                                 const RefChainVisitor &, KeyReader * reader = nullptr);
```

- `next_key`: the key read absent (`AbsentKey`, `AbsentBelowEnd`), the record's key (`Invalid`, `Rejected`), the
  key not read (`OutsidePlan`), as today for the others. `Rejected` does not count in `records` and keeps
  `open_transition` from before the record.
- Hints skip keys `covered` rejects: a hint starts a fetch (`CasGcKeyReader.h:14`), and the walker hints keys
  ahead (`Ref:958`), so an unfiltered hint would read a key outside the plan. Test in Task 8:
  `CoveredFiltersHintsAtWidthFour` with a non-zero-window reader: no request for a key `covered` rejects.
- Walker per key, in this order: hints (filtered as above); `id == fixed_end` → no read, then today's absent handling, whose
  `old_frontier` test comes first (`Ref:979-981`); else `covered` rejects → `OutsidePlan`; else `fixed_end < id` →
  today's failure. "Passed `fixed_end`" moves after `covered`: a round can cross a seal planning never read into an
  epoch past its stop, which is a key outside its plan, not corruption.
- Absent below `fixed_end`: with a token, `base_moved()` first exactly as `fail` does (`BaseMoved`); otherwise
  `AbsentBelowEnd`.
- Fault: the `BaseMoved` check of Task 7; otherwise `Invalid` with `fault`.
- Visit: `Reject` → `Rejected`, no `_ckpt` read; otherwise as today (a `Stop` on a terminal record is `Terminal`).
- Callers: `Ref:1287`, `Ledger:1331`, `Sweep:345` and the test helpers at `gtest_cas_ref_protocol.cpp:156`, `:441`
  call `walkRefChainOrThrow`; their visitors stay bool.

- [ ] **Step 1: Failing tests** in `CASRefChainWalk` (a `walkRaw` helper calls `walkRefChain` with a step visitor):
  - `AnUndecodableRecordEndsTheWalkInvalid`: garbage at `{1,2}`, no token → `Invalid`, `next_key {1,2}`,
    `records == 1`, `fault->kind == Body`; with a moved token → `BaseMoved`.
  - `ABrokenLinkEndsTheWalkInvalid`: head `{2,1}` naming the wrong seal → `Invalid`, `fault->kind == Link`.
  - `AMalformedOwnerTransitionIsInvalidOnlyWhenEdgesAreDerived`: `derive_edges` → `Invalid` at the record; without
    it the visitor sees the record.
  - `AnAbsentKeyBelowTheFixedEndIsReturned`: `fixed_end {1,4}`, `{1,3}` absent → `AbsentBelowEnd`, `next_key {1,3}`.
  - `AKeyOutsideCoveredIsNotRead`: `covered` rejects `{1,3}` → `OutsidePlan`, `next_key {1,3}`, no GET of `{1,3}`.
  - `TheFixedEndIsTestedBeforeCovered`: `fixed_end {1,3}`, `covered` rejects `{1,3}` → `AbsentKey` at `{1,3}`.
  - `TheOldFrontierStillWinsAtTheFixedEnd`: Task 6's overlap through `walkRaw` with `covered` set: still throws.
  - `CoveredIsTestedBeforeThePassedFixedEnd`: `fixed_end {1,4}`, tombstone at `{1,2}` naming epoch 2, `{2,1}`
    present; `covered` rejects epoch 2 → `OutsidePlan` at `{2,1}`.
  - `AVisitorCanRejectARecord`: reject at the tombstone `{1,2}` → `Rejected`, `next_key {1,2}`, `records == 1`,
    `open_transition` unset; reject at a terminal record → `Rejected`, and with a token no `_ckpt` re-read.
- [ ] **Step 2: Run** `CASRefChainWalk.*` in `build`: fails to compile.
- [ ] **Step 3: Implement** the walker changes and `walkRefChainOrThrow`; migrate the five call sites; update the
  `walkRefChain` header comment (`Ref.h:796-812`) to the new ends and move today's contract to the wrapper.
- [ ] **Step 4: Run** the suites that guard the other callers, unchanged (Task 6's tests among them):
  `CASRefChainWalk.*:CASRefProtocol.*:CASRefCursorSuccessor.*:CASRecoveryGrounding.*:CASRecoveryStreaming.*:CASRefRecoveryCasWalk.*:CASRefWriter*:CASOrphanManifestSweep.*:CASOrphanSweepRequests.*:CASSweepDeletionPremise.*:CASFsck*:CASGCRebuild*:CASRebuildCondemnNothing*:CASGcIntakeGolden.*`.
- [ ] **Step 5: Gates 1-3, commit** the five source files and the test file:
  `Let walkRefChain end at a bad record or a key outside a plan without throwing`.

### Task 9: The round reads through walkRefChain

**Files:**
- Modify: `CAS/Gc/CasGc.cpp:2291-2311` (beside `RetainedRefBodiesReader`), `:3519-3808` (`walkNamespace`)

**Interfaces:**
- Consumes: Task 8's `walkRefChain`, `RefChainStep`, `RefChainEnd`, `RefRecordFault::Kind`, `CheckedRefRecord`.
- Produces, in the anonymous namespace of `CasGc.cpp`: `class TakeOnlyKeyReader final : public KeyReader`, built
  from `std::function<std::optional<Object>(const String & key)>`; `hint`/`discard` do nothing, `pending()` and
  `window()` return 0, so the walk issues no hints and the round keeps its own read-ahead.

`walkNamespace(s, take_limit, sliced)` keeps its signature and callers. Its body:

- **No key, no walk.** When `s.expected` is unset (a quarantined `_ckpt`, `Gc:3364-3382`; a cold resume that held
  or ended terminal, `Gc:3425-3438`; a finished life in pass 2): no gate, no stop or clock poll, no walk; only the
  tail below. Today's `while (s.expected && ...)` (`Gc:3527`) skips the same way.
- **Gate** `RefChainStep gate(const RefTxnId & next)`, the old loop head in its order: `take_limit` reached →
  `Stop`; `stopRequested()` → `Stop`; `s.plan.isStop(next) || !s.plan.covers(next)` → `Continue` (the walk ends
  there without a read, so no clock poll); `sliced`: `mono_ms_fn()` at or past `intake_deadline_ms` → `Stop`, else
  `logProgress`. Called once for `*s.expected` before the walk (a `Stop` skips the walk) and by the visitor for the
  successor of each applied non-terminal record.
- **Reader take** for key `k` (always the key of `*s.expected`): `topUpLookahead(s, ...)` as today, retained body
  else `reads.takeRead(k, ReadFamily::RefLog)`, `++takes`, pop the lookahead front; absent →
  `++intake_absent_probes`; present → `ledger.open(ns, id)` (an undecodable record still opens its ledger entry, so
  later ordinals do not move), remember `k` as being decoded, `walk_record_decode_probe.run()`.
- **Origin**: `first_key = *s.expected`, `open_transition = s.open_transition`, no token,
  `confirm_base_after_end = false`, `fixed_end = s.plan.stop`, `derive_edges = true`,
  `covered = [&s](const RefTxnId & id) { return s.plan.isStop(id) || s.plan.covers(id); }`.
- **Visitor** (`CheckedRefRecord && record`): forgets the key being decoded, then runs today's `:3650-3804` on
  `record.edges`, `record.successor`, `record.transition`: hints, manifest folds, skips and the barrier (`fired`
  set, `s.expected` kept, `Reject`), merge, cursor advance, terminal end, crossing bookkeeping,
  `s.expected = successor`, then `return gate(successor)`.
- **Errors**: a `catch (Exception &)` around `walkRefChain` adds
  `while the GC walk folds the ref log `{}` of namespace `{}`` only while a key is being decoded, then rethrows.
- **Ends**:

| End | Round action (today's code it replaces) |
|---|---|
| `AbsentKey` with `s.plan.isStop(next_key)` | `s.expected = next_key`; `endAtStop(s)` (`:3531-3535`) |
| `AbsentKey` otherwise, `AbsentBelowEnd` | `hold(GapBelowWitness, "ref intake: probed present, read absent -- ...")` at `next_key` (`:3572-3582`) |
| `OutsidePlan` | `DiscoveryIncomplete` branch at `next_key` (`:3537-3551`) |
| `Invalid` | `hold(BodyUndecodable)` at `next_key`; reason `ref intake: chain link invalid -- namespace held below it` for `Link`, `ref log body invalid: namespace held below it` for `Body`; detail `log <key>: <fault.message>` (`:3599-3648`) |
| `Rejected`, `Terminal`, `Stopped` | nothing: the visitor and the gate left the state as the old loop did |
| `BaseMoved` | impossible without a token: `chassert` |

  Tail, always: `reads.closeApply()` and `dropLookahead(s)` (`:3806-3807`).
- Remove the inline decode and checks (`:3589-3648`); keep the comment at `:3593-3596` beside the visitor.

- [ ] **Step 1: Confirm the baseline**: at Task 8's head, `CASGcIntakeGolden.*` and Task 6's tests pass.
- [ ] **Step 2: Implement** as above.
- [ ] **Step 3: Run** `CASGcIntakeGolden.*` with `--gtest_repeat=20`, then
  `CASGCBoundedWalk.*:CASGCLog.*:CASRefIntake.*:CASGCArithmeticIntake.*:CASGCHoldGrammar*:CASGCFrontierGate*:CASGCReadAhead.*:CASGCRound.*:CASGc.*:CASGCFold.*:CASDecodeErrors.*:CASGcStopRequest.*:CASGCUndercount.*`.
  Expected: all pass; `git diff --exit-code <Task 5 commit> -- src/Disks/tests/gtest_cas_gc_intake_goldens.cpp`.
- [ ] **Step 4: Gates 1-3** (full `CAS*` in `build` and `build_asan`).
- [ ] **Step 5: Commit** `CAS/Gc/CasGc.cpp`: `Read the GC round's ref logs through walkRefChain`.

## Where the spec and the code differ {#spec-vs-code}

- **The shared check in planning has no link check.** The spec has one function that checks the link and replaces
  the decodes at `Gc:2267`, `:3238`. Those sites read keys out of chain order and have no open transition; a link
  check there changes planning's probes. Task 7 gives the check an overload without the link.
- **The round's owner-transition check belongs in the record check**, before the successor (`Gc:3634-3636`); the
  spec puts it in the visitor, which runs after the walker derived the successor and would change the hold's detail
  text. Task 7 derives edges on request; the walker's other callers keep deriving them in their visitors.
- **The rejecting visitor is for the missing-manifest barrier**, which keeps `s.expected` so pass 2 walks the life
  again (`Gc:3755-3761`). The spec names the malformed owner transition there instead.
- **The adapter needs a per-key gate.** The spec's bool visitor cannot express "stop before the next key unless the
  walk ends there without a read"; the order is observable (Review focus 1).
- **`covered` comes before the "passed `fixed_end`" test**, and the `old_frontier` test still comes before the
  `fixed_end` end (Review focus 2 and 5).
- **`restartsOnMovedBase` reads `std::current_exception`**; a fault held as a value is rethrown and caught to call
  it (Task 7).
- **A0 at width 1 does not exercise read-ahead** (`GcReadAhead::window` is 0). Tasks 1 and 5 run at width 8 and 4;
  request order there is not deterministic, so they pin multisets and bounds.

## Accepted difference {#accepted}

- The walk-decode test probe now runs before the walker's decode, so an exception of a malformed-record code thrown
  by the probe propagates instead of holding. Production cannot observe this: `DecodeProbe` starts unarmed (`Gc:347`) and
  returns at once while unarmed (`Gc:335-336`), and every call of `setWalkRecordDecodeProbeForTest` is
  under `src/Disks/tests`; none of them throws a malformed-record code.

## Estimates {#estimates}

| Task | Days |
|---|---|
| 0 Worktree, three build directories, baseline | 0.5 |
| 1 Harness, lives without holds, width 8 | 1.5 |
| 2 New holds, plan bound, validation precedence | 1.5 |
| 3 Carried holds, missing-manifest decisions | 1.5 |
| 4 Check order at a key boundary, pauses after a seal, cold resumes | 1.5 |
| 5 Read-ahead abandoned | 1 |
| 6 `walkRefChain` exception contract | 0.5 |
| 7 One record check | 1 |
| 8 Walker ends, `covered`, rejecting visitor, throwing wrapper | 2 |
| 9 The round reads through the walker | 3 |
| Total | 14 |
