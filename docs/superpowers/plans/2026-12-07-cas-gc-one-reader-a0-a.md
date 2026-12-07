# CAS GC one reader: stages A0 and A implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The regular GC round reads ref logs through `walkRefChain` and the shared record check, with request
sequences, holds and sealed bytes unchanged.

**Architecture:** A0 pins today's intake with request-sequence goldens. A adds one record check
(`checkRefRecord`), gives `walkRefChain` result ends instead of throws (`Invalid`, `AbsentBelowEnd`,
`OutsidePlan`, `Rejected`), a `covered` bound and a visitor that can reject; recovery, the sweep and `cas-fsck` go
through a throwing wrapper with today's exceptions. The round then walks each life through `walkRefChain` with a
take-only reader, a per-key gate and a visitor that holds today's per-record code.

**Tech stack:** C++ (`CAS/Pool/CasRefProtocol.{h,cpp}`, `CAS/Gc/CasGc.cpp`, three callers), gtest.

**Spec:** `docs/superpowers/specs/2026-12-05-cas-gc-rebuild-aligned-with-regular-round-design.md`, sections
`#why-own-reader`, `#one-reader`, `#tests`, `#stages`. Stages B, R, C, D are out of scope.

`CAS/` is `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. Line numbers are at `497e57f2a796`;
every site the spec cites at `35f00b97455d` in `Gc` below 5893, `Ref` and `Ref.h` is at the same line there.

## Global constraints {#constraints}

- **No behaviour change.** Every golden of Tasks 1-3 stays byte for byte equal through Tasks 4-6. The golden file
  is not edited after Task 3: `git diff --exit-code <Task 3 commit> -- src/Disks/tests/gtest_cas_gc_intake_goldens.cpp`.
- **Other callers keep their exceptions.** Recovery (`Ref:1232`), writer recovery (`Ledger:1331`), the orphan
  sweep (`Sweep:345`), `cas-fsck` and the rebuild (both through `Ref:1232`) throw the same code and text as today.
- **No stored format change**, no new request, no new setting.
- **Worktree:** `/home/mfilimonov/workspace/ClickHouse/cas-gc-one-reader`, branch
  `work/antalya-26.8/cas-gc-one-reader` from `497e57f2a796`. Never touch `cas-pr1`. No PR, no push.
- **Git:** `git add` with exact file paths, never `-A` or a directory; no rebase, no amend. Commit messages: plain
  English, point first, ending with exactly these two lines and nothing after them:
  `Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>` and
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **Gates per task**, on the committed tree, each log in its build directory, one `ninja` at a time, no `-j`:
  1. `ninja -C build unit_tests_dbms > build/ninja_t<N>.log 2>&1; echo NINJA_EXIT=$? >> build/ninja_t<N>.log`
     then `build/src/unit_tests_dbms --gtest_filter='CAS*' > build/test_cas_t<N>.log 2>&1; echo EXIT=$? >> build/test_cas_t<N>.log`.
  2. The same in `build_asan` (ASan+UBSan).
  3. Fast test: `ninja -C build_fast -t targets all | grep -E '<touched .cpp>\.o:'` gives the object targets;
     `ninja -C build_fast <targets> > build_fast/ninja_t<N>.log 2>&1`.
  The gtest filter is exactly `CAS*`. A test log is valid only after a `NINJA_EXIT=0` of the same tree.
- **Comments** say why, not what; never name a plan, stage, spec, review or task. Allman braces.

## Review focus {#review-focus}

Inputs the spec implies and no existing test pins, most likely to break first:

1. **The stop request or the slice ends exactly at the record before the planned stop.** Today the stop request is
   checked before the planned stop, and the planned stop before the slice: the first leaves the life unproven, the
   second proves it. Pinned in Task 3 (`AStopRequestAtTheLastRecordLeavesTheLifeUnproven`,
   `TheSliceEndingAtTheLastRecordStillEndsAtTheStop`).
2. **A seal below the stop that planning never read leads to an epoch planning never reached.** Today this is
   `DiscoveryIncomplete`; a walker that tests "passed `fixed_end`" before `covered` would throw `CORRUPTED_DATA`
   and fail the round. Pinned in Task 2 (`TheWalkReadsNothingPastThePlan`, life `03/sealbelow@cas@`) and Task 5
   (`CoveredIsTestedBeforeThePassedFixedEnd`).
3. **A life held by a missing manifest in pass 1 is walked again in pass 2**, re-reading its record and manifests.
   A rejecting visitor that clears the expected key would drop that re-read. Pinned in Task 2
   (`AMissingManifestHoldsAndPassTwoReadsTheRecordAgain`).
4. **An error other than a malformed record while the walk decodes** must still fail the round and name the key.
   Pinned by `CASDecodeErrors.ATimeoutWhileTheWalkDecodesARecordFailsTheRound`; Task 6 keeps it green.
5. **Recovery, the sweep and `cas-fsck` over an undecodable record or a gap below `fixed_end`** throw today's
   code and text. Pinned in Task 5 (`TheThrowingWalkKeepsTodaysExceptions`).

---

### Task 0: Worktree and build directories

**Files:** none in the repository.

- [ ] **Step 1: Create the worktree** (several minutes; log it):
  `cd /home/mfilimonov/workspace/ClickHouse && nohup bash create_subtree_branch.sh cas-gc-one-reader 497e57f2a796 > master/tmp/cas-gc-one-reader-wt.log 2>&1`
  then `git -C cas-gc-one-reader branch -m cas-gc-one-reader work/antalya-26.8/cas-gc-one-reader`.
  Expected: `git -C cas-gc-one-reader rev-parse HEAD` prints `497e57f2a796...`; `build/` is configured.
- [ ] **Step 2: Configure `build_asan` and `build_fast`** with the flags of `cas-pr1`'s directories, compiler
  `clang-21`/`clang++-21`, ccache as the script sets it:
  - `build_asan`: `-DSANITIZE=address,undefined -DCMAKE_BUILD_TYPE=None -DENABLE_TESTS=1 -DENABLE_UTILS=0 -DENABLE_RUST=OFF -DENABLE_THINLTO=OFF`
  - `build_fast`: `-DENABLE_LIBRARIES=0 -DENABLE_RUST=0 -DENABLE_TESTS=0 -DENABLE_EMBEDDED_COMPILER=OFF -DENABLE_THINLTO=0 -DENABLE_UTILS=0`
- [ ] **Step 3: Baseline gate.** Run gates 1 and 2 at `497e57f2a796`. Expected: `EXIT=0` in both. A red here is
  reported before Task 1 starts, never carried as "pre-existing".

### Task 1: Golden harness and the intake without holds

**Files:**
- Create: `src/Disks/tests/gtest_cas_gc_intake_goldens.cpp` (suite `CASGcIntakeGolden`)

**Interfaces:**
- Consumes: `CountingBackend::journal`/`mark` (`src/Disks/tests/cas_test_helpers.h:2141`), `publishAt`, `writeTxnAt`,
  `writeSealAt`, `writeRecoverableCkptForRawFixture`, `refCkptOf`, `fixture::admitLive`, `fixture::fixtureLife`,
  `SharedEventLog`, `Gc::setPhaseSink`, `Gc::setRoundPointHookForTest`, `Gc::RoundPointForTest::AfterDiscovery`.
- Produces (file-local, used by Tasks 2-3):
  - `PoolPtr openGoldenPool(std::shared_ptr<BackendT> backend, uint64_t width)`: `PoolConfig{.pool_prefix = "p",
    .server_root_id = "test", .gc_fold_max_defer_rounds = 0, .gc_io_concurrency = width}`.
  - `struct GoldenRecorder { GoldenRecorder(Gc &, CountingBackend &, const Layout &, std::vector<RootNamespace> lives, std::function<void()> after_discovery = {}); std::vector<String> round(); }`.
    `round()` runs one `runRegularRound`, returns the rendering below and asserts `acquired_lease`.
  - `void expectGolden(const std::vector<String> & actual, const std::vector<String> & golden)`: on mismatch fails
    and prints `actual` as a C++ initializer list, one quoted line per element.

**Rendering of one round** (the golden format; lines, in this order):

```
round <report.round>
-- planning
  GET p/cas/...<key with every life id replaced by <ns>>
  HEAD|LIST|PUT create|PUT replace|DELETE|BULKDELETE <keys...>
-- walk
  GET ...
life <the seal's ref_life JSON row, ids named, rows sorted>
metric <name>=<value>              (ReadRefChanges row, sorted, names ending in `_microseconds` dropped)
report proven=<namespaces_proven>/<namespaces_in_frontier> suppressed=<0|1>
anomaly <ns> <reason>              (report.anomalies, in order)
event <type> <status> <reason_code> <ns> <ref_log_id> attempts=<n> error=<text>
```

- Requests: the journal between the `LoadFoldState` mark and the `ReadRefChanges` mark (both written by the phase
  sink as in `runRoundReadingRows`, `gtest_cas_gc_read_ahead.cpp:1730`); the `AfterDiscovery` round point writes
  the `-- walk` mark, then calls `after_discovery`. Width 1 only: in issue order.
- Ids: each life's `fixture::fixtureLife(ns).incarnation`, in every rendering the keys and events use (check the
  first output: both `u128ToHex` and `renderIncarnation` forms), replaced by `<ns>`, as `normalizeIds` does at
  `gtest_cas_gc_read_ahead.cpp:878`.
- Seal: the fold seal `gc/state` names (`decodeGcState`, `foldSealKey(snap_generation, snap_attempt)`), lines
  containing `"kind":"ref_life"`.
- Events: only `NamespaceFoldHold` and `PrecommitSkip`, in emission order; enum values by name.

- [ ] **Step 1: Write the harness and `SeveralLivesFoldAtWidthOne`.** Width 1. Lives: `00/hot@cas@` with
  `{1,1}..{1,6}` (birth on `{1,1}`), `_ckpt` `refCkptOf(1, RefTxnId{1, 6})`; `01/empty@cas@` admitted with
  `refCkptOf(1)` and no record; `02/epochs@cas@` with `{1,1}..{1,3}`, `writeSealAt({1,4})`, `{2,1}` with
  `prev_epoch_seal {1,4}`, `{2,2}`, `_ckpt` `refCkptOf(1, RefTxnId{2, 2})`.
  Rounds: R1 on `Gc gc`; append hot `{1,7},{1,8}`, R2 on `gc` (memo path; empty and epochs are quiet lives); append
  hot `{1,9}`, R3 on a new `Gc` (every life resumes cold through `resolveRefCursorSuccessor`).
  Assertions besides the golden: every round `namespaces_proven == 3`; sealed cursors hot `{1,6}`, `{1,8}`, `{1,9}`,
  epochs `{2,2}`, empty `{0,0}`; R1 never requests hot `{1,8}`; hot's stop `{1,7}` is read once in R1.
- [ ] **Step 2: Run it at the base.** It fails and prints the actual rendering. Read every line against the
  assertions; paste it as the golden. A line you cannot explain is a finding to report, not to paste.
- [ ] **Step 3: `ReadAheadAcrossLivesAtWidthEight`.** The same three lives, hot with `{1,1}..{1,40}`; one round at
  width 8. The request order is not deterministic there, so this golden replaces the two request sections with
  `count <n> <verb> <key>` lines sorted by key, and keeps the other lines. Assertions: no key requested twice;
  `ref_log_reads_issued == ref_log_takes` and `manifest_reads_issued == manifest_takes` in the intake row.
- [ ] **Step 4: Determinism.** `--gtest_filter='CASGcIntakeGolden.*' --gtest_repeat=5` in `build` and `build_asan`.
  Expected: all pass.
- [ ] **Step 5: Gates 1-2, then commit** `src/Disks/tests/gtest_cas_gc_intake_goldens.cpp`:
  `Pin the GC round's ref intake requests with goldens`.

### Task 2: Goldens of holds and of the plan's bound

**Files:** Modify `src/Disks/tests/gtest_cas_gc_intake_goldens.cpp`.

**Interfaces:** Consumes Task 1's harness. Fixture shapes to copy: `UndecodableBodyNamesTheRecordItCouldNotRead`
(`gtest_cas_gc_hold_grammar.cpp:785`), `UnconsumedSealCrossingNamesTheAbsentPosition` (`:754`),
`AnUndecodableCheckpointHoldsOnlyItsOwnNamespace` (`:1005`), `ColdCursorWhoseLogIsGoneHoldsTheNamespace`
(`gtest_cas_gc_bounded_walk.cpp:1314`), `writeSealNaming` (`gtest_cas_gc_read_ahead.cpp:1790`), the malformed
owner transition `writeTxnAt(..., {ownerTransitionOp(std::nullopt, std::nullopt)})`
(`gtest_cas_gc_undercount_repro.cpp:390`).

All width 1, each with its golden generated at the base as in Task 1 Step 2. `WitnessDisappeared` is not here: only
the rebuild seals it (`Gc:6032`).

- [ ] **Step 1: `ABadRecordHoldsOnlyItsLife`.** One round, four lives, each `{1,1}` a birth publish:
  - `00/body@cas@`: `{1,2}` = `"this is not a cas_ref_log object"`, `{1,3}` published. Hold `BodyUndecodable` at
    `{1,2}`, cursor `{1,1}`.
  - `01/clean@cas@`: `{1,2}`, `{1,3}`. Cursor `{1,3}`, no hold.
  - `02/link@cas@`: `writeSealAt({1,2})`, `{2,1}` with `prev_epoch_seal {1,1}`, `{2,2}`. Hold `BodyUndecodable` at
    `{2,1}`.
  - `03/shape@cas@`: `{1,2}` with one owner transition naming neither binding, `{1,3}`. Hold `BodyUndecodable` at
    `{1,2}`.
  Also: `deletion_suppressed`; the walk section requests no key of a held life above its hold.
- [ ] **Step 2: `AnAbsentKeyBelowThePlannedStopHolds`.** `00/gap@cas@`: `{1,1},{1,2},{1,4},{1,5}`, `_ckpt`
  committed through `{1,5}`: hold `GapBelowWitness` at `{1,3}`, cursor `{1,2}`. `01/terminal@cas@`: `{1,1}`, a
  `RemoveNamespace` record at `{1,3}`, no `{1,2}` (the plan has no stop): hold `GapBelowWitness` at `{1,2}`.
- [ ] **Step 3: `AWitnessAboveTheStopHolds`.** `00/committed@cas@`: `{1,1}..{1,4}`, `_ckpt` committed through
  `{1,5}`: hold `GapBelowWitness` at `{1,5}`. `01/crossing@cas@`: the shape of
  `UnconsumedSealCrossingNamesTheAbsentPosition`: hold `UnconsumedSealCrossing` at `{1,2}`.
- [ ] **Step 4: `TheWalkReadsNothingPastThePlan`.** One round:
  - `00/terminal@cas@`: `{1,1},{1,2}`, `RemoveNamespace` at `{1,3}`, a publish at `{1,4}`. Proven, cursor `{1,3}`,
    the walk section never requests `{1,4}`.
  - `01/malformed@cas@`: `{1,1}`, garbage at `{1,2}` (planning ends there without a stop). Hold `BodyUndecodable`
    at `{1,2}`.
  - `02/backward@cas@`: `{1,1},{1,2}`, `writeSealNaming({1,3}, 1)`. Record in a comment what the round does (hold
    and position from the first run); if the decoder rejects the seal this case equals `01`, say so.
  - `03/sealbelow@cas@`: `{1,1},{1,2}`, `writeSealAt({1,3})`, publishes at `{1,4},{1,5}`, `{2,1}` with
    `prev_epoch_seal {1,3}`. Planning reads `{1,5}` and stops at `{1,6}`; the walk crosses at `{1,3}`. Unproven,
    no hold, cursor `{1,3}`, `{2,1}` never requested.
  - `04/crossings@cas@`: 66 epochs, epoch `e` = head `{e,1}` (backlink `{e-1,2}` for `e > 1`) and seal `{e,2}`;
    planning stops at its crossing limit (`kRefPlanMaxCrossings`, `Gc:2197`). Unproven, no hold; the first key of
    an epoch planning did not reach is never requested.
- [ ] **Step 5: `AMissingManifestHoldsAndPassTwoReadsTheRecordAgain`.** `00/held@cas@`: `{1,1}` the birth op and
  `publishCommittedOps` for a manifest that is not written (as `publishRecordWithoutManifest`,
  `gtest_cas_gc_read_ahead.cpp:2003`), `{1,2}` published. At width 1 pass 1 takes one record per life, so the
  hold must be at the first. `01/clean@cas@`: `{1,1},{1,2}`. Hold
  `ManifestBodyMissing` at `{1,1}`, cursor `{0,0}`; the walk section requests `{1,1}`'s manifest twice (pass 1 and
  pass 2); one hold event.
- [ ] **Step 6: `AnUndecodableCheckpointHoldsWithoutAWalk`.** R1 folds `00/bad@cas@` (`{1,1},{1,2}`) and
  `01/good@cas@`; then replace `00/bad`'s `_ckpt` with garbage and add `02/fresh@cas@` (`{1,1}`, garbage `_ckpt`).
  R2: `00/bad` holds `CheckpointUndecodable` at `{1,3}`; `02/fresh` has an anomaly and no hold; no `_log` of either
  is requested in R2.
- [ ] **Step 7: `AColdCursorThatCannotResumeHolds`.** The fixture of `ColdCursorWhoseLogIsGoneHoldsTheNamespace`,
  second round on a new `Gc`. Hold `UnconsumedSealCrossing` at cursor + 1.
- [ ] **Step 8: Determinism, gates 1-2, commit** the test file: `Pin GC intake holds and the plan's bound with goldens`.

### Task 3: Goldens of the slice and the stop request

**Files:** Modify `src/Disks/tests/gtest_cas_gc_intake_goldens.cpp`.

**Interfaces:** Consumes Task 1's harness; `Gc(store, id, {}, mono_ms_fn)`, `Gc::kRefIntakeBudgetMs`,
`setWalkRecordDecodeProbeForTest`, `Gc::setStopSignal`. The probe runs once per record the walk takes present, at
width 1 counted from 1 in pass 1.

- [ ] **Step 1: `TheSliceCutKeepsAPartialCursor`.** Width 1, `00/a@cas@` and `01/b@cas@`, each `{1,1}..{1,6}`.
  Clock: an atomic starting at `1'000'000`; the probe adds `kRefIntakeBudgetMs` at the walk's 4th decode: `{1,1}`
  of each life in pass 1, then `{1,2}` and `{1,3}` of the life pass 2 walks first (`round mod n` picks it; the
  golden shows which). R1: that life's cursor `{1,3}`, the other's `{1,1}`, `namespaces_proven == 0`, no delete
  request. R2 on the same `Gc` (probe removed): both cursors `{1,6}`, proven 2.
- [ ] **Step 2: `TheSliceEndingAtTheLastRecordStillEndsAtTheStop`.** `00/x@cas@` and `01/y@cas@`, each
  `{1,1}..{1,4}`; the probe steps the clock at the decode of `{1,4}` of the life pass 2 walks first. That life is
  proven with cursor `{1,4}`: the planned stop is tested before the slice. The other is cut at its first pass-2 key.
- [ ] **Step 3: `AStopRequestAtTheLastRecordLeavesTheLifeUnproven`.** `00/x@cas@` `{1,1}..{1,4}`; the probe sets
  the stop signal at the decode of `{1,4}`. `x` cursor `{1,4}`, unproven, no delete request: the stop request is
  tested before the planned stop. Model: `CASGcStopRequest.AStopAtTheLastWalkSuppressesARoundWhoseFrontierIsComplete`.
- [ ] **Step 4: Determinism, gates 1-2, commit** the test file: `Pin the GC intake's slice and stop order with goldens`.
  Record this commit's id: every later task diffs the golden file against it.

### Task 4: One record check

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

std::expected<CheckedRefRecord, RefRecordFault> checkRefRecord(const String & bytes, const String & ns, const RefTxnId & id);
std::expected<CheckedRefRecord, RefRecordFault> checkRefRecord(
    const String & bytes, const String & ns, const RefTxnId & id, const std::optional<RefEpochTransition> & open);
```

  Order: `decodeRefLogTxn(openObject(FormatId::RefLog, bytes), ns, id)`, then (second overload only)
  `validateRefChainLink(open, txn)` as `Link`, then successor and transition as `Body`. Only
  `isMalformedStoredRecordError` becomes a fault; every other exception propagates. Planning and the manifest
  read-ahead use the first overload: they read keys out of chain order, so they have no open transition, and a
  link check there would end planning early and change its probes.

- [ ] **Step 1: Failing tests** in `CASRefRecordCheck`, over `birthAt`/`ordinaryAt`/`terminalAt` bytes
  (`gtest_cas_ref_protocol.cpp:125-141`) and a tombstone:
  - `DerivesTheSuccessorOfEachKind`: ordinary `{1,2}` → successor `{1,3}`, no transition; tombstone `{1,3}` naming
    epoch 2 → successor `{2,1}`, transition `{seal {1,3}, next 2}`; terminal → no successor.
  - `AMalformedBodyIsABodyFault`: bytes `"not a ref log"` → `Body`, `code == CORRUPTED_DATA`; rethrowing `error`
    throws that code with `message`.
  - `ABrokenLinkIsALinkFaultOnlyWhenAsked`: `ordinaryAt({2,1}, RefTxnId{1,1})` with open `{seal {1,3}, next 2}` →
    `Link`; the first overload accepts the same bytes.
- [ ] **Step 2: Run** `--gtest_filter='CASRefRecordCheck.*'` in `build`: fails to compile.
- [ ] **Step 3: Implement** `checkRefRecord`. Switch the three sites:
  - walker (`Ref:988-1006`): on a fault with `origin.ckpt_token`, `restartsOnMovedBase` must still run inside a
    handler (it reads `std::current_exception`): `try { std::rethrow_exception(fault.error); } catch (const Exception & e) { if (restartsOnMovedBase(e.code(), ...)) { BaseMoved } throw; }`;
    without a token rethrow `fault.error`. Exceptions and `_ckpt` reads unchanged.
  - `classifyPlannedRecord`: `planned_record_decode_probe.run()` and the call stay inside one `try`, so a malformed
    code from the probe still ends planning; a non-malformed one still gets
    `while GC planning decodes the ref log ...` and propagates. A fault returns `{}`.
  - `hintManifestsAhead`: a fault sets `scan_stop_at`; `manifestEdgesOfTxn` stays in its own `try` with the same
    handling.
- [ ] **Step 4: Run** `CASRefRecordCheck.*`, `CASRefChainWalk.*`, `CASGcIntakeGolden.*`, `CASDecodeErrors.*`,
  `CASGCBoundedWalk.*`. Expected: pass; golden file unchanged.
- [ ] **Step 5: Gates 1-3, commit** the four files: `Decode GC ref records through one shared check`.

### Task 5: Walker ends for a caller that holds a life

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
    /// Unset: every key is read. Set: a key it rejects ends the walk `OutsidePlan` without a read. `fixed_end` is
    /// tested first, so a caller bounded by a planned stop may reject the stop itself.
    std::function<bool(const RefTxnId &)> covered;
};

enum class RefChainEnd : uint8_t { AbsentKey, Terminal, Stopped, BaseMoved, Invalid, AbsentBelowEnd, OutsidePlan, Rejected };

struct RefChainWalk
{
    ... fields unchanged ...
    std::optional<RefRecordFault> fault;   /// `Invalid` only
};

enum class RefChainStep : uint8_t { Continue, Stop, Reject };
using RefChainStepVisitor = std::function<RefChainStep(RefLogTxn && txn, uint64_t stored_bytes)>;

RefChainWalk walkRefChain(CasOperation &, const Layout &, const NamespaceLifeId &, const RefChainOrigin &,
                          const RefChainStepVisitor &, KeyReader * reader = nullptr);

/// Today's contract: `RefChainVisitor` (bool, unchanged) stops after a record; `Invalid` rethrows the record's
/// exception and `AbsentBelowEnd` throws `CORRUPTED_DATA` with the text the walker threw before. `origin.covered`
/// must be unset.
RefChainWalk walkRefChainOrThrow(CasOperation &, const Layout &, const NamespaceLifeId &, const RefChainOrigin &,
                                 const RefChainVisitor &, KeyReader * reader = nullptr);
```

- `next_key`: the key read absent (`AbsentKey`, `AbsentBelowEnd`), the record's key (`Invalid`, `Rejected`), the
  key not read (`OutsidePlan`), as today for the others. `Rejected` does not count in `records` and keeps
  `open_transition` from before the record.
- Walker per key, in this order: hints (unchanged); `id == fixed_end` → no read; else `covered` rejects →
  `OutsidePlan`; else `fixed_end < id` → today's failure. The "passed" test moves after `covered` because a round
  can cross a seal planning never read into an epoch past the stop, which is a key outside the plan, not corruption.
- Absent below `fixed_end`: with a token, `base_moved()` first exactly as `fail` does (`BaseMoved`); otherwise
  `AbsentBelowEnd`. Absent at or below `old_frontier`: unchanged (throws).
- Fault: `BaseMoved` check as in Task 4; otherwise `Invalid` with `fault`.
- Visit: `Reject` → `Rejected`, no `_ckpt` read; otherwise as today (a `Stop` on a terminal record is `Terminal`).
- Callers: `Ref:1287`, `Ledger:1331`, `Sweep:345` and the test helpers at `gtest_cas_ref_protocol.cpp:156`, `:441`
  call `walkRefChainOrThrow`; their visitors stay bool.

- [ ] **Step 1: Failing tests** in `CASRefChainWalk` (a `walkRaw` helper calls `walkRefChain` with a step visitor):
  - `AnUndecodableRecordEndsTheWalkInvalid`: garbage at `{1,2}`, no token → `Invalid`, `next_key {1,2}`,
    `records == 1`, `fault->kind == Body`; with a token whose `_ckpt` moved → `BaseMoved`.
  - `ABrokenLinkEndsTheWalkInvalid`: head `{2,1}` naming the wrong seal → `Invalid`, `fault->kind == Link`.
  - `AnAbsentKeyBelowTheFixedEndIsReturned`: `fixed_end {1,4}`, `{1,3}` absent → `AbsentBelowEnd`, `next_key {1,3}`.
  - `AKeyOutsideCoveredIsNotRead`: `covered` rejects `{1,3}` → `OutsidePlan`, `next_key {1,3}`, `getCount` of
    `{1,3}` is 0.
  - `TheFixedEndIsTestedBeforeCovered`: `fixed_end {1,3}`, `covered` rejects `{1,3}` → `AbsentKey` at `{1,3}`.
  - `CoveredIsTestedBeforeThePassedFixedEnd`: `fixed_end {1,4}`, tombstone at `{1,2}` naming epoch 2, `{2,1}`
    present; `covered` rejects epoch 2 → `OutsidePlan` at `{2,1}`; without `covered`, `walkRefChainOrThrow` throws
    `CORRUPTED_DATA` as today.
  - `AVisitorCanRejectARecord`: reject at the tombstone `{1,2}` → `Rejected`, `next_key {1,2}`, `records == 1`,
    `open_transition` unset; reject at a terminal record → `Rejected`, and with a token no `_ckpt` re-read.
  - `TheThrowingWalkKeepsTodaysExceptions`: through `walkRefChainOrThrow`, garbage → the decoder's
    `CORRUPTED_DATA`; `{1,3}` absent below `fixed_end {1,4}` → `CORRUPTED_DATA` with
    `log 1-3 is absent below 1-4, the key read absent before the walk`.
- [ ] **Step 2: Run** `CASRefChainWalk.*` in `build`: fails to compile.
- [ ] **Step 3: Implement** the walker changes and `walkRefChainOrThrow`; migrate the five call sites; update the
  `walkRefChain` header comment (`Ref.h:796-812`) to the new ends and move today's contract to the wrapper.
- [ ] **Step 4: Run** the suites that guard the other callers, unchanged:
  `CASRefChainWalk.*:CASRefProtocol.*:CASRefCursorSuccessor.*:CASRecoveryGrounding.*:CASRecoveryStreaming.*:CASRefRecoveryCasWalk.*:CASRefWriter*:CASOrphanManifestSweep.*:CASOrphanSweepRequests.*:CASSweepDeletionPremise.*:CASFsck*:CASGCRebuild*:CASRebuildCondemnNothing*:CASGcIntakeGolden.*`.
  Expected: pass; golden file unchanged.
- [ ] **Step 5: Gates 1-3, commit** the five source files and the test file:
  `Let walkRefChain end at a bad record or a key outside a plan without throwing`.

### Task 6: The round reads through walkRefChain

**Files:**
- Modify: `CAS/Gc/CasGc.cpp:2291-2311` (beside `RetainedRefBodiesReader`), `:3519-3808` (`walkNamespace`)

**Interfaces:**
- Consumes: Task 5's `walkRefChain`, `RefChainStep`, `RefChainEnd`, `RefRecordFault::Kind`.
- Produces, in the anonymous namespace of `CasGc.cpp`: `class TakeOnlyKeyReader final : public KeyReader`, built
  from `std::function<std::optional<Object>(const String & key)>`; `hint`/`discard` do nothing, `pending()` and
  `window()` return 0, so the walk issues no hints and the round keeps its own read-ahead.

`walkNamespace(s, take_limit, sliced)` keeps its signature and callers. Its body:

- **Gate** `RefChainStep gate(const RefTxnId & next)`, the old loop head in its order: `take_limit` reached →
  `Stop`; `stopRequested()` → `Stop`; `s.plan.isStop(next) || !s.plan.covers(next)` → `Continue` (the walk ends
  there without a read, so no clock call); `sliced`: `mono_ms_fn()` past `intake_deadline_ms` → `Stop`, else
  `logProgress`. Called once before the walk for `*s.expected` (a `Stop` skips the walk) and by the visitor for
  the successor of each applied non-terminal record.
- **Reader take** for key `k` (always the key of `*s.expected`): `topUpLookahead(s, ...)` as today, retained body
  else `reads.takeRead(k, ReadFamily::RefLog)`, `++takes`, pop the lookahead front; absent →
  `++intake_absent_probes`; present → `ledger.open(ns, id)` (an undecodable record still opens its ledger entry,
  so later ordinals do not move), remember the key as being decoded, `walk_record_decode_probe.run()`.
- **Origin**: `first_key = *s.expected`, `open_transition = s.open_transition`, no token,
  `confirm_base_after_end = false`, `fixed_end = s.plan.stop`,
  `covered = [&s](const RefTxnId & id) { return s.plan.isStop(id) || s.plan.covers(id); }`.
- **Visitor**: forgets the key being decoded, then runs today's `:3630-3804` on the record: `manifestEdgesOfTxn`
  in a `try` (malformed → `hold(..., BodyUndecodable, "ref log body invalid: namespace held below it", ...)` and
  `Reject`; other errors get today's `while the GC walk folds ...` message), the manifest fold, the barrier
  (`fired` set, `s.expected` kept, `Reject`), the merge, the cursor advance, the terminal end, the crossing
  bookkeeping, `s.expected = successor`, then `gate(successor)`.
- **Errors**: a `catch (Exception &)` around `walkRefChain` adds
  `while the GC walk folds the ref log `{}` of namespace `{}`` only while a key is being decoded, then rethrows.
- **Ends**:

| End | Round action (today's code it replaces) |
|---|---|
| `AbsentKey` with `s.plan.isStop(next_key)` | `s.expected = next_key`; `endAtStop(s)` (`:3531-3535`) |
| `AbsentKey` otherwise, `AbsentBelowEnd` | `hold(GapBelowWitness, "ref intake: probed present, read absent -- ...")` at `next_key` (`:3572-3582`) |
| `OutsidePlan` | `DiscoveryIncomplete` branch at `next_key` (`:3537-3551`) |
| `Invalid` | `hold(BodyUndecodable)` at `next_key`; reason `ref log body invalid: namespace held below it` for `Body`, `ref intake: chain link invalid -- namespace held below it` for `Link`; detail `log <key>: <fault.message>` (`:3643-3648`) |
| `Rejected`, `Terminal`, `Stopped` | nothing: the visitor and the gate left the state as the old loop did |
| `BaseMoved` | impossible without a token: `chassert` |

  After the walk, always `reads.closeApply()` and `dropLookahead(s)`, as today, also when nothing was walked.
- Remove the inline decode and link check (`:3589-3648`); move the comment at `:3593-3596` to the visitor.

- [ ] **Step 1: Implement** as above. The goldens are the failing test of this task: they are already green and must
  stay green, so run them first at Task 5's head to confirm the baseline.
- [ ] **Step 2: Run** `CASGcIntakeGolden.*` with `--gtest_repeat=5`, then
  `CASGCBoundedWalk.*:CASGCLog.*:CASRefIntake.*:CASGCArithmeticIntake.*:CASGCHoldGrammar*:CASGCFrontierGate*:CASGCReadAhead.*:CASGCRound.*:CASGc.*:CASDecodeErrors.*:CASGcStopRequest.*:CASGCUndercount.*`.
  Expected: all pass; `git diff --exit-code <Task 3 commit> -- src/Disks/tests/gtest_cas_gc_intake_goldens.cpp`.
- [ ] **Step 3: Gates 1-3** (full `CAS*` in `build` and `build_asan`).
- [ ] **Step 4: Commit** `CAS/Gc/CasGc.cpp`: `Read the GC round's ref logs through walkRefChain`.

## Where the spec and the code differ {#spec-vs-code}

- **The shared check in planning has no link check.** The spec has one function that checks the link and replaces
  the decodes at `Gc:2267`, `:3238`. Those sites read keys out of chain order and have no open transition; a link
  check there changes planning's probes. Task 4 gives the check an overload without the link.
- **The rejecting visitor also covers the missing-manifest barrier,** which keeps `s.expected` so pass 2 walks the
  life again (`Gc:3755-3761`). The spec names only the malformed owner transition.
- **The adapter needs a per-key gate.** The visitor's bool cannot express "stop before the next key unless the walk
  ends there without a read"; the order stop request, planned stop, plan bound, slice is observable (Review
  focus 1).
- **`covered` before the "passed `fixed_end`" test**, not only after the equality test (Review focus 2).
- **`restartsOnMovedBase` reads `std::current_exception`**; a fault held as a value is rethrown and caught to call
  it (Task 4).
- **A0 at width 1 does not exercise read-ahead** (`GcReadAhead::window` is 0). Task 1 adds a width-8 golden; it
  pins the multiset and counters, not the order.

## Accepted differences {#accepted}

- The walk-decode test probe now runs before the walker's decode: an exception of a malformed-record code thrown
  by the probe propagates instead of holding. No test throws one (`gtest_cas_decode_errors.cpp:293`,
  `gtest_cas_gc_bounded_walk.cpp:1028`, `gtest_cas_gc_intents.cpp:8175`, `gtest_cas_gc_read_ahead.cpp`).
- A record that has both an unrepresentable successor and a malformed owner transition holds at the same key with
  the same reason; only the hold's detail text names the successor error instead of the owner transition.

## Estimates {#estimates}

| Task | Days |
|---|---|
| 0 Worktree, three build directories, baseline | 0.5 |
| 1 Harness, lives without holds, width 8 | 1 |
| 2 Holds and the plan's bound | 1 |
| 3 Slice and stop order | 1 |
| 4 One record check | 1 |
| 5 Walker ends, `covered`, rejecting visitor, throwing wrapper | 2 |
| 6 The round reads through the walker | 3 |
| Total | 9.5 |
