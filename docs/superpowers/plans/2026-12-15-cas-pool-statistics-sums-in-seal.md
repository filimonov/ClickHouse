# CAS pool statistics: sums in the fold seal. Implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The fold seal carries eight pool figures as running sums (new = parent + this fold's deltas), and `system.cas_gc`, the per-disk metrics and `cas-inspect` show them.

**Architecture:** The reducer computes per-blob byte and count deltas while it merges. The ref intake computes manifest deltas per log and merges them at the cursor-advance site. `fold` composes parent + deltas before the seal write. The rebuild uses the same composition with a zero parent. Every statistics step runs in `tryStatisticsStep`; a doubt makes a figure unknown, never a throw.

**Tech Stack:** C++ (ClickHouse, `CAS/` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`), gtest (`unit_tests_dbms`), bash stateless tests, Markdown docs.

**Spec:** `docs/superpowers/specs/2026-12-07-cas-pool-statistics-sums-in-seal-design.md`, binding including "Amendment 2026-12-15". Audit: `tmp/intro/pr6/SPEC-AUDIT-statistics.md` (section A3), `tmp/intro/pr6/SPEC-AUDIT-rebuild.md` (section A.4).

**Tree:** worktree `/home/mfilimonov/workspace/ClickHouse/intro-pr6`, branch `work/antalya-26.8/intro-pr6-gc-rebuild-round-statistics`, base `301a45d76e88`. Every `file:line` below is at `301a45d76e88`.

## Spec premises that do not hold {#premises}

1. **The ref-folding abort cannot discard staged manifest deltas.** The spec says the abort path that clears `deltas` must clear the manifest deltas. In this tree `ref_folding_aborted` is set only by `groupRefKeys` before the intake (`CAS/Gc/CasGc.cpp:3263-3287`). The intake loop then breaks at once (`CasGc.cpp:4038`), and the comment at `CasGc.cpp:3603-3606` says nothing in the loop sets the flag. The clear at `CasGc.cpp:4807-4812` runs on empty buffers.
   Plan: reset the manifest delta in the same block anyway, so the rule "abort means zero delta" lives in code. The test asserts that an aborted round keeps the parent figures.
2. **The two counts have two sources once the seal carries them.** `continueFrom` sets `head.blobs_referenced` and `head.blob_references` from the shard lines (`CAS/Gc/CasGcStatistics.cpp:36-90`). Amendment item 1 puts the same two figures in the seal as pool totals.
   Plan: the seal is the only source of the head totals. `continueFrom` keeps the shard lines and stops writing the totals. Existing tests that pin "unknown totals after a restart or takeover" flip to "known totals" (Task 7).
3. **Golden tests pin the seal bytes.** `CASGCPoolStatisticsGolden.RoundObjectsAreByteIdentical{,OnTwoShards}` hash every seal (`src/Disks/tests/gtest_cas_gc_pool_statistics.cpp:63-79`, `:159-187`). They come from the 12-04 rule "no existing object changes", which the 12-07 spec overrides for the seal.
   Plan: the test helper strips `payload_sums` from each seal before hashing (decode, clear, re-encode). The goldens stay as they are and prove that the sums add only meta-line keys.
4. **Docs cannot all wait for the last task.** Two gtests read docs pages: `CASDiskMetricsDocs.EveryMetricHasARowInThePoolStatisticsSection` (`src/Disks/tests/gtest_cas_disk_metrics.cpp:283`, page `docs/en/antalya/cas/operations/monitoring.md`) and the phase-key docs test in `src/Disks/tests/gtest_cas_gc_log.cpp:2252` (page `docs/en/operations/system-tables/cas_gc_log.md`).
   Plan: the task that adds a metric or a published phase key also adds its docs row. `cas_gc_log.md` is edited although the spec does not name it.
5. **The over-cap fallback cannot be tested at the real cap.** The seal object cap is 256 MiB (`CAS/Formats/CasFormat.cpp:163`). A seal of that size per test is too slow for the CI budget.
   Plan: the encode helper takes the cap as a parameter, and `Gc` gets a test seam `setFoldSealObjectCapForTest`, as it has `setRebuildEdgeBudgetForTest` (`CAS/Gc/CasGc.h:946`).
6. **The generation-0 parent is not a seal.** `readFoldSeal(0, 0)` finds no object, so `discover_ref_seal` is a default seal with no sums (`CasGc.cpp:3570-3572`). Read naively, that gives "unknown" on a new pool.
   Plan: composition takes `zeroPoolPayloadSums()` as the parent when `state.snap_generation == 0`, as the spec's start table says.
7. **The rebuild's parent seal is not always the adopted one.** `prior_seal` comes from the readable `gc/state` (`CasGc.cpp:6680-6718`) or, when the state is lost, from the newest listed seal, which may be an unadopted attempt (`CasGc.cpp:6740-6776`).
   Plan: the drift line compares only against a `prior_seal` read through the readable state.

Every other premise holds by symbol: the `BlobDelta` size pin (`CAS/Gc/CasBlobInDegree.h:295-297`), the prior-edge consumption point (`CAS/Gc/CasBlobInDegree.cpp:1063`), the retirement loop (`CasBlobInDegree.cpp:1096-1105`), the staging and cursor-advance site (`CasGc.cpp:4437-4548`), the pure-carry rule (`CasGc.cpp:5420-5421`), `tryStatisticsStep` stop and teardown rethrow (`CasGc.cpp:6135-6151`), the rebuild owner loops (`CasGc.cpp:7086-7119`), the per-flush reset (`CasGc.cpp:6967`).

## Decisions the spec left open {#decisions}

| № | Decision | Reason |
|---|---|---|
| D1 | Type `PoolPayloadSums` holds all eight figures as `std::optional<uint64_t>`, field and wire key names equal: `blobs_referenced`, `blob_references`, `blobs_referenced_payload_bytes`, `blob_references_payload_bytes`, `manifests_owned`, `manifests_owned_stored_bytes`, `inline_files`, `inline_payload_bytes`. Meta-line order is this order, after `parent_generation`. | One name per figure across seal, head, column and metric. |
| D2 | Reducer result fields are named by unit: `reference_bytes_added`, `reference_bytes_removed`, `distinct_bytes_added`, `distinct_bytes_removed`, `doubt`, `retirements_matched`, plus `prior_blobs_referenced`, `prior_blob_references`. | The spec's `references_added` reads as a count. The two `prior_*` counts give the count deltas without a second pass: delta = current - prior over a reduced shard. |
| D3 | Count invariant added next to the byte one: `blobs_referenced > blob_references` makes both counts unknown. | Same argument as the spec's byte invariant. |
| D4 | `foldManifestEdges` returns `std::optional<ManifestFigures>`, unsigned. The caller applies the sign through `ManifestSumsDelta::add(sign, figures)`, which keeps `added` and `removed` apart. | Callers already test `!foldManifestEdges(...)`. Unsigned halves keep the overflow checks plain. Inline bytes of one manifest are bounded by its object size, so `ManifestFigures` of one body cannot overflow. |
| D5 | Composition, delta types and cause names live in `CAS/Gc/CasGcStatistics.{h,cpp}`. No new source file. | It already holds the pure statistics rules. No new file means no cmake regeneration in the build tree. |
| D6 | The regular round and the rebuild call one `composeSealSums`. The rebuild passes `zeroPoolPayloadSums()` as the parent. | One implementation. |
| D7 | `is_blob_sums_known` = all four blob figures set; `is_manifest_sums_known` = all four manifest figures set. Both are published keys of the `WritePoolStatistics` row. `retirements_matched` is a published key of `ReduceBlobReferences`. | Operators and the soak read them from `system.cas_gc_log`. |
| D8 | Group cause, when several apply: `step_failed`, then `parent_seal_without_sums`, then `size_doubt` (blob group) or `matched_retirement` (manifest group), then `arithmetic`. `seal_over_cap` is set by the encode step and replaces any cause of a group that was known before the encode. | One cause per warning line. |
| D9 | "Change from known to unknown" is judged against the last state this `Gc` logged for the group, which starts as known. One `LOG_WARNING` per group per change. | An upgraded pool and a new leader over an unknown parent each log once, with cause `parent_seal_without_sums`. A seal-based rule would never log that cause. |
| D10 | With unknown blob sums the matched-retirement count is unknown too, so the manifest figures become unknown with cause `step_failed`. | No guess about a count that was not computed. |
| D11 | The rebuild's per-owner `ManifestSumsDelta::add` is plain `noexcept` arithmetic. The per-namespace merge, the per-flush shard addition and the composition run in `tryStatisticsStep`. | Matches the regular round: staging is plain, merges are steps. |
| D12 | Drift line: one `LOG_INFORMATION` per figure where the parent figure is known and differs, only when `prior_seal` came from the readable `gc/state`. Equal figures log nothing. | Premise 7. Silence on equality keeps the log short. |
| D13 | The over-cap test uses twin deterministic pools: pool A measures the seal size with sums, pool B sets the cap one byte below it. | Exact boundary without predicting seal sizes. |
| D14 | `MatchedRetirementMakesManifestFiguresNull` lives in `src/Disks/tests/gtest_cas_orphan_nomination.cpp` to reuse `makeReadyFixture`. The fixture's seeded seal gets sums the test computes itself. | The matched case needs that seeded state; a gtest suite may span files. |
| D15 | The stateless test compares three `SYSTEM CAS FSCK` fields, not one: `blob_references_payload_bytes`, `blobs_referenced`, `blob_references`. | `fsck` has all three (`CAS/Tools/CasFsck.cpp:2178-2180`) at no extra cost. |
| D16 | Stateless test runs and the yardstick measurement are marked for the lead. | The given commands cover gtests only. |

## Global Constraints {#global-constraints}

- C++: Allman braces. No `sleep` to fix races. No fallback paths beyond the spec's unknown figure. A test that expects `LOGICAL_ERROR` must be a death test, because sanitizer builds abort.
- All new gtests match the filter `CAS*`.
- Comments say why, one or two lines, no references to specs, plans, tasks or reviews, no history wording.
- Absent means unknown, never 0. No statistics code may throw into the fold; a stop request or pool teardown still propagates (`tryStatisticsStep`).
- Commits: stage exact files (never `git add -A`), no amend, no rebase. Subject imperative, 72 chars or less. Trailers typed by hand, no `-s`:
  ```
  Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>
  Co-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>
  ```
  Use `git commit -F - <<'EOF'` (quoted heredoc: backticks in the message must not run).
- Local branch only: never push, never open a PR.
- Build: commit in `intro-pr6`, then in the build tree `/home/mfilimonov/workspace/ClickHouse/cas-pr6` (clean worktree first):
  ```bash
  git -C /home/mfilimonov/workspace/ClickHouse/cas-pr6 status --short   # must print nothing
  git -C /home/mfilimonov/workspace/ClickHouse/cas-pr6 checkout --detach <sha>
  cd /home/mfilimonov/workspace/ClickHouse/cas-pr6/build && flock /home/mfilimonov/workspace/ClickHouse/master/tmp/ninja.lock timeout 5400 nice -n 15 ionice -c 3 ninja -k 0 unit_tests_dbms > ninja_sums_task<N>.log 2>&1
  timeout 5400 src/unit_tests_dbms --gtest_filter='<filter>' > gtest_sums_task<N>.out 2>&1
  ```
  Never `-j`. Read logs with `grep -a`. A gtest result counts only after `grep -a "ninja: build stopped\|FAILED:" ninja_sums_task<N>.log` prints nothing.
- Docs: no invariant tags, no references to specs. Every header has an explicit `{#anchor}`. Code names in backticks.

## Review Focus {#review-focus}

Inputs the spec implies and no other test covers. Each line names the test that pins it and the task that owns it.

1. **One blob under two paths of one manifest.** Two references, two times the size in `blob_references_payload_bytes`, one size in `blobs_referenced_payload_bytes`. Test `CASGCPoolStatistics.OneBlobTwiceInAManifestCountsTwoReferences` (Task 4).
2. **Empty inline file.** Counts in `inline_files`, adds 0 to `inline_payload_bytes`. Assertions in `CASGCPoolStatistics.PrecommitAddCountsManifestAndInline` (Task 4).
3. **Deferred round.** Writes no seal; the next folding round continues from the last seal with known figures. Test `CASGCPoolStatistics.DeferredRoundKeepsTheSums` (Task 4).
4. **Clamped log folded later.** The log contributes nothing while clamped and exactly once when its body lands. Second half of `CASGCPoolStatistics.ClampedLogContributesNothing` (Task 4).
5. **Stop during a seal-sums step.** The step's catch must still end the round. Test `CASGCPoolStatistics.StopDuringSealSumsEndsTheRound` (Task 5).

---

### Task 1: Seal codec with eight optional figures {#task-1}

**Files:**
- Modify: `CAS/Formats/CasFoldSealFormat.h:189-196` (struct `CasFoldSeal`), add `PoolPayloadSums`, `EncodedFoldSeal`, `encodeFoldSealFittingSums` next to `encodeFoldSeal` (`:232`).
- Modify: `CAS/Formats/CasFoldSealFormat.cpp:28-…` (`FoldSealWire` keys), `:214-223` (`checkFoldSealObjectBytes`), `:256-263` (meta encode), `:362-368` (final object check), `:379-391` (meta decode).
- Modify: `CAS/Formats/CasTextFormat.h:262` and `CAS/Formats/CasTextFormat.cpp:272` (new reader method next to `readU64String`).
- Modify: `CAS/Formats/CasRefCatalogFormat.cpp:305-317` (`foldSealFixedBytes`).
- Test: `src/Disks/tests/gtest_cas_fold_seal_codec.cpp`.

**Interfaces:**
- Produces:
  ```cpp
  struct PoolPayloadSums
  {
      std::optional<uint64_t> blobs_referenced;
      std::optional<uint64_t> blob_references;
      std::optional<uint64_t> blobs_referenced_payload_bytes;
      std::optional<uint64_t> blob_references_payload_bytes;
      std::optional<uint64_t> manifests_owned;
      std::optional<uint64_t> manifests_owned_stored_bytes;
      std::optional<uint64_t> inline_files;
      std::optional<uint64_t> inline_payload_bytes;
      bool operator==(const PoolPayloadSums &) const = default;
  };
  // CasFoldSeal gains, last: PoolPayloadSums payload_sums;
  struct EncodedFoldSeal { String bytes; bool is_sums_dropped = false; };
  /// Encodes `seal`. When the bytes with sums exceed `object_cap`, clears `seal.payload_sums` and encodes once more.
  /// Over the cap without sums is `LIMIT_EXCEEDED`, as in `encodeFoldSeal`.
  EncodedFoldSeal encodeFoldSealFittingSums(CasFoldSeal & seal, uint64_t object_cap);
  // JsonObjectReader:
  /// Reads a decimal u64 string. Any other JSON value, or bad digits, is consumed and gives `nullopt`.
  /// Broken JSON is `CORRUPTED_DATA`.
  std::optional<uint64_t> readU64StringOrUnknown();
  ```

- [ ] **Step 1: Write the failing tests** in `gtest_cas_fold_seal_codec.cpp` (include `cas_format_test_battery.h` for `currentFormatHeader`):

```cpp
TEST(CASFoldSealCodec, PayloadSumsRoundTrip)
{
    // seal with generation 5, parent 4, all eight figures set to distinct values incl. 0 and UINT64_MAX
    // EXPECT_EQ(decodeFoldSeal(encodeFoldSeal(seal)).payload_sums, seal.payload_sums);
    // a seal with only blob_references set: decoded has that one set, the other seven nullopt
}
TEST(CASFoldSealCodec, SealWithoutSumsDecodesUnknown)
{
    // golden bytes of a current seal: the string in gtest_cas_fold_seal_format.cpp:48-53
    // EXPECT_EQ(decoded.payload_sums, PoolPayloadSums{}); every field nullopt, none 0
}
TEST(CASFoldSealCodec, MalformedSumValueIsUnknown)
{
    // meta line {"generation":"5","parent_generation":"4","inline_files":"12x","manifests_owned":"+3","blob_references":""}
    // decodes; those three nullopt
}
TEST(CASFoldSealCodec, NonStringSumValueIsUnknown)
{
    // "inline_files":null, "manifests_owned":7, "blob_references":{"a":1}, "blobs_referenced":["1"] -> all nullopt, seal decodes
}
TEST(CASFoldSealCodec, BrokenJsonInSumIsCorrupted)
{
    // "inline_files":"12 (unterminated) -> expectThrowsCode(CORRUPTED_DATA, ...)
}
TEST(CASFoldSealCodec, FixedReservationCoversSums)
{
    // seal with generation, parent_generation and all eight at UINT64_MAX, no records:
    // EXPECT_LE(encodeFoldSeal(seal).size() + std::numeric_limits<uint64_t>::digits10, foldSealFixedBytes());
}
TEST(CASFoldSealCodec, SealOverCapWithSumsIsEncodedWithout)
{
    // W = encodeFoldSeal(seal without sums).size(); S = size with sums; cap = S - 1
    // encoded = encodeFoldSealFittingSums(seal, cap): is_sums_dropped, bytes.size() == W, seal.payload_sums == PoolPayloadSums{}
    // cap = S: not dropped, bytes == encodeFoldSeal(original)
    // cap = W - 1: expectThrowsCode(LIMIT_EXCEEDED, ...)
}
```

- [ ] **Step 2: Build and run to verify they fail**

Run: build (Global Constraints) with `<N>=1`, then `--gtest_filter='CASFoldSealCodec.*'`.
Expected: compile errors on `payload_sums`, `encodeFoldSealFittingSums`, `readU64StringOrUnknown`.

- [ ] **Step 3: Implement**
  - Encoder: one `writeU64StringField` per set figure, D1 order, after `parent_generation`. Unset figures are absent.
  - Decoder: each of the eight keys through `readU64StringOrUnknown`; the meta loop keeps `r.skipUnknown(key)` for other keys.
  - `readU64StringOrUnknown`: inside `guarded`, a `"` at the read position goes through `readStringIntoScratch` and the same digit rules as `readU64String` (`CasTextFormat.cpp:272-284`), with `nullopt` instead of a throw. Any other value goes through `skipJSONField`, then `nullopt`.
  - Split the object-cap check out of `encodeFoldSeal`: an internal encoder without the final check, and a cap-parameterized check with the message of `checkFoldSealObjectBytes`. `encodeFoldSeal` keeps its behaviour, registry cap included.
  - `foldSealFixedBytes`: set all eight figures to `UINT64_MAX` before measuring.

- [ ] **Step 4: Run to verify they pass, plus the neighbours that read the seal or the reservation**

Run: `--gtest_filter='CASFoldSeal*:CASFormatBattery*:CASRefCatalog*:CASWireCutDeltas*:CASEncodingPins*:CASInspect*'`
Expected: all pass. `CASGCPoolStatisticsGolden.*` stays green, since nothing sets sums yet.

- [ ] **Step 5: Commit**

```bash
git add src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasFoldSealFormat.h \
  src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasFoldSealFormat.cpp \
  src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasTextFormat.h \
  src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasTextFormat.cpp \
  src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasRefCatalogFormat.cpp \
  src/Disks/tests/gtest_cas_fold_seal_codec.cpp
git commit -F - <<'EOF'
Add pool payload sums to the CAS fold seal format

Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>
Co-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>
EOF
```

### Task 2: Reducer sizes, per-blob formulas and result fields {#task-2}

**Files:**
- Modify: `CAS/Gc/CasBlobInDegree.h:273-297` (`BlobDelta`, `kBlobDeltaSize`), `:302-306` (`BlobSourceRetirement`), `:357-395` (`RetiredMergeResult`).
- Modify: `CAS/Gc/CasBlobInDegree.cpp:532-540` (merge state), `:956-1003` (`closeBlob`), `:1005-1012` (`openBlobIfNeeded`), `:1063-1111` (delta, retirement and presence code).
- Modify: `CAS/Gc/CasOrphanManifestSweep.cpp:998-1002` (retirement producer).
- Modify: `CAS/Gc/CasGc.cpp:2557-2561` (`foldManifestEdges`, the only `BlobDelta` producer in production).
- Test: `src/Disks/tests/gtest_cas_blob_indegree.cpp`, `src/Disks/tests/gtest_cas_orphan_nomination.cpp`.

**Interfaces:**
- Consumes: nothing from Task 1.
- Produces:
  ```cpp
  struct BlobDelta { BlobRef ref{}; UInt128 source_id{}; bool remove = false; uint32_t txn_ordinal = 0;
                     uint64_t size = 0; };   // `size` last: tests brace-init positionally
  static constexpr size_t kBlobDeltaSize = 72;
  struct BlobSourceRetirement { BlobRef ref{}; UInt128 source_id{}; uint64_t size = 0; };
  // RetiredMergeResult gains:
  uint64_t reference_bytes_added = 0;     // over blobs with cur_edges > prior_edges: (cur - prior) * size
  uint64_t reference_bytes_removed = 0;   // over blobs with cur_edges < prior_edges: (prior - cur) * size
  uint64_t distinct_bytes_added = 0;      // size of each blob that went from 0 to > 0 edges
  uint64_t distinct_bytes_removed = 0;    // size of each blob that went from > 0 to 0 edges
  bool doubt = false;                     // a size was missing, two sizes differed, or a sum overflowed
  uint64_t retirements_matched = 0;       // retirements that found their edge present
  uint64_t prior_blobs_referenced = 0;    // blobs with prior_edges > 0
  uint64_t prior_blob_references = 0;     // sum of prior_edges
  ```

- [ ] **Step 1: Write the failing tests** in `gtest_cas_blob_indegree.cpp`. Each folds generation 1 from empty priors, then generation 2 onto it, with `{.out_retired = &rmr}`. Deltas are designated: `BlobDelta{.ref = bh(1), .source_id = s(1), .size = 700}`.

```cpp
TEST(CASBlobInDegree, FirstEdgeAddsDistinctAndReferenceBytes)
// gen 1: +(b1,s1,700). rmr: distinct_bytes_added 700, reference_bytes_added 700, removed 0, prior_* 0, doubt false
TEST(CASBlobInDegree, SecondEdgeAddsReferenceBytesOnly)
// gen 2 onto it: +(b1,s2,700). distinct_bytes_added 0, reference_bytes_added 700, prior_blobs_referenced 1, prior_blob_references 1
TEST(CASBlobInDegree, ReleaseOfOneOfTwoSubtractsReferenceBytesOnly)
// prior b1 with s1,s2; -(b1,s1,700). reference_bytes_removed 700, distinct_bytes_removed 0
TEST(CASBlobInDegree, ReleaseOfLastSubtractsDistinctBytes)
// prior b1 with s1; -(b1,s1,700). reference_bytes_removed 700, distinct_bytes_removed 700
TEST(CASBlobInDegree, DuplicateAddAndUnmatchedRemoveChangeNoBytes)
// prior b1 with s1; +(b1,s1,700) and -(b1,s9,700). all four byte fields 0, unmatched_removes 1, doubt false
TEST(CASBlobInDegree, MatchedRetirementSubtractsBytesAndCounts)
// prior b1 with s1,s2; source_retirements {b1,s1,700} and {b1,s7,700} (s7 absent).
// retirements_matched 1, reference_bytes_removed 700, blob_references 1, unmatched_removes 0
TEST(CASBlobInDegree, SizeConflictSetsDoubt)
// gen 1: +(b1,s1,700), +(b1,s2,701). doubt true. Counts still exact: blobs_referenced 1, blob_references 2
```

In `gtest_cas_orphan_nomination.cpp`:

```cpp
TEST(CASOrphanNomination, RetirementCarriesTheBlobSizeOfItsEntry)
// a candidate manifest whose entry has blob_size 4321: its nomination's source_retirements[0].size == 4321
```

- [ ] **Step 2: Build and run to verify they fail**

Run: build with `<N>=2`, then `--gtest_filter='CASBlobInDegree.*:CASOrphanNomination.*'`.
Expected: compile errors on the new fields.

- [ ] **Step 3: Implement**
  - Merge state: `prior_edges` (`++` where a prior edge row is consumed, `CasBlobInDegree.cpp:1063`) and `std::optional<uint64_t> cur_size`. Both reset in `openBlobIfNeeded`.
  - Each consumed delta and each retirement offers its size: unset `cur_size` takes it; a different value sets `doubt`.
  - A retirement counts in `retirements_matched` when `present` was true before it.
  - `closeBlob` adds `prior_edges` to the prior counts. When `cur_edges != prior_edges`, it applies the four byte formulas with `__builtin_mul_overflow` / `__builtin_add_overflow`. A missing `cur_size` or an overflow sets `doubt`. No allocation, no throw.
  - Set `.size = entry.blob_size` in `foldManifestEdges` and in the sweep's retirement producer.
  - Rewrite the `kBlobDeltaSize` comment to say why 72 is accepted: the size must travel with the delta through bucketing, sorting and rebuild flushes, and a side map keyed by blob would break the per-flush memory bound.

- [ ] **Step 4: Run to verify they pass, plus the reducer's users**

Run: `--gtest_filter='CASBlobInDegree*:CASOrphanNomination*:CASThreeCursorMerge*:CASTwoCursorMerge*:CASSourceEdge*:CASGCShardPlan*:CASGCPoolStatistics*:CASGCRebuild*'`
Expected: all pass. The goldens are unchanged, since a run row has no size.

- [ ] **Step 5: Commit** the six files above. Subject: `Compute payload byte deltas in the CAS blob in-degree reducer`.

### Task 3: Pure composition of the seal sums {#task-3}

**Files:**
- Modify: `CAS/Gc/CasGcStatistics.h`, `CAS/Gc/CasGcStatistics.cpp`.
- Test: `src/Disks/tests/gtest_cas_gc_statistics.cpp`.

**Interfaces:**
- Consumes: `PoolPayloadSums` (Task 1), `RetiredMergeResult` fields (Task 2).
- Produces:
  ```cpp
  struct ManifestFigures { uint64_t manifests = 0; uint64_t stored_bytes = 0; uint64_t inline_files = 0; uint64_t inline_bytes = 0; };
  /// One manifest object: 1, its stored bytes, its `Inline` entries and their `ManifestEntry::size`.
  ManifestFigures manifestFiguresOf(const PartManifest & body, uint64_t stored_bytes) noexcept;
  struct ManifestSumsDelta
  {
      ManifestFigures added;
      ManifestFigures removed;
      bool overflow = false;
      void add(int sign, const ManifestFigures & figures) noexcept;   // sign > 0 adds to `added`, else to `removed`
      void merge(const ManifestSumsDelta & other) noexcept;
  };
  struct BlobSumsDelta
  {
      uint64_t blobs_referenced = 0;         // sum over reduced shards, after the merge
      uint64_t prior_blobs_referenced = 0;
      uint64_t blob_references = 0;
      uint64_t prior_blob_references = 0;
      uint64_t reference_bytes_added = 0;
      uint64_t reference_bytes_removed = 0;
      uint64_t distinct_bytes_added = 0;
      uint64_t distinct_bytes_removed = 0;
      uint64_t retirements_matched = 0;
      bool doubt = false;
      bool overflow = false;
      void addShard(const RetiredMergeResult & merged) noexcept;
  };
  enum class SumsUnknownCause : uint8_t { ParentSealWithoutSums, SizeDoubt, MatchedRetirement, SealOverCap, StepFailed, Arithmetic };
  /// `parent_seal_without_sums`, `size_doubt`, `matched_retirement`, `seal_over_cap`, `step_failed`, `arithmetic`.
  std::string_view sumsUnknownCauseName(SumsUnknownCause cause);
  struct ComposedSums
  {
      PoolPayloadSums sums;
      std::optional<SumsUnknownCause> blob_cause;       // set when a blob figure is unknown
      std::optional<SumsUnknownCause> manifest_cause;   // set when a manifest figure is unknown
  };
  /// New figures = parent + deltas. A `nullopt` delta is a failed step. Never throws.
  ComposedSums composeSealSums(const PoolPayloadSums & parent, const std::optional<BlobSumsDelta> & blobs,
                               const std::optional<ManifestSumsDelta> & manifests) noexcept;
  PoolPayloadSums zeroPoolPayloadSums();
  bool isBlobSumsKnown(const PoolPayloadSums & sums);       // all four blob figures set
  bool isManifestSumsKnown(const PoolPayloadSums & sums);   // all four manifest figures set
  ```

Composition rules. The signature does not fix them:

| Figure | New value | Unknown when (cause) |
|---|---|---|
| `blobs_referenced` | parent + `blobs_referenced` - `prior_blobs_referenced` | `!blobs` (`step_failed`); parent unset (`parent_seal_without_sums`); `overflow`, add overflow or sub underflow (`arithmetic`) |
| `blob_references` | parent + `blob_references` - `prior_blob_references` | same |
| `blobs_referenced_payload_bytes` | parent + `distinct_bytes_added` - `distinct_bytes_removed` | as above, plus `doubt` (`size_doubt`) |
| `blob_references_payload_bytes` | parent + `reference_bytes_added` - `reference_bytes_removed` | same |
| four manifest figures | parent + `added.x` - `removed.x` | `!manifests` or `!blobs` (`step_failed`); parent unset; `blobs->retirements_matched > 0` (`matched_retirement`); `overflow`, overflow or underflow (`arithmetic`) |

After the table: `blobs_referenced_payload_bytes > blob_references_payload_bytes` unsets both (`arithmetic`). `blobs_referenced > blob_references` unsets both counts (`arithmetic`). The group cause follows D8.

- [ ] **Step 1: Write the failing tests** in `gtest_cas_gc_statistics.cpp`:

```cpp
TEST(CASGcStatistics, ComposeAddsDeltasToTheParent)
// parent: every figure 100; blobs: blobs 3/prior 1, references 5/prior 2, ref bytes +50/-20, distinct +30/-10;
// manifests: added {2,200,3,30}, removed {1,100,1,10}
// -> blobs_referenced 102, blob_references 103, blob_references_payload_bytes 130, blobs_referenced_payload_bytes 120,
//    manifests_owned 101, manifests_owned_stored_bytes 200, inline_files 102, inline_payload_bytes 120; no causes
TEST(CASGcStatistics, ComposeKeepsAnUnsetParentFigureUnset)
// parent manifests_owned unset, others 100 -> only manifests_owned unset; manifest_cause ParentSealWithoutSums; blob_cause unset
TEST(CASGcStatistics, ComposeDoubtHidesTheTwoBlobByteFigures)
// doubt -> both byte figures unset, both counts set; blob_cause SizeDoubt
TEST(CASGcStatistics, ComposeMatchedRetirementHidesTheManifestFigures)
// retirements_matched 1 -> four manifest figures unset, manifest_cause MatchedRetirement; blob figures set
TEST(CASGcStatistics, ComposeUnderflowAndOverflowAreArithmetic)
// parent manifests_owned 0, removed.manifests 1 -> unset, Arithmetic; parent blob_references UINT64_MAX, +1 -> unset, Arithmetic
TEST(CASGcStatistics, ComposeDistinctAboveReferencesHidesBoth)
// result distinct bytes 10 > reference bytes 5 -> both byte figures unset, Arithmetic; same rule for the two counts
TEST(CASGcStatistics, ComposeFailedStepHidesItsGroup)
// blobs nullopt -> all eight unset (D10), both causes StepFailed; manifests nullopt only -> four manifest unset
TEST(CASGcStatistics, ManifestFiguresCountInlineEntriesAndAnEmptyOne)
// body: two Blob entries, Inline "abc" and Inline "" -> {1, stored 777, inline_files 2, inline_bytes 3}
TEST(CASGcStatistics, CauseNamesAreTheLogWords)
// sumsUnknownCauseName of each value equals the six words in the Interfaces block
```

- [ ] **Step 2: Run to verify they fail** (build `<N>=3`, filter `CASGcStatistics.*`). Expected: compile errors.
- [ ] **Step 3: Implement** the Interfaces block. All arithmetic uses `__builtin_*_overflow`; no allocation in `add`, `merge`, `addShard`.
- [ ] **Step 4: Run to verify they pass.** Filter `CASGcStatistics.*`. Expected: all pass.
- [ ] **Step 5: Commit** the three files. Subject: `Compose CAS seal sums from the parent seal and fold deltas`.

### Task 4: Intake, shard addition and composition in the regular round {#task-4}

**Files:**
- Modify: `CAS/Gc/CasGc.h:1001-1011` (`StatisticsStepForTest`: add `SealSums`), `:1460` (`foldManifestEdges` declaration).
- Modify: `CAS/Gc/CasGc.cpp`:
  - `:2499-2575` `foldManifestEdges`: return `std::optional<ManifestFigures>` from `manifestFiguresOf(body, got->bytes.size())`.
  - `:3540-3545` round accumulator `std::optional<ManifestSumsDelta> manifest_sums = ManifestSumsDelta{}`.
  - `:4437-4446` per-log `ManifestSumsDelta log_manifest_sums` next to `log_deltas`, filled through `add(edge.change, *figures)`.
  - `:4526-4548` merge at the cursor-advance site, in `tryStatisticsStep("the manifest sums", …)`. On failure, reset `manifest_sums`.
  - `:4807-4812` abort block: an engaged `manifest_sums` becomes `ManifestSumsDelta{}`.
  - `:5470-5475` after each reduced shard: `blob_sums->addShard(result.retired_merge[shard])` in `tryStatisticsStep("the blob sums of a shard", …)`. On failure, reset `blob_sums`. Carried shards add nothing.
  - `:5596-5606` before `validateFoldSealForWrite`: parent = `state.snap_generation == 0 ? zeroPoolPayloadSums() : discover_ref_seal.payload_sums`. Then `composeSealSums` in `tryStatisticsStep("the seal sums", …)`, and `result.fold_seal.payload_sums = composed.sums`. On failure, all eight unset.
  - Each of the three steps calls `runStatisticsStepHookForTest(StatisticsStepForTest::SealSums)` first.
- Modify: `CAS/Gc/CasGc.cpp:7091`, `:7109` (rebuild callers compile against the new return type; figures unused until Task 6).
- Test: `src/Disks/tests/gtest_cas_gc_pool_statistics.cpp`.

**Interfaces:**
- Consumes: Task 1 `payload_sums`; Task 2 sizes; Task 3 types and `composeSealSums`.
- Produces: `std::optional<ManifestFigures> Gc::foldManifestEdges(GcReadAhead &, const ManifestId &, int sign, std::vector<BlobDelta> &, std::map<ManifestId, Etag> &, uint32_t txn_ordinal, std::vector<CasEvent> * staged_events = nullptr)`; `StatisticsStepForTest::SealSums`; the adopted seal carries composed sums. Within `fold`, `ComposedSums composed` is the input Task 5 reads.

Test fixture additions in `gtest_cas_gc_pool_statistics.cpp`:
- `Scenario(…, uint64_t gc_shards = kShards)`, passed through to `openStatsPool` (`:225`).
- `Scenario::publishSized(ns, table, blobs, inline_files)`. Blob `n` has size `kBlobSizeBase + n` with `kBlobSizeBase = 1000`; `inline_files` is `std::vector<String>`, one `Inline` entry each.
- `Scenario::addPrecommit`, `promote`, `removePrecommit`, `releaseCommitted`, built on `addPrecommitTransition`, `promoteTransition`, `ownerTransitionOp` + `appendRefLogSeed` (`cas_test_helpers.h:685-825`).
- `Scenario::oracle()`: computes the eight figures from scratch. It reads each owned manifest object from the backend, takes the stored size and decodes it.
- `adoptedSums(Scenario &)`: `decodeFoldSeal` of the adopted seal, returns `payload_sums`.
- `gcObjectsChecksum` (`:63-79`): for keys containing `/fold_seal`, decode, clear `payload_sums`, re-encode before hashing (premise 3).

- [ ] **Step 1: Write the failing tests**, one per intake transition plus the whole-round starters. Each asserts `adoptedSums(s) == s.oracle()` after the round, plus the named figures:

```cpp
TEST(CASGCPoolStatistics, PrecommitAddCountsManifestAndInline)
// addPrecommit with blobs {1,2} and inline {"abc", ""}: manifests_owned 1, inline_files 2, inline_payload_bytes 3,
// manifests_owned_stored_bytes == stored size of the manifest object
TEST(CASGCPoolStatistics, PromoteAndMoveChangeNothing)
// after the add round: promote; sums equal those before the promote
TEST(CASGCPoolStatistics, PrecommitRemovalReleases)
TEST(CASGCPoolStatistics, RemovedPrecommitWithoutBodyChangesNothing)
// RemovePrecommit of a manifest whose body never existed: sums unchanged
TEST(CASGCPoolStatistics, DeadBuildSkipChangesNothing)
// fixture as CASGCFold.DeadPrecommitWithMissingBodyIsSkippedNotClampedForever (gtest_cas_gc_fold.cpp:483): sums unchanged
TEST(CASGCPoolStatistics, DeadBuildSkipThenLateBodyReadsLowByOne)
// same, then the body lands and RemovePrecommit folds: manifests_owned == oracle - 1 (documented limit); blob figures == oracle
TEST(CASGCPoolStatistics, CommittedRemovalReleases)
TEST(CASGCPoolStatistics, RemoveNamespaceReleasesEveryOwner)
// two committed and one precommit in ns A; remove_namespace path as in CASGCRebuild.RebuildFinishesTheRemovalOfADroppedTable
// (gtest_cas_gc_rebuild.cpp:1419): manifest figures drop by all three
TEST(CASGCPoolStatistics, ClampedLogContributesNothing)
// log with two committed adds, the second body absent: sums == before. Write the body, fold: sums == oracle (counted once)
TEST(CASGCPoolStatistics, AbortedRefFoldingContributesNothing)
// malformed ref key as in gtest_cas_ref_gc.cpp:1821, plus a pending add log: sums == parent sums
TEST(CASGCPoolStatistics, FreshPoolStartsAtZero)
// first round on an empty pool: all eight == 0 (set, not nullopt)
TEST(CASGCPoolStatistics, PureCarriedShardsStayExact)
// gc_shards = 4; ten rounds publishing and dropping only blobs with n % 4 == 2: after each round sums == oracle,
// and the seal's blob_target_runs of shards 0, 1, 3 keep their parent keys
TEST(CASGCPoolStatistics, NewLeaderContinuesFromSeal)
// Gc a folds twice; Gc b steals the lease (stealLease) and folds a change: sums == oracle
TEST(CASGCPoolStatistics, OneBlobTwiceInAManifestCountsTwoReferences)
// manifest with blob 5 at paths f0 and f1: blob_references_payload_bytes 2*1005, blobs_referenced_payload_bytes 1005
TEST(CASGCPoolStatistics, DeferredRoundKeepsTheSums)
// pool with gc_fold_max_defer_rounds > 0: a deferring round writes no seal; the next folding round's sums == oracle
TEST(CASGCPoolStatistics, SealWithoutSumsGivesNull)
// after a round, rewrite the adopted seal without payload_sums under the same key (putRaw); next round: all eight nullopt
```

- [ ] **Step 2: Run to verify they fail** (build `<N>=4`, filter `CASGCPoolStatistics.*`). Expected: the new tests fail on `nullopt` sums; the goldens pass after the helper change.
- [ ] **Step 3: Implement** the sites listed under Files.
- [ ] **Step 4: Run to verify they pass, then the full gate**

Run: `--gtest_filter='CASGCPoolStatistics*:CASGCFold*:CASGCRebuild*'`, then `--gtest_filter='CAS*'` into `gtest_sums_task4_all.out`.
Expected: all pass. Check with `grep -a "FAILED\|PASSED" gtest_sums_task4_all.out | tail -5`.

- [ ] **Step 5: Commit** `CasGc.h`, `CasGc.cpp`, `gtest_cas_gc_pool_statistics.cpp`. Subject: `Carry pool payload sums through the CAS GC fold seal`.

### Task 5: Unknown causes, known flags, over-cap fallback in the round {#task-5}

**Files:**
- Modify: `CAS/Gc/CasGcPhaseNames.h:141-155`, `:244-249` (keys `retirements_matched`, `is_blob_sums_known`, `is_manifest_sums_known`), `:306-310` and `:384-389` (published and recorded lists of `reduce` and `statistics`).
- Modify: `CAS/Gc/CasGc.h`: `setFoldSealObjectCapForTest(uint64_t)` next to `:946`, member `uint64_t fold_seal_object_cap_for_test = 0;` next to `:1618`. `writePoolStatistics` (`:1573-1575`) takes `const PoolPayloadSums & sealed_sums`. Last-logged state `bool blob_sums_logged_known = true; bool manifest_sums_logged_known = true;`.
- Modify: `CAS/Gc/CasGc.cpp`:
  - `:5505-5546` reduce row: `retirements_matched` = sum over `result.retired_merge`.
  - `:5596-5606` `WriteFoldSeal`: `encodeFoldSealFittingSums(result.fold_seal, foldSealObjectCapForWrite())`. On `is_sums_dropped`, each group that was known before the encode takes cause `seal_over_cap`. Then `reportSumsTransitions(composed)`.
  - `:6180-6200` `writePoolStatistics`: `record_phase` adds the two flags from `sealed_sums`. It runs on every exit, as today.
  - `:1888` caller passes `folded.fold_seal.payload_sums`; `:7231` (rebuild) passes the rebuild seal's sums.
- Modify: `docs/en/operations/system-tables/cas_gc_log.md:180-190` (three rows).
- Test: `src/Disks/tests/gtest_cas_gc_pool_statistics.cpp`, `src/Disks/tests/gtest_cas_orphan_nomination.cpp`, `src/Disks/tests/gtest_cas_gc_log.cpp:2180-2243` (`kPublishedPhaseKeys`, `kRecordedPhaseKeys`).

**Interfaces:**
- Consumes: Task 4 `composed`, `StatisticsStepForTest::SealSums`; Task 1 `encodeFoldSealFittingSums`.
- Produces: `uint64_t Gc::foldSealObjectCapForWrite() const` (test cap or `foldSealCaps().object_cap`), used by Task 6. `void Gc::reportSumsTransitions(const ComposedSums & composed) noexcept`, which logs:
  ```
  CAS GC: the {blob|manifest} sums of the pool are unknown from generation {g} on, cause `{cause}`; `SYSTEM CAS GC REBUILD FORCE` restores them
  ```
  once per group per change from known to unknown, and sets the last-logged state from `isBlobSumsKnown` / `isManifestSumsKnown`.

- [ ] **Step 1: Write the failing tests**

```cpp
TEST(CASGCPoolStatistics, ForcedThrowInSealSumsKeepsFoldGoing)
// twin pools, one with a hook that throws on StatisticsStepForTest::SealSums: both rounds commit;
// the seal runs and ref_lives cursors of the twins are equal; the hooked pool's eight figures nullopt;
// is_blob_sums_known 0, is_manifest_sums_known 0; ScopedLogCapture("CasGc", "warning").count("`step_failed`") == 2
TEST(CASGCPoolStatistics, StopDuringSealSumsEndsTheRound)
// hook requests a stop and throws on SealSums: the round ends without a commit (as StatisticsFailureAfterAStopEndsTheRound, :1367)
TEST(CASGCPoolStatistics, SealOverCapWithSumsIsWrittenWithout)
// D13: pool A folds, S = size of its adopted seal; twin pool B with setFoldSealObjectCapForTest(S - 1) folds:
// B's seal has no sums, decodes, the round commits; both flags 0; one warning per group with `seal_over_cap`
TEST(CASGCPoolStatistics, UnknownSumsWarnOncePerChange)
// SealWithoutSumsGivesNull setup with log capture: one `parent_seal_without_sums` warning per group on the first round,
// none on two more rounds
TEST(CASGCPoolStatistics, KnownFlagsAreOneOnAHealthyRound)
// a normal round: WritePoolStatistics row is_blob_sums_known 1, is_manifest_sums_known 1;
// ReduceBlobReferences row retirements_matched 0
```

In `gtest_cas_orphan_nomination.cpp` (D14):

```cpp
TEST(CASGCPoolStatistics, MatchedRetirementMakesManifestFiguresNull)
// makeReadyFixture variant: the seeded seal's payload_sums = parent sums + the seeded edges' contribution
// (+10 references, +6 blobs, sizes 1). After the round: four manifest figures nullopt; blob figures == the test's count
// (4 blobs, 4 references); ReduceBlobReferences retirements_matched 6; one `matched_retirement` warning
```

Update `kPublishedPhaseKeys` / `kRecordedPhaseKeys` in `gtest_cas_gc_log.cpp` with the three keys.

- [ ] **Step 2: Run to verify they fail** (build `<N>=5`, filter `CASGCPoolStatistics.*:CASGCLog*`). Expected: missing keys and the seam fail to compile.
- [ ] **Step 3: Implement** the sites above. Docs rows in `cas_gc_log.md`:
  - `ReduceBlobReferences` | `retirements_matched` | Edges the orphan-manifest sweep retired that were still present. A nonzero value makes the manifest figures of the pool statistics unknown until `SYSTEM CAS GC REBUILD FORCE`.
  - `WritePoolStatistics` | `is_blob_sums_known` | 1 when the four blob figures of the fold seal are known.
  - `WritePoolStatistics` | `is_manifest_sums_known` | 1 when the four manifest figures of the fold seal are known.
- [ ] **Step 4: Run to verify they pass.** Filter `CASGCPoolStatistics*:CASGCLog*:CASOrphanNomination*`. Expected: all pass.
- [ ] **Step 5: Commit** the files above. Subject: `Report why CAS pool payload sums are unknown`.

### Task 6: Rebuild writes absolute sums and logs the drift {#task-6}

**Files:**
- Modify: `CAS/Gc/CasGc.cpp`:
  - `:6957` next to `shard_counts`: `std::optional<BlobSumsDelta> rebuild_blob_sums = BlobSumsDelta{}`. In `flush_shard` (`:6961-6978`), after `foldDeltasIntoGeneration`, `addShard(shard_counts[shard])` in `tryStatisticsStep("the blob sums of a shard", …)`. Bytes accumulate over every flush; `shard_counts` keeps its per-flush reset.
  - Owner loops `:7086-7119`: per-namespace `ManifestSumsDelta` through `add(+1, *figures)`, merged into `std::optional<ManifestSumsDelta> rebuild_manifest_sums` after the loops in `tryStatisticsStep("the manifest sums", …)` (D11).
  - Before `:7193` `validateFoldSealForWrite`: `composeSealSums(zeroPoolPayloadSums(), rebuild_blob_sums, rebuild_manifest_sums)` in `tryStatisticsStep("the seal sums", …)` into `seal.payload_sums`. Encode through `encodeFoldSealFittingSums(seal, foldSealObjectCapForWrite())`.
  - Drift: set `bool prior_seal_is_adopted = true` at `:6716` only. After the seal write, when it is true: one `LOG_INFORMATION` per figure whose `prior_seal->payload_sums` value is set and differs:
    ```
    CAS GC rebuild: `{figure}` was {parent} in the adopted fold seal and is {rebuilt} after the rebuild. On a busy pool the two differ because the rebuild reads owners at a later point than the last fold
    ```
- Test: `src/Disks/tests/gtest_cas_gc_rebuild.cpp`, `src/Disks/tests/gtest_cas_gc_pool_statistics.cpp`.

**Interfaces:**
- Consumes: Tasks 3-5 (`composeSealSums`, `foldManifestEdges` figures, `foldSealObjectCapForWrite`, `writePoolStatistics(…, sealed_sums)`).
- Produces: a rebuild seal with all eight figures known, unless a step failed or the cap dropped them.

- [ ] **Step 1: Write the failing tests.** Scenario-style fixtures in `gtest_cas_gc_rebuild.cpp` need an oracle of their own: a local `oracleSums(Backend &, Layout &, const std::vector<ManifestId> & owned)`.

```cpp
TEST(CASGCRebuild, RebuildWritesAbsoluteSums)
// gc_shards 2; committed and precommit owners with sized blobs and inline files; setRebuildEdgeBudgetForTest(3)
// so each shard flushes several times; runRebuildRound(true, {}, nullptr, {}): adopted seal sums == oracle
TEST(CASGCRebuild, RebuildRestoresKnownSums)
// a seal without sums (putRaw as in SealWithoutSumsGivesNull), a round gives nullopt, a rebuild gives == oracle,
// the next regular round after one more change == oracle
TEST(CASGCRebuild, RebuildLogsTheDriftOfEachKnownFigure)
// adopted seal rewritten with blob_references + 5 (putRaw); rebuild with ScopedLogCapture("CasGc", "information"):
// one line naming `blob_references`; no line for the seven equal figures
```

Extend `CASGCPoolStatistics.SealWithoutSumsGivesNull` into `SealWithoutSumsGivesNullUntilRebuild`: after the `NULL` rounds, `runRebuildRound(true, …)`, then every figure == oracle.

- [ ] **Step 2: Run to verify they fail** (build `<N>=6`, filter `CASGCRebuild*:CASGCPoolStatistics.SealWithoutSums*`).
- [ ] **Step 3: Implement** the sites above.
- [ ] **Step 4: Run to verify they pass.** Filter `CASGCRebuild*:CASGCRebuildRound*:CASGCPoolStatistics*:CASRebuild*`. Expected: all pass.
- [ ] **Step 5: Commit** the three files. Subject: `Write absolute payload sums in the CAS GC rebuild`.

### Task 7: Exposure: head, metrics, `system.cas_gc`, `cas-inspect` {#task-7}

**Files:**
- Modify: `CAS/Formats/CasFoldStatsFormat.h` (`FoldStatsHead`: six new optionals after `blob_references`), `CAS/Formats/CasFoldStatsFormat.cpp:49-64` (`kHeadCounts`, same order).
- Modify: `CAS/Gc/CasGcStatistics.h` / `.cpp:36-90`: `continueFrom` keeps the shard lines and leaves the head's two totals as the caller gave them (premise 2). Update its doc comment.
- Modify: `CAS/Gc/CasGc.cpp:1857-1886` and `:7215-7231` (collection steps): all eight head figures from the written seal's `payload_sums`.
- Modify: `CAS/CasDiskMetrics.cpp:78-94` (descriptions: six new, the two count texts reworded).
- Modify: `CAS/Tools/CasInspect.cpp:342-375` (`renderFoldSeal`: a `payload_sums` object, `null` for an unset figure).
- Modify: `docs/en/antalya/cas/operations/monitoring.md:357-381` (table rows for the six metrics, new text for the two count rows).
- Modify: `tests/queries/0_stateless/05821_cas_gc_table.reference` (six columns after `blob_references`), `tests/queries/0_stateless/05824_cas_pool_statistics_metrics.sh` and `.reference` (six `ARRAY JOIN` rows).
- Test: `src/Disks/tests/gtest_cas_fold_stats_format.cpp`, `gtest_cas_gc_statistics.cpp:61-192`, `gtest_cas_gc_pool_statistics.cpp:572-648`, `:1399-1422`, `gtest_cas_disk_metrics.cpp:31-53`, `:86-…`, `gtest_cas_inspect.cpp`.

**Interfaces:**
- Consumes: the adopted seal's `payload_sums` (Tasks 4-6).
- Produces: metrics `CASBlobsReferencedPayloadBytes`, `CASBlobReferencesPayloadBytes`, `CASManifestsOwned`, `CASManifestsOwnedStoredBytes`, `CASInlineFiles`, `CASInlinePayloadBytes` (names from `poolMetricName` = `CAS` + `pascalCase(key)`); `Nullable(UInt64)` columns of the same keys in `system.cas_gc`.

Descriptions (`poolMetricDescription`):

| Key | Text |
|---|---|
| `blobs_referenced` | Blob keys of the pool with at least one surviving reference at the last adopted GC fold. Absent until a rebuild after a fold that could not keep it exact. |
| `blob_references` | Surviving references to blobs at the last adopted GC fold of the pool, one per file entry of a manifest. Absent like `blobs_referenced`. |
| `blobs_referenced_payload_bytes` | Payload bytes of the blobs with at least one surviving reference, blob header excluded, at the last adopted GC fold. |
| `blob_references_payload_bytes` | Payload bytes summed over surviving references: a blob referenced twice counts twice. At the last adopted GC fold. |
| `manifests_owned` | Part manifests whose owner the last adopted GC fold applied and has not released. |
| `manifests_owned_stored_bytes` | Stored bytes of those part manifests. |
| `inline_files` | Files stored inline in those part manifests. |
| `inline_payload_bytes` | Bytes of the files stored inline in those part manifests. |

- [ ] **Step 1: Write and update the tests**
  - `CASFoldStatsFormat.PayloadSumsRoundTripInTheHead`: the six keys encode and decode; unset stays unset.
  - `CASGCPoolStatistics.HeadShowsTheSealFigures`: after a round, all eight head figures == `adoptedSums(s)`, and `poolStatisticsMetrics` has the six new metric names with those values.
  - `CASInspect.RendersPayloadSums`: a seal with `manifests_owned = 4` only renders `"manifests_owned":4` and `"inline_files":null`.
  - Flip to known, equal to `s.referenced()`: `CarriedShardKeepsItsLineAndAnUnknownShardHidesTotals` `:604-605`, renamed `CarriedShardKeepsItsLineAndTheSealKeepsTheTotals`; `RegainedLeaseDoesNotReuseTheHeldSnapshot` `:648`; `LeaderWithoutAHeldSnapshotReadsNoObject` `:1422`. The shard-line assertions stay.
  - `gtest_cas_gc_statistics.cpp`: `ReducedShardsTakeTheNewCountsAndSetTheTotals` becomes `ReducedShardsTakeTheNewCounts` (no totals); `CallerTotalsAreOverwritten` becomes `CallerTotalsAreKept`; delete `TotalsAreHiddenWhenTheSumOverflows` (no sum left); remove the totals lines of `UnknownShardHidesTheTotalsButNotTheOtherShards`, renamed `UnknownShardIsUnknownAndTheOthersAreNot`, and of `HeadOnlySnapshotIsNotCompleteAndIsRefusedAsAParent`.
  - `fullHead()` in `gtest_cas_disk_metrics.cpp` sets the six fields; the expected metric map gains six entries.
- [ ] **Step 2: Run to verify they fail** (build `<N>=7`, filter `CASFoldStatsFormat*:CASGcStatistics*:CASGCPoolStatistics*:CASDiskMetrics*:CASDiskStatisticsMetrics*:CASInspect*:CASDisksTable*`).
- [ ] **Step 3: Implement** the sites above. Monitoring rows: one row per metric in the table at `monitoring.md:357-375`, wording from the descriptions table. "Absent when": `No statistics, or the figure is unknown: see [unknown sums](#pool-statistics-unknown-sums)`. Task 9 writes that section; the anchor resolves once Task 9 lands.
- [ ] **Step 4: Run to verify they pass.** Same filter. Expected: all pass, including `CASDiskMetricsDocs.EveryMetricHasARowInThePoolStatisticsSection`.
- [ ] **Step 5: Lead runs the two stateless tests** `05821_cas_gc_table` and `05824_cas_pool_statistics_metrics` against the build of this commit (D16).
- [ ] **Step 6: Commit** the files above. Subject: `Show CAS pool payload sums in system.cas_gc and metrics`.

### Task 8: Rebuild equals incremental; stateless test against `fsck` {#task-8}

**Files:**
- Test: `src/Disks/tests/gtest_cas_gc_rebuild.cpp`.
- Create: `tests/queries/0_stateless/<NNNNN>_cas_gc_payload_sums_equal_fsck.sh` and `.reference`, through `./tests/queries/0_stateless/add-test cas_gc_payload_sums_equal_fsck.sh`.

**Interfaces:**
- Consumes: everything above.

- [ ] **Step 1: Write the gtest**

```cpp
TEST(CASGCRebuild, RebuildEqualsIncrementalAfterChurn)
// gc_shards 4, setRebuildEdgeBudgetForTest(5). 30 rounds with a fixed seed (std::mt19937_64{20261215}):
// each round picks adds (committed and precommit, sized blobs with sharing, inline files), promotes, releases,
// and every tenth round a namespace removal. After the churn, one quiet round, then incremental = adoptedSums.
// runRebuildRound(true, ...): rebuilt == incremental for all eight figures, and both == oracle.
```

- [ ] **Step 2: Run it** (build `<N>=8`, filter `CASGCRebuild.RebuildEqualsIncrementalAfterChurn`). Expected: PASS. A failure is a real defect of Tasks 2-6: debug it with superpowers:systematic-debugging, do not relax the test.
- [ ] **Step 3: Write the stateless test.** Model the disk setup on `05824_cas_pool_statistics_metrics.sh:15-33`. Tag `no-fasttest`. Script:
  1. Tables `t1`, `t2` on the CAS disk with `old_parts_lifetime = 0`. Three inserts into each.
  2. `OPTIMIZE TABLE t1 FINAL`, `ALTER TABLE t1 UPDATE s = concat(s, 'x') WHERE a % 2 = 0 SETTINGS mutations_sync = 2`, `SYSTEM STOP MERGES t1`, `SYSTEM STOP MERGES t2`.
  3. `DROP TABLE t2 SYNC`.
  4. Wait until `system.parts` shows no inactive part of `t1`: a bounded shell loop of `sleep 0.5`, 120 tries.
  5. `SYSTEM CAS GC RUN '<disk>'` twice.
  6. Read `blob_references_payload_bytes`, `blobs_referenced`, `blob_references` from `system.cas_gc` and the same fields from `SYSTEM CAS FSCK '<disk>'` (`--format TSVWithNames`, as in `05020_cas_fsck.sh:53`). Print `<field> known equal` per field.
  
  Reference: three lines `<field>\t1\t1`.
- [ ] **Step 4: Full gtest gate.** Filter `CAS*` into `gtest_sums_task8_all.out`. Expected: no `[  FAILED  ]` line.
- [ ] **Step 5: Lead runs the new stateless test** and `05020_cas_fsck` (D16).
- [ ] **Step 6: Commit** the gtest file and the two new test files. Subject: `Test CAS payload sums against a rebuild and against fsck`.

### Task 9: User docs {#task-9}

**Files:**
- Modify: `docs/en/operations/system-tables/cas_gc.md:63` (the six columns in the list, and their unknown rule).
- Modify: `docs/en/antalya/cas/operations/monitoring.md:355-381` (section "Counts of the pool"): replace the paragraph "Bytes after deduplication are not in the statistics…" and the per-shard paragraph. Add sections `### Byte figures {#pool-statistics-bytes}` and `### Unknown sums {#pool-statistics-unknown-sums}`.

Content, point first, no invariant tags, no spec references:
- What the eight figures count, with the identities `CASBlobReferencesPayloadBytes / CASBlobsReferencedPayloadBytes` = deduplication by bytes, and stored blob bytes = `CASBlobsReferencedPayloadBytes + CASBlobsReferenced * <blob header length>`.
- They are kept in the fold seal and survive a restart and a change of leader.
- Table "how ownership changes move the manifest figures": the six rows of the spec's transition table, plus the row "unfinished part skipped as dead whose manifest lands later, then is removed: the manifest figures read low by one until a rebuild".
- Unknown: each cause word as it appears in the warning, what triggers it, and that `is_blob_sums_known` / `is_manifest_sums_known` of the `WritePoolStatistics` row in `system.cas_gc_log` show the state.
- Rebuild cost: `SYSTEM CAS GC REBUILD FORCE <disk>` (link `/antalya/cas/operations/debugging#sql-gc-rebuild`). It runs as the next GC round (`trigger = 'Rebuild'`). The round condemns nothing; the deletion pipeline starts over, and reclaim waits until later rounds and the intent and orphan-manifest sweeps find the garbage again. Take the effects from `rebuildBaselineBody` (`CasGc.cpp:7242-7245`: `manifest_sweep_cursor`, `intent_sweep_cursor` reset) and state only what the code does.
- Upgrade: the figures stay `NULL` until every server that can lead GC runs this version and one `SYSTEM CAS GC REBUILD FORCE` has run. One round by an older leader makes them `NULL` again.
- A rebuild logs the difference to the last fold per figure, at information level.
- Limits: payload bytes exclude the blob header; the inline split depends on the writer version; two disks on one pool show the same pool figures, so do not sum them across disks.

- [ ] **Step 1: Write the docs.**
- [ ] **Step 2: Check anchors and the docs tests.** Every new header has `{#…}`. Run `--gtest_filter='CASDiskMetricsDocs*:CASGCLog*'` (rebuild not needed unless code changed; reuse the Task 8 binary). Expected: pass.
- [ ] **Step 3: Commit** the two pages. Subject: `Document CAS pool payload sums and how a rebuild restores them`.

### Task 10: Measure `ReduceBlobReferences` before and after `BlobDelta` grows (lead runs) {#task-10}

**Needs the lead:** a yardstick run (`utils/cas-yardstick`) on two builds.

- [ ] **Step 1:** Build `clickhouse` at the parent of the Task 2 commit and at the Task 2 commit.
- [ ] **Step 2:** Run the same yardstick workload on each build, three times.
- [ ] **Step 3:** From `system.cas_gc_log`, take the `PhaseFinish` rows of `ReduceBlobReferences`. Report per build: median duration, the sum of `phase_metrics['reduce_wait_us']`, and the rounds counted. One metric (median duration, milliseconds) decides.
- [ ] **Step 4:** Explain any gap over noise from code (memory traffic of the sort over 72-byte rows), not from a setting sweep. Record the figures in the review of the branch.

---

## Self-review {#self-review}

| Spec section | Task |
|---|---|
| Wire format, reservation, over-cap fallback | 1, 5 (round), 6 (rebuild) |
| Where each delta is computed: reducer | 2 |
| Where each delta is computed: intake, staging, clamp, abort | 4 |
| Composition, invariant | 3, 4 |
| Crossings in shards that are not reduced | 4 (`PureCarriedShardsStayExact`) |
| Starting values and unknown | 3, 4, 5 |
| No throw into the fold | 4 (steps), 5 (`ForcedThrowInSealSumsKeepsFoldGoing`, `StopDuringSealSumsEndsTheRound`) |
| Rebuild | 6 |
| Exposure | 7 |
| Tests (all named) | 1-8 |
| Amendment 1 (eight figures) | 1, 3, 7 |
| Amendment 2 (flags, warning, causes) | 5 |
| Amendment 3 (`retirements_matched` row) | 5 |
| Amendment 4 (drift line) | 6 |
| Amendment 5 (late-body row) | 4 (test of the limit), 9 (docs row) |
| Amendment 6 (rebuild cost) | 9 |
| Amendment 7 (two tests) | 8 |
| Measurement | 10 |

Name check: `PoolPayloadSums`, `encodeFoldSealFittingSums`, `EncodedFoldSeal::is_sums_dropped`, `readU64StringOrUnknown`, `ManifestFigures`, `ManifestSumsDelta`, `BlobSumsDelta::addShard`, `composeSealSums`, `ComposedSums`, `SumsUnknownCause`, `zeroPoolPayloadSums`, `isBlobSumsKnown`, `isManifestSumsKnown`, `StatisticsStepForTest::SealSums`, `foldSealObjectCapForWrite`, `setFoldSealObjectCapForTest`, `reportSumsTransitions` are used with one spelling in every task.
