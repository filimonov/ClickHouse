# Task 1 review: `MountIncarnation` bound to a pool open {#task-1-review}

Commit `fcb039724a3e` (parent `7c5228c9d7cd`), worktree `cas-pr1`. Read-only review. No tests rerun; gate logs read.

- **Spec compliance: ✅**
- **Quality: approve.** Two Minor PROSE findings, batch them into the deferred docs fixes. No CODE/TEST findings.

| Severity | CODE/TEST | PROSE |
|---|---|---|
| Critical | 0 | 0 |
| Important | 0 | 0 |
| Minor | 0 | 2 |

## Binding requirements checked against the code {#binding-requirements}

| Requirement | Verdict | Evidence |
|---|---|---|
| Copy-only value, minted only by `Pool` | ✅ | `CasMountIncarnation.h`: copy ctor `noexcept = default`, copy assignment deleted, private 3-arg ctor, `friend class Pool`. The user-declared copy ctor suppresses the implicit default ctor, so there is no default origin. No move ctor is declared, so moves copy; that is correct for a shared_ptr plus two scalars. |
| One `MountDomain` per open, kept across self-remount | ✅ | `Pool::mount_domain` is a `const std::shared_ptr<const MountDomain>`, initialised in the `Pool` ctor from `config.read_only`. The member is declared after `config`, so the init order is correct. `tryRemountOnce` cannot reassign a `const` member, so retention across self-remount holds by construction. Every open path sets `read_only` before `new Pool`: `open`, `openForMigration` (forced `true`) and `openForDecommission` (forced `false`). |
| Compared by address | ✅ | The defaulted `operator==` compares the `shared_ptr`s by `get()`. `belongsTo` compares `domain.get() == &candidate`. Each capture holds the tag alive, so its address cannot be reused. |
| Capture order: sample once, hook, pair, validate the original | ✅ | `captureMountIncarnation` passes `mount_runtime.fenceGeneration()` to `finishCapture`, which runs the hook, reads `liveEpochPair`, calls `checkFenceOrThrow(generation)` and never resamples. The old `mount_requests.admit().generation()` was `fence.generation()` (`CasRequests::admit`), so the sampled value has the same semantics. |
| Memory ordering of the read side | ✅ | Every load is acquire: the state in `fenceGeneration`, both epoch atomics in `liveEpochPair`, and the deadline and state in `readFence`. Later loads therefore cannot move above the epoch loads. The two cases: (a) sampling an armed `G` synchronises with the arm, which `tryRemountOnce` and startup both perform after `setLiveWriterEpoch`, so the pair read is at least `G`'s pair. (b) A newer pair read synchronises with its release store, which follows the step-zero trip, so validation sees the trip and refuses. A rearm in between can never produce a mixed result. |
| No integer bridge or default origin | ✅ | The only projection is `incarnation.generation()` into the existing `checkFenceOrThrow(uint64_t)` in the staging finalize callback. The plan allows this for an existing lower-level check. |
| No new mutex across I/O | ✅ | No lock added. `finishCapture` holds none while the hook runs. |
| Packed fence unchanged | ✅ | `CasMountRuntime.{h,cpp}` are not in the diff. The bit layout, acquire-release transitions and conditional rearm are as described in the report. |
| Temporary transaction friendship | ✅ (see note) | `friend class DB::ContentAddressedTransaction` is class-wide. It is used at exactly one site: `writeFile`'s S3 branch calls the newly private `captureMountIncarnation`. Its removal is owned by the storage-gate task: plan step "Use the new storage gate for the existing staging capture at open, remove transaction capture friendship". It is narrow in use but not in mechanism, which is acceptable for an adapter with a named removal owner. That task's absence check must cover this `friend` line. |
| Fixture friend surface | ✅ | `tests::MountAccess` has `capture`, `adopt`, `open` (= `gc_requests`, matching `openRequests`), `backend`, `mount` and `lease`, as the brief lists. `adoptEvidence` is still public on this parent, so `adopt` is a plain forwarder. The plan narrows it later. |
| Commit hygiene | ✅ | The subject matches the brief, with `Signed-off-by`. The working tree equals `fcb039724a3e` for all six paths. `git status --untracked-files=no` is now clean, so the index concern in the report has been resolved since. |

## Test: does `CASPoolRemount.CaptureSpanningRearmCannotMixEpochs` force the rearm? {#test-forcing}

Yes. The hook runs inside `finishCapture` after the generation is sampled (it is the parameter) and before `liveEpochPair`. The worker parks there on `ManualBarrier`. The main thread asserts entry (`waitUntilArrived`), fences out the slot, then runs `tryRemountOnce`. It asserts an actual rearm: `fenceGeneration() > second.generation()` and `liveWriterEpoch() == second.writerEpoch() + 1`. It releases from `SCOPE_EXIT` and joins via `worker.get()`. No sleeps. Positive controls bracket the race: `second == capture(*store)` before, and `current` with the successor pair after.

How each regression would fail the test:
- Resampling the generation after the hook makes the capture succeed with the new values, so `code == 0` and `captured` is set.
- Skipping validation, or checking only "fence held", yields a mixed capture, so `captured` is set.
- A per-capture tag (instead of per-open) fails `EXPECT_EQ(second, capture(*store))`.
- Comparing counters only (no tag) fails `EXPECT_NE(first, second)`.

That inequality is not vacuous: the `ASSERT_EQ` on generation and epochs guarantees equal counters. Using `this` as identity would likely collide, because the first pool is freed and the second has the same size.

A barrier timeout throws `CORRUPTED_DATA` into `code`, so a hung schedule cannot pass as 210. Code 210 is `NETWORK_ERROR`, the code of `throwCasTransientUnavailable`, which `checkFenceOrThrow` uses.

Sanitizer sweep: the diff adds no `EXPECT_THROW` / `EXPECT_ANY_THROW` / `LOGICAL_ERROR` expectations.

Not asserted, and not a finding:
- That `current` and `second` share a domain across remount. A `const` member guarantees it at compile time.
- `belongsTo`. It has no caller yet; later tasks consume it.

## Gate evidence (read, not rerun) {#gate-evidence}

- Red `cas_t01_red_26puDD.log`: compile failure at `static_assert(!std::is_copy_assignable_v<MountIncarnation>)` and missing `generation` / `epochs`. This is the expected red.
- Green `cas_t01_green_MWnnOh.log`: both focused names `OK`.
- Release `cas_t01_release_JLkhYM.log`: `5780 tests from 415 test suites ran`, `PASSED 5780`, 2 disabled. This equals baseline 5,778 + the new case + the staging control. The logs record `HEAD=7c5228c9d7cd` because gates ran on the dirty tree before commit. Edit mtimes (18:28:57) precede the green (18:31) and release (18:33) runs, and the tree matches the commit.

## Findings {#findings}

### M1 · Minor · PROSE · IMPRECISE: friend comment names a component the tree does not have {#m1}

`CasPool.h`, `Pool` private section, the comment above `friend class DB::ContentAddressedTransaction`: "S3 staging captures directly until the storage gate supplies its admission."

"The storage gate" is a design-doc term with no symbol in the tree, so a reader cannot find what it refers to. The "until" framing also describes transient state. Say what the grant is for, e.g. "S3 staging mints its own origin for the upload key and the finalize recheck." The line is removed with the friendship in the storage-gate task, so batch rather than fix now.

### M2 · Minor · PROSE · IMPRECISE (omission): `MountIncarnation` has no header contract {#m2}

`CasMountIncarnation.h`, `class MountIncarnation`. The old aggregate's doc line ("The live incarnation at one instant...") was deleted and nothing replaced it. The non-obvious parts are not stated at the declaration:
- copy assignment is deleted so a bound origin can never be overwritten in place by a newer one;
- equality includes the per-open tag, so equal counters from two opens differ;
- only `Pool` mints it, and only after validating the sampled generation.

One or two lines in the header would surface this at call sites. The `MountDomain` comment is adequate.
