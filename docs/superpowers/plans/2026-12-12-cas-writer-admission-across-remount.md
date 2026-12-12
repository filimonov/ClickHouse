---
description: 'Task-by-task plan for keeping CAS writer admission and replies bound to one mount across self-remount.'
sidebarTitle: 'CAS writer admission plan'
slug: /superpowers/plans/cas-writer-admission-across-remount
title: 'CAS Writer Admission Across Self-Remount Implementation Plan'
doc_type: 'reference'
---

# CAS Writer Admission Across Self-Remount Implementation Plan {#cas-writer-admission-across-self-remount-implementation-plan}

**Goal** — Keep work admitted before a self-remount from borrowing the successor’s authority, publishing unprotected content, removing a replacement or installing stale replies.

**Architecture** — `Pool` issues an immutable per-open identity, fence generation and live epoch pair. Storage binds each operation once. Transactions, builds, ledger operations, cleanup and callbacks inherit that origin. The engine checks each request attempt and the owner checks the original target before installing a reply. The successor recovers durable history independently.

The controller reads this plan at `/home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/plans/2026-12-12-cas-writer-admission-across-remount.md`. The [binding design](/home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/specs/2026-12-12-cas-writer-admission-across-remount-design.md) defines the contracts, inventory rows 1–66 and acceptance criteria. Use the source locations below for this branch. Run `superpowers:subagent-driven-development` in order, with one self-contained brief per task.

## Global Constraints {#global-constraints}

- Use only `/home/mfilimonov/workspace/ClickHouse/cas-pr1` for implementation. The dedicated branch `fix/antalya-26.8/cas-writer-admission` is already created for this work. It starts at `7c5228c9d7cd` with 44 commits cherry-picked over the PR 3076 tip `7e36707c88cb`. Preserve those commits, their regressions and positive controls, PRs 3000 and 3076 including GC batch deletes, and unrelated work including untracked files. Each numbered task is part of this one branch. Add new commits only. No rebase, amend, force push, branch creation, push or PR edits.
- Use only `build/` for release and benchmark compilation, `build_asan/` for ASan + UBSan and `build_fast/` for the Fast compile. Use the locked commands below, with no `-j`. Read `df -h /home` before building and stop below 120 GiB free. Log all build and test output in the respective build directory. Have a separate subagent analyze each log and return only a concise summary.
- Require the release gate for every task. Run ASan + UBSan and Fast at each phase end and again before final review. The base gtest filter is `CAS*:S3BulkDeleteFallback*`. Include every explicitly named test outside it on affected tasks, phases and the final tip. Compile the CAS benchmark in release without running it. The local and post-push schedule below implements the controller’s ruling on the design’s validation matrix.
- Use hooks, barriers and controlled clocks so every thread schedule gives the same verdict. Never sleep to force ordering. Preserve the release and `DEBUG_OR_SANITIZER_BUILD` arms of every logical-error check.
- No edits to `WriteBufferFromS3`, `copyS3File`, `S3ObjectStorage`, multipart handling, `DiskObjectStorageTransaction.cpp`, `WriteBufferInlineOrBlob.cpp` or `DataPartsExchange.cpp`. Use Allman braces. Explain why in comments without history or task references. Describe a logical error as an exception. Preserve generated documentation regions, frontmatter and explicit heading anchors.
- Keep the `26.6.4` format, blob `HEAD` before `PUT`, envelopes, log order, checkpoint and lease protocols, retries and read-backs. Manifest create still skips `HEAD`. No new store calls, settings or transport changes. Hold no new mutex across I/O. Preserve GC eligibility, cross-process takeover and same-mount namespace semantics. No data migration or performance work.
- Preserve `WriteSettings`, request budgets, stop/query causes and existing removal serialization. Fail closed. A new generation or epoch sample may veto or diagnose only. Never serialize an origin, manufacture one from counters or retry old work with new authority.
- Every continuation validates the original admission and target identity immediately before install under the target lock or exclusive ownership. A refused install gets no acknowledgment. An already checked request can land late with its original key, bytes, precondition and deletion proof.
- Use backticks for literal SQL, type, function and log names. Use bare function names in prose. Keep temporary work in the worktree’s `tmp/`, with build and test logs in their respective build directories.

## Source locations on `7c5228c9d7cd` {#source-locations}

Use the file abbreviations in the design’s Context table. These are starting lines in `cas-pr1`. Resolve each symbol again on the current task parent. Attach the matching rows to the brief. The transaction, part facade, build, ledger, plain objects, mount runtime, server root, ref catalog, checkpoint and decommission implementations retain their design locations.

| Design area | Starting locations and changes to follow |
|---|---|
| Identity and admission | `Pool/CasPool.h:376,552,833–846`, `P:207–241,449–471,657–658,695–704`, `M:1286–1337` and `T:1252`. Diagnostics use `M:1354` and `src/Storages/System/StorageSystemContentAddressedMounts.cpp:192`. |
| Startup, sender, relink | `M:929–939,2245–2276,2367–2406,2440–2518`. The staging control is `$U/gtest_cas_s3_staging.cpp:1037`. |
| Request gates | `Q:104–144,522–548,872–889,916–954,1247,1369–1411,1640–1661`. Include both `removeManyByConditional` overloads and the capability probe alongside `removeManyWriteOnce`. |
| Pool lifecycle and duties | `P:1065,1230,1289,1393,1532–1801,1838,1888,1928,1969–1991`. Step zero trips at `P:1539` and checks terminal intent at `P:1543`. Manifest reads and plain objects use `P:1418,1995,2102–2127`. |
| Ref delegation and installation | `P:2230–2274,2280–2356,2380–2392,2405–2436,2463`, `Pool/CasRefLedger.h:835–894` and `L:4187–4245,4501–4536,4850–4917`. |
| Bootstrap and ownership, rows 48–52 | `P:585–590,618,626,707,784,907,970,1665` and `Backend/CasProbe.cpp:119–155,210,366,443`. Preserve the pinned batch capability and independently authorized probe keys. |
| GC lease, heartbeat and reconciliation, rows 53–55 | `G:1564,1665,6189,6677,6857,6879,6898,7014,7059–7098`. Follow the regular and rebuild paths separately. |
| GC intents, artifacts and adoption, rows 56–58 | `G:3157–3163,3422,3453,5385,5560,6484,6693`, `Gc/CasBlobInDegree.cpp:470,495` and `G:2099–2123,2198,6707`. |
| Deletes and janitor, rows 59–63 | `G:964–984,1044–1060,1173–1321,1937` for intent and conditional blob batches, `G:2295,5838,5879,5952` for prefixes, `G:2351,2392–2425,5206` for manifests, `G:619–649,5632–5837` for covered logs and snapshots, `G:167–187,484–572` for janitor work. |
| Control, migration and repair, rows 64–66 | `Tools/CasMigratePool.cpp:240,267,364–378,511,568,725–735,831,956`, `Tools/CasFsck.cpp:944,1546,1952,2009–2034`. Check the operator retry path at `src/Interpreters/DatabaseCatalog.cpp:1662–1700,1785`. |

## Review Focus {#review-focus}

1. A previously emptied transaction opened again after rearm must refuse the first new decision, even if its overlay has no entries. Task 26 tests `EmptyOverlayKeepsItsOrigin`.
2. A stale follower and a fresh reader requesting the same manifest must never share a mutable fill or lose the fresh view to a late erase. Task 20 tests `OldFillAndEraseCannotTouchNewView`.
3. If an earlier part is already durable when the mount changes, the next part must stop and compensation must leave replacements alone. Task 30 tests `SecondPartCannotBorrowSuccessorAfterFirstCommit`.
4. A second distinct intent can leave two possibly submitted bodies even after one settles. Task 15 tests `MultipleIntentsKeepBothBodiesAfterSettlement`.
5. A repeated token can let a checked old delete land, but its delayed reply must never authorize another operation. Task 31 tests `HeldDeleteUsesExactlyTheObservedToken`.

---

## Files and handoffs {#files-and-handoffs}

Source, fixture and product documentation paths are relative to the implementation worktree. The spec, plan, model evidence and shared lock use the absolute paths given here. Expand brace lists literally. `C`, `U` and `D` below are the path roots in task file lists. A paired `.{h,cpp}` lists the declaration and implementation. Production files are modified unless marked **Create**. Only Task 51 edits product documentation.

| Files under `$C` | Responsibility |
|---|---|
| New `Pool/CasMountIncarnation.h`, `Pool/CasMountRequests.h` | Copy-only origin, per-open domain and restricted request facade |
| `Pool/CasPool.{h,cpp}`, `Backend/CasRequests.{h,cpp}` | Minting, request planes, delegation, queues, sequence ownership and physical gates |
| `ContentAddressedMetadataStorage.{h,cpp}`, `ContentAddressedTransaction.{h,cpp}` | Lifecycle, storage snapshot, receiver, transaction binding, staging and callbacks |
| `Pool/CasRefLedger.{h,cpp}` | Name slots, birth, recovery, append lane, snapshots, sweep and terminal removal |
| `Pool/CasPartWriteTxn.{h,cpp}`, `Parts/PartFolderAccess.{h,cpp}` | Build and proof ownership, exact ref operations, prepared writes and views |
| `Pool/CasManifestReader.{h,cpp}`, `Pool/CasPlainObjects.{h,cpp}` | Immutable decode and verbatim objects |
| `Pool/CasMountRuntime.{h,cpp}`, `Pool/CasServerRoot.{h,cpp}` | Fence, registry, driver, renewal and staging sweep |
| `Tools/CasDecommission.cpp`, `Gc/CasOrphanManifestSweep.{h,cpp}` | Admin-claim drain and independent GC sweep |
| `Gc/CasGc.cpp`, `Tools/CasFsck.cpp`, `Tools/CasMigratePool.cpp` | Keep separate caller authority when restricting access |

Task-local signatures omit `DB::Cas::` where unambiguous. `Origin` means `const MountIncarnation &`. `BuildOps` means `std::function<std::vector<RefOp>(const RefTableState &)>`. The `RootMutationOrigin` parameter is named `source`. Preserve all trailing defaults, qualifiers and unlisted parameters from the pinned headers. Copy origins into retained objects and closures. Never retain a reference argument. Use construction, `emplace` and move construction of owners where assignment of the value is deleted.

## Adapter rules and fixture ownership {#adapter-rules-and-fixture-ownership}

Keep every implementation commit buildable. The task that first changes a contract owns its declarations, definitions, injections, callers, test seams and changed refusal expectations together. Search the current tree before dispatch and reconcile it with the task’s file list. Add any missed path to **that task’s** brief before it starts. A discovery during review goes back to the owner for a new corrective commit and renewed gates. Never set aside a broken caller for the audit.

- Introduce the explicit overload first. Only an unconverted outer production entry may temporarily forward its existing signature. Capture once through its owning pool at entry, retain existing vetoes and name the last consumer and removal task in the brief. The ledger cannot mint. A migrated path, retained callback or fixture must always select the explicit overload. No integer bridge, default origin, stale-epoch grant or missing-origin branch. Isolate any transitional source representation from admitted work. Close only the enumerated unused overloads in the later API tasks.
- The ledger and pool handoffs in Tasks 4–11 must accept the origin all the way to the new boundary, including the still-unconverted mutable, removal and detached routes. Pass the saved value through those internal signatures immediately, even when a later task will add stronger checks. Project `generation` only for an existing lower-level check. Bind builds in Task 12, part calls in Tasks 20–23 and 35, storage in Tasks 3 and 24–25, transactions in Tasks 26–35, admin in Task 41 and scheduled work in Task 43. Remove unused source, facade and pool adapters in Tasks 46, 47 and 50 respectively.
- Test callers listed for a contract migrate when it first changes. A repeated file means a different contract. Use `tests::MountAccess` in `$U/cas_test_helpers.h` to capture from a real pool before the simulated actor’s first decision. Save the value across waits and handoffs. A genuinely new actor can capture anew. Keep raw planes behind fixture access for setup, fault injection and observation only. Use explicit test operations for `casUpdate` and `casAdmitEntry`. Keep allocation injection and hooks. Direct epoch setters are for fixed setup only. Never mint across a setter change. Use `tryRemountOnce` for duty retirement.
- Keep publisher helpers distinct from GC, rebuild, recovery and inspection. Preserve event and request counts, hash membership, omitted listings, streaming limits, exact tokens and immutable-key evidence. Mechanical fixture conversions run the existing tests. Add a failing case only for a production invariant or a compile-time boundary.

**Thread protocol.** Use `ManualBarrier`, one-shot hooks, controlled clocks and bounded waits. Assert entry. Signal the competing action, assert actual trip, rearm or refusal, release from a scope guard and join all actors. Never re-enter a blocked capture, wait under a needed lock or wait for a remount that is joining the parked actor. For each order include a live positive control. Journal original domain, generation, epoch, life, sequence, key, bytes and tokens separately from submission, application, response and install. Measure the subject’s requests before verification reads. Require identical safety outcomes in every permitted interleaving. Where two durable winners are legal, force each order independently and assert its own result.

**Missing origin and death tests.** Use dependent `requires` expressions with negative `static_assert` checks for omitted, scalar and inaccessible forms, paired with a well-formed explicit or bound call at the correct visibility. Compile both checks in the normal test target. Do not leave an ill-formed translation unit. For `LOGICAL_ERROR` use `CAS_EXPECT_DEATH` from `$U/cas_test_helpers.h` under `DEBUG_OR_SANITIZER_BUILD` in a `CAS`-prefixed death suite. Check the exception code in release. Include both exact names in the brief and select the compiled arm for each build. Preserve tracker-dependent allocation and exit tests and their existing `kAllocationsReachTheTracker` skips.

## Dispatch packet {#dispatch-packet}

Before each dispatch the controller prepares one standalone brief and checks it against the current parent diff, headers and call sites. Send the same checked packet to a fresh Codex `gpt-6.3-astra` implementer and a fresh independent task reviewer. Neither should have to look up another task or inherit a shell. Copy all of the following into the packet.

1. Give the absolute worktree, branch, base, pinned tip, current parent SHA, absolute plan and spec paths, applicable source locations and binding design excerpts including inventory rows, forced orders and exclusions. Expand every file, brace list, root variable, read-only input and permitted edit path. Include the task’s full steps and intended commit subject or read-only deliverable.
2. Copy Global Constraints, the five review cases, adapter and fixture rules, thread protocol, missing-origin and death-test conventions, path roots, aliases and commit/review rules verbatim. Identify current adapters, allowed callers, the last use and the exact removal owner. Include the changed caller list for each API and the absence checks due at closure.
3. Expand **Interfaces** fully. Each task’s **Produces** entries are its canonical contracts. **Consumes** names their producers and the required inputs. Inline the full declarations for every numbered input, expanding ranges and transitive prerequisites once per contract, plus the current task’s own **Produces** entries. Include the producing class, visibility, friends, types, field ownership, defaults, qualifiers, injected callbacks, install conditions and failure/cleanup rules from the producer steps. For contracts refined by a later producer, supply the version in force on the task parent and the exact change due here. Expand `Origin`, `BuildOps` and omitted parameters against the checked-out headers. Include unchanged inputs from those headers and the full applicable declarations from the design. Reconcile any mismatch before dispatch. A pointer to a task, file or section alone is insufficient.
4. Copy the executable Bash definitions and working directory, literal focused red and green commands, full release command, expanded filters, compiled death or exception variants, expected failures, success criteria, log paths and any phase, documentation or final commands due. Append any additional named non-`CAS*` cases to the focused, release, phase and final filters before dispatch. Include the relevant audit or validation instructions in full for read-only work.
5. Give a preservation list specific to the task. Enumerate existing suite and case names from its files and the design’s acceptance table, inherited branch regressions, live and negative controls, request counts, bytes, diagnostics, stop causes, barriers and release-before-join order. Record any earlier refusal point and the unchanged safety assertions. Carry both conditional arms, changed concurrency cases and observed skips into the phase record.

The controller verifies the packet has no unresolved references, that every required caller is covered and that the commands select the stated tests. Dispatch in order. Resolve findings, repeat affected gates and obtain approval before proceeding.

## Commands and review protocol {#commands-and-review-protocol}

Verify the starting worktree, branch and SHA once. The supplied release baseline on `7c5228c9d7cd` passed **5,778** tests with `CAS*:S3BulkDeleteFallback*`. The separate staging control is outside this count. Record existing dirty paths and build an acceptance list from `git diff -U0 7e36707c88cb..7c5228c9d7cd -- src/Disks/tests` plus the full pinned suites and design controls. Keep every existing regression enabled.

| Owner and time | Command from the worktree root | Evidence |
|---|---|---|
| Implementer, each code task | Use its `focus` assignment and `cas_gate tNN red "$focus"`, then `cas_gate tNN green "$focus"` and `cas_gate tNN` | Focused evidence and full release suite in `build/`. The full gate includes S3 bulk fallback. |
| Controller, documentation and read-only tasks | `cas_gate t51`, `cas_gate t52`, `cas_gate final` respectively | Release on the reviewed tip for each task. Documentation also has page checks. |
| Controller, phase tips after Tasks 3, 10, 17, 25, 33, 38, 43, 50 and 51 | `cas_phase phase1` through `cas_phase phase9` respectively | `build_asan/src/unit_tests_dbms` with address and undefined sanitizers, then `build_fast/` target `clickhouse` only. Wait for the in-progress ASan configuration to complete before using it. |
| Controller, Task 53 before whole-branch review | `cas_gate final bench && cas_gate final && cas_phase final` | Compile the CAS benchmark in `build/` and collect fresh release, ASan + UBSan and Fast evidence on one SHA. |

The ruling limits local gates to those builds and suites. There is no separate local debug, TSan, S3-disabled test run, load/repeat or style gate. Fast is compile-only. Use deterministic forced orders for concurrency. The post-push checks are listed separately. Missing local evidence stays outstanding.

Define these functions afresh in Bash. The affected tasks include S3 fixture and capture changes. Every phase and the final run retain the staging control. If another named case falls outside the base filter, the controller extends `extra` for its owners and includes it in `phase_extra` from then on. For Tasks 1–50 the last checkbox gives the green commands and commit subject. Independent review follows every task.

```bash
cd /home/mfilimonov/workspace/ClickHouse/cas-pr1 || exit 1
C=src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed
U=src/Disks/tests
D=docs/en/antalya/cas
base_filter='CAS*:S3BulkDeleteFallback*'
staging='ContentAddressedTransaction.StagingEpochMatchesAdmissionGeneration'
phase_extra="$staging"
ninja_lock=/home/mfilimonov/workspace/ClickHouse/master/tmp/ninja.lock

cas_gate() (
    df -h /home || exit 1
    free=$(df --output=avail -B1 /home | tail -1)
    (( free >= 120 * 1024 * 1024 * 1024 )) || exit 1
    id=${1:?}
    mode=${2:-release}
    dir=build
    target=unit_tests_dbms
    extra=''
    case "$id" in
        t01|t03|t12|t16|t25|t26|t27|t28|t29|t42|t49|t50) extra="$staging" ;;
        phase*|final|t52) extra="$phase_extra" ;;
    esac
    filter="$base_filter${extra:+:$extra}"
    case "$mode" in
        red|green) filter=${3:?missing focused filter} ;;
        release) ;;
        asan) dir=build_asan ;;
        fast) dir=build_fast; target=clickhouse ;;
        bench) target=benchmark_cas_ref_protocol ;;
        *) exit 2 ;;
    esac
    [[ -f "$dir/build.ninja" && -r "$dir/CMakeCache.txt" ]] || exit 1
    log=$(mktemp "$PWD/$dir/cas_${id}_${mode}_XXXXXX.log") || exit 1
    printf '%s\n' "$log"
    head_sha=$(git rev-parse HEAD) || exit 1
    dirty=$(git status --porcelain --untracked-files=normal) || exit 1
    printf 'HEAD=%s\nDIRTY=%q\nTARGET=%s\nFILTER=%s\n' "$head_sha" "$dirty" "$target" "$filter" >"$log"
    exec >>"$log" 2>&1
    if [[ "$mode" == bench ]] && grep -qx 'ENABLE_BENCHMARKS:BOOL=OFF' build/CMakeCache.txt; then
        flock "$ninja_lock" cmake -S . -B build -DENABLE_BENCHMARKS:BOOL=ON || {
            printf 'CONFIGURE_EXIT=FAILED\nNINJA_EXIT=NOT_RUN\nGTEST_EXIT=NOT_RUN\n'
            exit 1
        }
    fi
    if [[ "$mode" == bench ]]; then
        grep -qx 'ENABLE_BENCHMARKS:BOOL=ON' build/CMakeCache.txt || exit 1
    fi
    ninja_exit=0
    (cd "$dir" && flock "$ninja_lock" ninja "$target") || ninja_exit=$?
    printf 'NINJA_EXIT=%s\n' "$ninja_exit"
    if (( ninja_exit != 0 )) || [[ "$mode" == fast || "$mode" == bench ]]; then
        printf 'GTEST_EXIT=NOT_RUN\n'
        exit "$ninja_exit"
    fi
    gtest_exit=0
    "$dir/src/unit_tests_dbms" --gtest_filter="$filter" || gtest_exit=$?
    printf 'GTEST_EXIT=%s\n' "$gtest_exit"
    exit "$gtest_exit"
)

cas_phase() {
    cas_gate "$1" asan && cas_gate "$1" fast
}
```

- **Red** — Write the named production regressions first. A focused run must fail at the stated assertion or deliberately missing API. A broken harness, blocked worker or zero matches is never evidence. An existing green control stays green. The assertion fragments describe outcomes and leave local fixture spelling to the implementer.
- **Green** — Require focused and full release success, `NINJA_EXIT=0`, `GTEST_EXIT=0`, all expected names actually run, preserved request counts and a clean `git diff --check`. Verify the base suites and every extra case separately in the log summary. Compile-only targets require `NINJA_EXIT=0` and `GTEST_EXIT=NOT_RUN`. A failed build skips testing. Never commit a red tree.
- **Commit and review** — For Tasks 1–51 stage only changed paths in the packet with `git add -- <paths>`. Inspect `git diff --cached --name-only` and `git diff --cached --check`. Use the given subject and manually type these two trailers in order after a blank line. Verify with `git log -1 --format=%B`. No automatic sign-off or other trailer. Tasks 52–53 produce review records only. Review the exact diff, contracts, forced orders, controls, lock order, request counts and log summaries. Record SHA, dirty paths, tool configuration, expanded filters, counts, skips, exits and log paths. Repeat a phase gate on its approved tip after fixes.

```text
Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>
Co-Authored-By: Codex gpt-6.3-astra <noreply@openai.com>
```

## Phase 1 · Mount identity, request facade and storage gate {#phase-1-mount-identity-request-facade-and-storage-gate}

### Task 1 · Give each pool open its own identity {#task-1-give-each-pool-open-its-own-identity}

**Files**
- Create: `$C/Pool/CasMountIncarnation.h`
- Modify: `$C/Pool/CasPool.{h,cpp}`, `$C/ContentAddressedTransaction.cpp`
- Test: `$U/gtest_cas_pool.cpp`, `$U/cas_test_helpers.h`
- Preserve: `$U/gtest_cas_s3_staging.cpp`.

**Interfaces**
- Consumes: `LiveEpochPair liveEpochPair() const`, `uint64_t fenceGeneration() const`, `void checkFenceOrThrow(uint64_t admitted_generation) const` on `CasMountRuntime`.
- Produces: `struct MountDomain final` with `const bool writable`. `class MountIncarnation final` with private `MountIncarnation(std::shared_ptr<const MountDomain> domain_, uint64_t generation_, LiveEpochPair epochs_) noexcept`, `std::shared_ptr<const MountDomain> domain`, `uint64_t fence_generation`, `LiveEpochPair live`, `MountIncarnation(const MountIncarnation &) noexcept = default`, `MountIncarnation & operator=(const MountIncarnation &) = delete`, `uint64_t generation() const noexcept`, `uint64_t writerEpoch() const noexcept`, `LiveEpochPair epochs() const noexcept`, `bool operator==(const MountIncarnation &) const noexcept = default`, `bool MountIncarnation::belongsTo(const MountDomain & candidate) const noexcept`. `Pool` declares private `MountIncarnation captureMountIncarnation() const` and `MountIncarnation finishCapture(uint64_t generation) const`. Fixture friend `static MountIncarnation tests::MountAccess::capture(const Pool & pool)`. Also expose `static CasRequests & tests::MountAccess::open(Pool & pool)`, `static BackendPtr tests::MountAccess::backend(const Pool & pool)`, `static CasRequests & tests::MountAccess::mount(Pool & pool)` and `static CasRequests & tests::MountAccess::lease(Pool & pool)` only for setup, plane-specific fault injection and observations. Provide `static void tests::MountAccess::adopt(PartWriteTxn & build, const ManifestEntry & entry)` for existing evidence fixtures.
- Spec: Admission and rearm.

- [ ] **Regressions** `CASPoolRemount.CaptureSpanningRearmCannotMixEpochs` parks after sampling, remounts, then checks `EXPECT_EQ(code, 210)` and `EXPECT_FALSE(captured)`. Reopen with equal counters and check `EXPECT_NE(first, second)`. Check `static_assert(!std::is_copy_assignable_v<MountIncarnation>)`.
- [ ] **Red** `focus='CASPoolRemount.CaptureSpanningRearmCannotMixEpochs:ContentAddressedTransaction.StagingEpochMatchesAdmissionGeneration' && cas_gate t01 red "$focus"` must fail because the aggregate cannot distinguish two opens or return the epoch pair.
- [ ] Put the tag and copy-only value in the new header using `Formats/CasServerRootFormats.h`. Only `Pool` constructs the value. Allocate one shared tag per open from the open mode, retain it over self-remounts and compare its address.
- [ ] In `CasPool.cpp` sample once, run `incarnation_capture_hook_for_test`, read the pair and validate the original generation. Expose the private capture via the fixture friend. Include `Pool/CasPartWriteTxn.h` in `cas_test_helpers.h` for the inline call to `PartWriteTxn::adoptEvidence`. Convert the S3 site in `ContentAddressedTransaction.cpp` to accessors with temporary friendship until the storage gate takes over. Keep the existing `ContentAddressedTransaction.StagingEpochMatchesAdmissionGeneration` control at `$U/gtest_cas_s3_staging.cpp:1037`. It must hit the capture hook, observe an actual epoch increment and find only the first write’s key under the old epoch.
- [ ] Keep the existing packed fence. Check acquire loads of deadline, boot clock then word, acquire-release transitions, lost bit 0 and generation bits 1–63. Run both trip orders, `ReaderLoadsTheDeadlineBeforeTheFenceState`, failed claim/redo, replacement, identity loss, scheduled and unscheduled retry and both `FORGET` cases.
- [ ] `cas_gate t01 green "$focus" && cas_gate t01`. Commit as **Bind `MountIncarnation` to a pool open and its live epoch pair**.

### Task 2 · Resume a saved origin at the request boundary {#task-2-resume-a-saved-origin-at-the-request-boundary}

**Files**
- Create: `$C/Pool/CasMountRequests.h`
- Modify: `$C/Pool/CasPool.{h,cpp}`, `$C/Backend/CasRequests.{h,cpp}`
- Test: `$U/gtest_cas_{fence_generation,requests}.cpp`, `$U/cas_test_helpers.h`, `$U/gtest_cas_bulk_delete_engine.cpp`
- Caller migration: `$U/gtest_cas_{blob_intent_writer,blob_publish_transport,confirm_exact_ref,gc_bulk_delete_fallback,gc_frontier_gate,gc_round_interleave,gc_teardown_stop,part_write,pool,ref_writer,shared_deadline}.cpp`, `$U/cas_publication_test_support.h`, `$U/gtest_ca_transaction.cpp`

**Interfaces**
- Consumes: Task 1 (`MountIncarnation`, `MountDomain`, `MountAccess`). `CasRequests::resume` takes `uint64_t admitted_generation, Liveness liveness = {}, std::function<void(uint64_t)> sleep_ms = {}` and returns `CasOperation`.
- Produces: Private `MountRequests(std::shared_ptr<const MountDomain> domain_, CasRequests & plane_)` for `Pool` only. `MountRequests` exposes `CasOperation resume(const MountIncarnation & origin, Liveness alive = {}, std::function<void(uint64_t)> pause = {}) const`. `Pool` exposes `CasOperation resumeMount(const MountIncarnation & origin, Liveness alive = {}, std::function<void(uint64_t)> pause = {})`. Both expose `void requireCurrent(const MountIncarnation & origin) const`. The fixture accesses `static MountRequests & tests::MountAccess::requests(Pool & pool)`.
- Spec: Admission, rows 24 and 36.

- [ ] **Regressions** `CASFenceGeneration.ResumeRejectsForeignAndExpiredOrigins` uses two equal-counter opens. Exercise both wrappers and `requireCurrent` with `EXPECT_EQ(code, ErrorCodes::LOGICAL_ERROR)`. A trip, rearm or clock at deadline gives `EXPECT_EQ(code, 210)` and `EXPECT_EQ(sends, 0u)`. `CASFenceGeneration.ObserveOnlyDeniesEveryWriteVerb` permits reads and checks `EXPECT_EQ(mutations, 0u)` even at the initial deadline.
- [ ] **Red** `focus='CASFenceGeneration.ResumeRejectsForeignAndExpiredOrigins:CASFenceGeneration.ObserveOnlyDeniesEveryWriteVerb' && cas_gate t02 red "$focus"` must fail because a naked generation works across pools and the open deadline allows a write.
- [ ] Store the wrapper next to the raw mount plane in `CasPool.h`. Validate domain before resuming the saved generation with the original liveness and pause. Give `MountRequests` narrow access to `CasRequests::fence.check_or_throw` for `requireCurrent`, preserving the distinction between expiry and insufficient reservation.
- [ ] Carry the domain’s writable permission into the resumed `CasOperation`. Reject all mutating entry points including publication and bulk deletion before transport on observe-only opens. Keep ordinary engine gates before attempts, retries, pauses, refills and after commit. Leave open and lease operations independent. Exercise `removeManyWriteOnce` and `removeManyByConditional` with nonempty valid cohorts. Preserve `ConditionalDeletePurpose::Probe` on the independent bootstrap operation and the conditional batch retry subset, per-key answers and tokens. Route the listed mount-plane test accesses through `MountAccess::mount` for clocks and instrumentation, and use `resumeMount` for simulated writer attempts.
- [ ] `cas_gate t02 green "$focus" && cas_gate t02`. Commit as **Resume CAS requests only in their originating mount domain**.

### Task 3 · Admit one storage snapshot {#task-3-admit-one-storage-snapshot}

**Files**
- Modify: `$C/ContentAddressedMetadataStorage.{h,cpp}`, `$C/Pool/CasPool.h`, `$C/ContentAddressedTransaction.cpp`
- Test: `$U/gtest_cas_operation_gate.cpp`, `$U/gtest_ca_wiring.cpp`
- Preserve: `$U/gtest_cas_s3_staging.cpp`.

**Interfaces**
- Consumes: Tasks 1–2 (`captureMountIncarnation`, `finishCapture`, `requireCurrent`). `CasOpAdmission checkOpAdmitted(CasOpClass op) const`.
- Produces: In `ContentAddressedMetadataStorage`, `struct AdmittedAccess` holds `PoolAccessSnapshot access` and `Cas::MountIncarnation origin`. Expose `std::optional<AdmittedAccess> beginAccess(CasOpClass op) const` and `std::optional<AdmittedAccess> resumeAccess(CasOpClass op, const Cas::MountIncarnation & origin) const` to the transaction.
- Spec: Admission, bind once.

- [ ] **Regressions** `CASOperationGate.RearmBeforeLiveAcceptanceRefusesTheSample` and `CASOperationGate.ResumeKeepsClassAndPoolIdentity` force a remount before accepting `Live` and swap equal-counter pools before resume. Check `EXPECT_EQ(code, 210)`, foreign `LOGICAL_ERROR`, `EXPECT_EQ(pointer_snapshots, 1u)`, and `EXPECT_FALSE(answer)` only for settled vanished probes/removes. Cover null, transient, `IdentityLost` (668), read-only and factory construction.
- [ ] **Red** `focus='CASOperationGate.RearmBeforeLiveAcceptanceRefusesTheSample:CASOperationGate.ResumeKeepsClassAndPoolIdentity:ContentAddressedTransaction.StagingEpochMatchesAdmissionGeneration' && cas_gate t03 red "$focus"` must fail because the gate resamples pointers or accepts the successor.
- [ ] Separate pointer snapshot from lifecycle classification in `ContentAddressedMetadataStorage.cpp`. Copy both pointers under `pointer_mutex`, unlock, sample generation before accepting `Live`, finish afterwards. On resume classify the same snapshot and validate the saved domain and fence. Keep factory operations ungated and null pools loud.
- [ ] Use the new storage gate for the existing staging capture at open, remove transaction capture friendship and keep the original fence hook reachable once. Leave the class-only gate for independent admin checks. Keep `TruthAbsent` distinct from a failed capture. In the staging regression, force the remount between sampling and validation. Require refusal without a second old-epoch key and keep the live first-write control.
- [ ] `cas_gate t03 green "$focus" && cas_gate t03`. Commit as **Admit CAS storage access against one pool and facade snapshot**. After approval run `cas_phase phase1`.

## Phase 2 · Ledger and runtime handoffs {#phase-2-ledger-and-runtime-handoffs}

### Task 4 · Bind resident and cold ref tables {#task-4-bind-resident-and-cold-ref-tables}

**Files**
- Modify: `$C/Pool/CasRefLedger.{h,cpp}`, `$C/Pool/CasPool.{h,cpp}`
- Test: `$U/gtest_cas_{ref_read_contract,detached_work,recovery_streaming}.cpp`
- Caller migration: `$U/gtest_cas_{b140_dangle,confirm_exact_ref,deadline_gaps,decommission,event_dispatcher,gc_leak,gc_shard_incarnation,inline_cap_gaps,list_liar_end_to_end,observability,part_folder_access,part_write,part_write_root_dangle,pool,promote_republish,protocol_scenarios,ref_carve,ref_chunked_flush,ref_ckpt,ref_contiguous_alloc,ref_install_safety,ref_recovery_cas_walk,ref_snapshot_publish_ordering,ref_wedge_every_attempt,ref_writer,repoint,retirement_sweep,shared_deadline,throttling_gate,writer_duties}.cpp`, `$U/gtest_ca_transaction.cpp`, `$U/gtest_ca_wiring.cpp`

**Interfaces**
- Consumes: Tasks 1–2 (`MountIncarnation`, `MountAccess`, `MountRequests`, `resume`, `requireCurrent`).
- Produces: `CasRefLedger` has `RefTableRuntime(uint64_t runtime_id_, NamespaceLifeId life_, MountIncarnation origin_)`, `const MountIncarnation origin`, `std::shared_ptr<RefTableRuntime> acquireReadableRefTableRuntime(Origin origin, const RootNamespace & ns)`, `std::shared_ptr<RefTableRuntime> acquireRefTableRuntime(Origin origin, const NamespaceLifeId & life, bool observed_removing, ColdAdmission & admission, RuntimeAdmission kind)` and `std::optional<PinnedResolution> resolveRefOnRuntime(Origin origin, const RootNamespace & ns, const String & ref_name, ResolveAudit audit)`. `Pool` and ledger expose `std::optional<Resolved> resolveRef(Origin origin, const RootNamespace & ns, const String & ref_name, bool allow_stale = false, ResolveAudit audit = ResolveAudit::Emit)`, `std::optional<CasRefLedger::PinnedResolution> resolveRefPinned(Origin origin, const RootNamespace & ns, const String & ref_name)`, `std::map<String, Resolved> listRefs(Origin origin, const RootNamespace & ns)` and `bool hasAnyRefWithPrefix(Origin origin, const RootNamespace & ns, std::string_view prefix)`. Insert `MountRequests & mount_requests_` first in the ledger constructor at `Pool/CasRefLedger.h:152–196`. Name the temporary second parameter `CasRequests & raw_mount_requests_`. Preserve the remaining arguments, with cancellation changing in Task 37.
- Spec: inventory rows 36–38, 40.

- [ ] **Regressions** `CASRefReadContract.OldLookupCannotAcquireSameLifeAfterRearm` parks a resident hit, a refreshed catalog answer and a cold install separately. Rearm, install the same life, release. Check `EXPECT_EQ(code, 210)`, `EXPECT_EQ(new_installs, 1u)`, `EXPECT_EQ(old_recoveries, 0u)` and zero warm catalog requests. Retain the same-mount rebirth control.
- [ ] **Red** `focus='CASRefReadContract.OldLookupCannotAcquireSameLifeAfterRearm' && cas_gate t04 red "$focus"` must fail because the cold path can install or select the replacement.
- [ ] Inject the pool-owned `MountRequests` into the ledger. Put the complete origin on each runtime. At still-integer consumers project `rt.origin.generation()`. Keep the existing raw plane argument as a second, temporary parameter for untouched internals until their calls move to `MountRequests`. Pass one value from each outer adapter, including mutable and removal entry, to cold installation. Move `ManualDetachedLedger` onto a fixture pool’s wrapper and matching origin, retaining its virtual clock and dispatch control. In `$U/gtest_cas_detached_work.cpp:146–234` construct the fixture pool before the ledger, with the backend timeout set before open. Use the same backend, layout, epoch, fence and retry clock. Avoid a second bootstrap of the catalog. At `L:853–1068` change the callers of cold install together. Thread the value into the mutable and removal internals now so neither can pass a scalar to the new constructor.
- [ ] Check slot identity, retirements, `ref_name_slots_epoch`, life, fence and origin before returning, installing or handing off. Repeat after observations, lock waits and refreshes. Preserve `ColdAdmission` through slot clear. Keep reads of missing names non-creating. Convert direct `resolveRef`, `resolveRefPinned`, `listRefs` and `hasAnyRefWithPrefix` fixtures. Preserve `refsOf` under list omissions and independent streaming recovery readers, their waits and read budgets.
- [ ] `cas_gate t04 green "$focus" && cas_gate t04`. Commit as **Bind ref table lookup and installation to `MountIncarnation`**.

### Task 5 · Resolve namespace life under the caller’s origin {#task-5-resolve-namespace-life-under-the-caller-s-origin}

**Files**
- Modify: `$C/Pool/CasPool.{h,cpp}`, `$C/Pool/CasRefLedger.{h,cpp}`
- Test: `$U/gtest_cas_{ref_catalog_birth_wiring,ns_file_incarnation,ref_writer}.cpp`
- Caller migration: `$U/gtest_cas_{decommission_catalog_duties,fence_generation,fsck,gc_frontier_gate,gc_shard_incarnation,ns_file_read_contract,operation_gate,pool,recovery_streaming,ref_gc,ref_lane_exception_safety,ref_recovery_cas_walk,writer_duties}.cpp`, `$U/gtest_ca_wiring.cpp`

**Interfaces**
- Consumes: Tasks 2, 4 (`resume`, `requireCurrent`, `acquireReadableRefTableRuntime`, `acquireRefTableRuntime`). `ColdAdmission beginColdAdmission(const RootNamespace & ns)`.
- Produces: `CasRefLedger` exposes `std::shared_ptr<RefTableRuntime> acquireMutableRefTableRuntime(Origin origin, const RootNamespace & ns, UnbornNamespace unborn = UnbornNamespace::Birth)`, `std::optional<NamespaceLifeId> namespaceLifeAdmittedAt(Origin origin, const RootNamespace & ns, UnbornNamespace unborn)` and `NamespaceLifeId resolveNamespaceLife(Origin origin, const RootNamespace & ns, bool * lifecycle_refusal = nullptr)`. Both layers expose `NamespaceLifeId namespaceLife(Origin origin, const RootNamespace & ns)`, `std::optional<NamespaceLifeId> namespaceFilesLifeIfReadable(Origin origin, const RootNamespace & ns)` and `bool namespaceStillLogicallyPresent(Origin origin, const RootNamespace & ns)`.
- Spec: inventory rows 37–38.

- [ ] **Regressions** `CASRefCatalogBirthWiring.RearmBetweenCreatingAndCheckpointStopsBirth` parks before first insert, after `Creating` and before promotion. Check `EXPECT_EQ(code, 210)`, `EXPECT_EQ(successor_writes, 0u)` and the exact durable prefix. In `CASRefWriterRemount.StalledFirstPrecommitStartsNoNamespaceBirth` allow refusal before the catalog read, still no birth or `_ckpt`. `CASRefCatalogBirthWiring.ObserveOnlyCannotAcquireMutableRuntime` checks zero changes.
- [ ] **Red** `focus='CASRefCatalogBirthWiring.RearmBetweenCreatingAndCheckpointStopsBirth:CASRefWriterRemount.StalledFirstPrecommitStartsNoNamespaceBirth:CASRefCatalogBirthWiring.ObserveOnlyCannotAcquireMutableRuntime' && cas_gate t05 red "$focus"` must fail because the creator can borrow a new epoch or finish under a new operation.
- [ ] Use the saved origin on hot, refreshed and missing rows. Block mutable access on observe-only opens even on a hit. For standalone birth, use `origin.writerEpoch()` and the saved generation to form the creator fence before `createNamespaceStep1`.
- [ ] Keep one resumed operation through `createCkptAtCreation`, `completeCreation` and `reconcileStaleCreator`. Preserve fresh life per decision, exact row and token, no unresolved resend, and identical-byte conflict rules. Guard presence answers and invalidations after rereads. Guard creator and checkpoint callbacks before acknowledging their effects. Keep earlier birth effects and existing same-mount life rules. Convert the direct namespace callers, including `gtest_cas_ref_gc.cpp:1822,1867`. Never give the observing GC a writer admission.
- [ ] `cas_gate t05 green "$focus" && cas_gate t05`. Commit as **Carry CAS admission through namespace birth and presence checks**.

### Task 6 · Keep recovery on the initiating runtime {#task-6-keep-recovery-on-the-initiating-runtime}

**Files**
- Modify: `$C/Pool/CasRefLedger.{h,cpp}`
- Test: `$U/gtest_cas_{ref_recovery_cas_walk,detached_work,ref_ckpt_join}.cpp`

**Interfaces**
- Consumes: Tasks 2, 4–5 (`RefTableRuntime`, `acquireReadableRefTableRuntime`, `acquireMutableRefTableRuntime`, `epochs`, `resume`).
- Produces: `RefRecoveryOutcome ensureRefTableRecovered(const RootNamespace & ns, RefTableRuntime & rt, const std::optional<DetachedStopToken> & token = {})`, `bool confirmRecoveredLifeOrDetach(RefTableRuntime & rt)` and `std::optional<RecoveryResult> runRecoveryWalkOnce(const RootNamespace & ns, RefTableRuntime & rt, const std::optional<RefAppendAttempt> & retained_attempt, std::optional<String> & hole_detail, bool & cancelled, bool & unresolved_sent, const std::optional<DetachedStopToken> & token = std::nullopt)`.
- Spec: inventory rows 40–41.

- [ ] **Regressions** `CASRefRecoveryCasWalk.ReadRecoveryRefusesAfterEpochPublication` in `gtest_cas_ref_recovery_cas_walk.cpp` parks before the first request, on restart and after walking before install. Trip, publish the epoch, release before the join, then rearm. Check `EXPECT_EQ(old_installs, 0u)`, `EXPECT_EQ(new_seals_by_old, 0u)` and `EXPECT_EQ(fresh_recoveries, 1u)`. Keep `AdmissionFromBeforeARemountDoesNotRecoverTheSuccessorRuntime`.
- [ ] **Red** `focus='CASRefRecoveryCasWalk.ReadRecoveryRefusesAfterEpochPublication' && cas_gate t06 red "$focus"` must fail because a recovery restart consults a newly sampled epoch pair.
- [ ] Derive both epoch fields, operation and liveness from `rt.origin` through replay, lazy or repeated checkpoint stamp, takeover and `EpochSeal`. Preserve the old ID and backlink. Keep pure read-only walks free of writes.
- [ ] Recheck life, slot and admission under the installation lock after every unlocked walk or confirmation. Drop stale results, preserve cancellation and owner-stop exits and leave durable uninstalled history for `NeedsRecovery`. Never wait for remount completion from a hook holding up recovery.
- [ ] `cas_gate t06 green "$focus" && cas_gate t06`. Commit as **Isolate CAS recovery walks and seals by runtime**.

### Task 7 · Classify unsent ref mutations before and inside the queue {#task-7-classify-unsent-ref-mutations-before-and-inside-the-queue}

**Files**
- Modify: `$C/Pool/CasRefLedger.{h,cpp}`, `$C/Pool/CasPool.{h,cpp}`
- Test: `$U/gtest_cas_{ref_writer,ref_chunked_flush,ref_install_safety,ref_statemachine,ref_ckpt_join}.cpp`, `$U/gtest_cas_writer_duties.cpp`
- Caller migration: `$U/gtest_cas_{b140_dangle,confirm_exact_ref,detached_work,event_log,gc_ack_floor,gc_frontier_gate,gc_intents,gc_leak,gc_log,gc_read_ahead,gc_round_interleave,gc_shard_incarnation,gc_stop_request,holey_list_detector,mount,observability,parallel_commit,part_write,part_write_root_dangle,pluggable_hash,pool,protocol_scenarios,ref_carve,ref_catalog_birth_wiring,ref_contiguous_alloc,ref_lane_exception_safety,ref_recovery_cas_walk,ref_snapshot_publish_ordering,ref_wedge_every_attempt,retirement_sweep,throttling_gate,truncate_reclaim}.cpp`, `$U/gtest_ca_transaction.cpp`, `$U/gtest_ca_wiring.cpp`

**Interfaces**
- Consumes: Tasks 2, 4–5 (`requireCurrent`, `acquireMutableRefTableRuntime`, `namespaceLifeAdmittedAt`, `RefTableRuntime`).
- Produces: `Pool` and `CasRefLedger` expose `RefTxnId appendRefOps(Origin origin, const RootNamespace & ns, MutationScope scope, BuildOps build_ops, RootMutationOrigin source, RootMutationKind kind, bool skip_stale_precommit_sweep = false)`, `std::optional<RefTxnId> appendRefOpsIfBorn(Origin origin, const RootNamespace & ns, MutationScope scope, BuildOps build_ops, RootMutationOrigin source, RootMutationKind kind)`, `void dropRef(Origin origin, const RootNamespace & ns, const String & ref_name)` and `void updateRefPublishedAt(Origin origin, const RootNamespace & ns, const String & ref_name, std::function<void(RefPublishedAtUpdate &)> mutator)`. `Pool` adds `template <typename Mutation> decltype(auto) mutateRefsAfterWriterCleanup(Origin origin, const RootNamespace & ns, Mutation && mutation)` and `void drainWriterCleanupDuties(Origin origin, const RootNamespace & ns)`. The ledger uses `RefTxnId appendRefOpsOnRuntime(const RootNamespace & ns, const std::shared_ptr<RefTableRuntime> & rt, MutationScope scope, BuildOps build_ops, RootMutationOrigin source, RootMutationKind kind, bool skip_stale_precommit_sweep, bool terminal_removal_authorized)`.
- Spec: inventory rows 34–36, 41.

- [ ] **Regressions** `CASRefWriterRemount.UnsentFollowersKeepTypedRefusalAcrossChunks` forces loss before drain, lookup, enqueue, carve, closure, stamp, first send and behind a failed chunk. Check `EXPECT_THROW(future.get(), RefAdmissionRefusedException)`, `EXPECT_EQ(next_id, before)` and `EXPECT_EQ(refusal_delta, 1u)` for an unsent attempt. In `RefusedStalledPrecommitFailsAloneInItsBatch` release the healthy leader independently. Also carve bad and healthy items on one valid runtime. `EXPECT_EQ(healthy_creates, 1u)` in release.
- [ ] **Red** `focus='CASRefWriterRemount.UnsentFollowersKeepTypedRefusalAcrossChunks' && cas_gate t07 red "$focus"` must fail because a follower loses the type, hangs, or consumes an ID.
- [ ] Check admission before ordinary drain, on return, and at every queue handoff. Pass the original caller to the non-creating ledger overload from inside the drainer to avoid recursion. Carry it across by-name drop and publication-time mutator re-execution. In the temporary precommit adapter compare the existing build epoch with the captured epoch before draining. Retain the typed supersession veto. A matching epoch alone never authorizes a request. Convert `ManualDetachedLedger` publication and `dropRef`, ref recovery walk appends and direct fixture drops and mutators in this change. Preserve publication and GC as separate actors in event, hash, read-ahead, retirement and list-omission suites.
- [ ] Keep one queue per runtime. Deliver `RefAdmissionRefusedException` only for provably unsent superseded items, including prequeue exceptions and downstream unsent chunks. On `GaveUp` with `!sent_any` reset to `Ready`, leave the ID unused, increment `CASRefAppendPreAttemptRefused` and wake every survivor with the type. Preserve sent uncertainty, budget, cancellation and query causes.
- [ ] Drive `OlderEpochPrecommitOpIsRefusedByTheLedger` under valid admission. Keep the one-sided `AddPrecommit` check against the next record in `flushRefBatch`, release neighbour and death variant, equal/newer controls and `TrustedReplayAcceptsACrossEpochPrecommit`. Keep `PrecommitBehindAFailedChunkIsAbandonedWithItsBody` and both install-safety refusal arms.
- [ ] In `CleanupDutyOfAnUnbornNamespaceBirthsNothing` keep the duty pending when the stale caller is rejected before drain. Use a valid subsequent non-creating caller to settle it and check no catalog or `_ckpt` birth. Move this expectation with the first earlier refusal, retaining the current caller as a positive control through Task 36. Keep budget exhaustion untyped when intent is already recorded and no supersession occurred. Check the existing frozen-clock controls in `gtest_cas_writer_duties.cpp` and `gtest_cas_ref_install_safety.cpp`.
- [ ] `cas_gate t07 green "$focus" && cas_gate t07`. Commit as **Preserve typed refusal for unsent CAS ref mutations**.

### Task 8 · Freeze each append and reject stale replies {#task-8-freeze-each-append-and-reject-stale-replies}

**Files**
- Modify: `$C/Pool/CasRefLedger.{h,cpp}`, `$C/Pool/CasPool.{h,cpp}`
- Test: `$U/gtest_cas_ref_chunk_preparation.cpp`, `$U/gtest_cas_{ref_wedge_every_attempt,ref_install_safety,ref_contiguous_alloc,ref_writer}.cpp`
- Caller migration: `$U/gtest_cas_{confirm_exact_ref,forget,ref_chunked_flush,ref_snapshot_publish_ordering,ref_ckpt}.cpp`

**Interfaces**
- Consumes: Tasks 2, 4, 6–7 (`resume`, `RefTableRuntime`, `runRecoveryWalkOnce`, `appendRefOpsOnRuntime`, `MountAccess::capture`). `bool stampBeforeFirstWrite(const RootNamespace & ns, RefTableRuntime & rt, CasOperation & op)`.
- Produces: `RefAppendAttempt` owns `MountIncarnation origin`. Use `std::optional<RefAppendAttempt>` for an empty slot. Preserve `WedgeResolutionResult resolveWedgeOnce(const RootNamespace & ns, const std::shared_ptr<RefTableRuntime> & rt)`. In `Pool` and ledger add `void forceWedgeForTest(Origin origin, const RootNamespace & ns, uint64_t writer_epoch, uint64_t ref_sequence, const String & key, const String & bytes)`.
- Produces: `static PreparedRefChunk prepareRefChunk(const Layout & layout, const NamespaceLifeId & life, RefTableState state, const RefTxnId & id, const std::optional<RefTxnId> & chain_link, std::span<const RefOp> ops, Origin origin)` on `CasRefLedger`. The last argument replaces the integer. `PreparedRefChunk` owns `RefTableState candidate`, `RefTxnId candidate_base_id`, `RefLogTxn chunk_txn` and a complete `RefAppendAttempt prepared_attempt`. The attempt owns `RefTxnId txn_id`, `String key`, `String bytes` and the copied origin. The backlink stays in the transaction and sealed bytes.
- Spec: inventory rows 36, 40–42.

- [ ] **Regressions** `CASRefWedgeEveryAttempt.DelayedCreateCompetesWithSealWithoutInstalling` holds application and separately loses the winning reply, forcing both slot winners. Check `EXPECT_EQ(winners, 1u)`, `EXPECT_EQ(old_installs, 0u)`, `EXPECT_EQ(old_resends_after_trip, 0u)` and exact replay or seal traversal by a fresh owner. `CASRefInstallSafety.TripBetweenDurabilityAndInstallRequiresRecovery` checks `EXPECT_TRUE(needs_recovery)` on the original lane. In `gtest_cas_ref_chunk_preparation.cpp:118–122,220–236` replace the helper’s default `7` and explicit `42` with a required `Origin`. Capture once from a real writable fixture pool via `tests::MountAccess::capture` outside the computation. Supply it to every positive and negative call. Assert full origin equality in `PreparedAttemptIsCompleteBeforeAnyDurableEffect` and reject integer calls at compile time. Keep canonical key, exact sealed bytes and decode, all backlink grammar cases and diagnostics, candidate/base IDs, unchanged input and no durable effect. Count requests after fixture setup. Update the purity comments in the header and fixture to distinguish setup from computation.
- [ ] **Red** `focus='CASRefWedgeEveryAttempt.DelayedCreateCompetesWithSealWithoutInstalling:CASRefInstallSafety.TripBetweenDurabilityAndInstallRequiresRecovery:CASRefChunkPreparation.PreparedKeyAndSealedBytesAreCanonical:CASRefChunkPreparation.CandidateBaseIdIsGreatestApplied:CASRefChunkPreparation.ChainLinkRequiredExactlyOnSequenceOneOfNonGenesisEpoch:CASRefChunkPreparation.PreparedAttemptIsCompleteBeforeAnyDurableEffect' && cas_gate t08 red "$focus"` must fail because an attempt can be reconstructed under a new generation or acknowledged after a trip. A missing origin-taking declaration is also expected before the helper conversion.
- [ ] At `L:4187–4245,4475–4536` snapshot the runtime origin with state, ID and backlink under `state_mutex`. Pass it to the static, backend-free helper. Save the base before applying to the consumed snapshot, construct the transaction, apply and seal, then aggregate-construct the return value with its fully initialized attempt. Keep the one COW snapshot, pre-durability failure scope and `gtest_cas_ref_ckpt.cpp` request counts. No default attempt, assignment to an origin, extra materialization, clock, lock or I/O inside preparation.
- [ ] Update the test getter and injection at `L:2326–2350`, retained wedge at `L:2862–2875`, epoch-open attempt at `L:3431–3466` and chunk arming. Copy-construct snapshots before I/O, `emplace` complete attempts and use empty optionals for absence. A non-assignable value also breaks the optional swaps at `L:3107–3140,3651–3658,4907–4917`. Move-construct into an empty owner and reset the source under the lock, using `std::is_nothrow_move_constructible_v<RefAppendAttempt>` in place of the swap assertion. Destroy the displaced strings outside `DENY_ALLOCATIONS_IN_SCOPE`. Keep rollback and post-durability handling allocation-free. Resume the frozen origin through epoch open, commit, wedge resolution, restart and shutdown.
- [ ] Convert every `forceWedgeForTest` call in `gtest_cas_ref_writer.cpp:2691,2757`, `gtest_cas_ref_wedge_every_attempt.cpp:1178`, `gtest_cas_ref_chunked_flush.cpp:2245`, `gtest_cas_ref_snapshot_publish_ordering.cpp:155`, `gtest_cas_confirm_exact_ref.cpp:775` and `gtest_cas_forget.cpp:396`. Pass a saved origin even when injecting a stale attempt. Delete the optional-generation and implicit forms in both layers here.
- [ ] Before any install check admission and lane, runtime, attempt and base under `state_mutex`. Preserve `NeedsRecovery` on durable refusal and keep retry budgets. In `AdmittedFlushAtARemountStartRetriesLater` release after epoch publication before detach. Assert 210 and no increase in `CASRefAppendSealRejected`. Preserve the known-wedge, stop and allocation controls.
- [ ] `cas_gate t08 green "$focus" && cas_gate t08`. Commit as **Freeze CAS append origin through wedge resolution and install**.

### Task 9 · Bind snapshot publication and redispatch {#task-9-bind-snapshot-publication-and-redispatch}

**Files**
- Modify: `$C/Pool/CasPool.{h,cpp}`, `$C/Pool/CasRefLedger.{h,cpp}`
- Test: `$U/gtest_cas_{ref_snapshot_publish_ordering,ref_ckpt,detached_work,ref_contiguous_alloc}.cpp`
- Caller migration: `$U/gtest_cas_{gc_intents,part_folder_access,ref_chunked_flush,ref_writer,writer_duties}.cpp`

**Interfaces**
- Consumes: Tasks 2, 4–8 (`mutateRefsAfterWriterCleanup`, `acquireMutableRefTableRuntime`, `ensureRefTableRecovered`, `resume`, `requireCurrent`).
- Produces: `Pool` and `CasRefLedger` expose `bool tryPublishSnapshotAndAdvanceCheckpointOnce(Origin origin, const RootNamespace & ns)`. Keep `void dispatchSnapshotPublisher(const RootNamespace & ns, const std::shared_ptr<RefTableRuntime> & rt)`.
- Spec: inventory row 43.

- [ ] **Regressions** `CASRefSnapshotPublishOrdering.TripAfterSnapshotCannotAdvanceOrRedispatch` pauses after snapshot create, then separately after pointer durability. Check `EXPECT_EQ(old_pointer_sends, 0u)` in the first order, `EXPECT_EQ(successor_installs, 0u)` and `EXPECT_EQ(stale_redispatches, 0u)` in both. Keep `CheckpointAdmittedBeforeARemountCannotPublishOnTheSuccessorRuntime`.
- [ ] **Red** `focus='CASRefSnapshotPublishOrdering.TripAfterSnapshotCannotAdvanceOrRedispatch' && cas_gate t09 red "$focus"` must fail because detached work can publish, install or reschedule from a stale runtime.
- [ ] Drain on explicit caller entry. Bind automatic work to the selected runtime, including threshold, scheduling, retry, backoff and settlement. Resume with its stop token before snapshot and checkpoint operations.
- [ ] Retain create-once per life and ID, identical-byte conflict and increasing token-checked pointer. Recheck target and origin before installing checkpoint state or dispatching again. Release old ownership even on stop or allocation failure. Pass the saved origin in the direct checkpoint calls in the listed fixtures, including chunked flush and detached publication.
- [ ] `cas_gate t09 green "$focus" && cas_gate t09`. Commit as **Keep CAS snapshot publication on its scheduling runtime**.

### Task 10 · Keep every stale-precommit sweep chunk on one table {#task-10-keep-every-stale-precommit-sweep-chunk-on-one-table}

**Files**
- Modify: `$C/Pool/CasRefLedger.{h,cpp}`
- Test: `$U/gtest_cas_{ref_writer,ref_read_contract}.cpp`

**Interfaces**
- Consumes: Tasks 4, 6–8 (`RefTableRuntime`, `appendRefOpsOnRuntime`, `ensureRefTableRecovered`).
- Produces: `void sweepStalePrecommitsForRead(const RootNamespace & ns, const std::shared_ptr<RefTableRuntime> & rt)`, `void maybeSweepStalePrecommits(const RootNamespace & ns, const std::shared_ptr<RefTableRuntime> & rt)` and `void sweepStalePrecommitsNow(const RootNamespace & ns, const std::shared_ptr<RefTableRuntime> & rt)`.
- Spec: inventory row 44.

- [ ] **Regressions** `CASRefWriterStalePrecommitSweep.SuccessorReadStartsAnIndependentSweep` trips after chunk one. Assert `EXPECT_EQ(old_chunks, 1u)`, `EXPECT_EQ(deferred_delta, 1u)` for a read, propagation for mutation, and fresh selection after recovery. Keep `RemountDuringTheSweepEndsIt`, `BoundedBatchesAndInterruptionResumeAcrossMounts` and a live multi-chunk control.
- [ ] **Red** `focus='CASRefWriterStalePrecommitSweep.SuccessorReadStartsAnIndependentSweep' && cas_gate t10 red "$focus"` must fail because old progress or cooldown can leak onto the successor.
- [ ] Select candidates with `rt->origin.writerEpoch()`. Use the same runtime for progress and every append, `MutationScope::wholeShard`, `skip_stale_precommit_sweep = true`, `terminal_removal_authorized = false`. Revalidate before crediting progress.
- [ ] On failure rearm only its flag with cooldown. Count `CASRefSweepDeferred` on read deferral, propagate mutation failures and let the next live reader recover independently. Keep sweep accounting and GC policy unchanged.
- [ ] `cas_gate t10 green "$focus" && cas_gate t10`. Commit as **Keep stale CAS precommit sweeps on their selecting runtime**. After approval run `cas_phase phase2`.

## Phase 3 · Build ownership, grants and uploads {#phase-3-build-ownership-grants-and-uploads}

### Task 11 · Resume immutable manifest creation {#task-11-resume-immutable-manifest-creation}

**Files**
- Modify: `$C/Pool/CasPool.{h,cpp}`, `$C/Pool/CasRefLedger.{h,cpp}`
- Test: `$U/gtest_cas_{part_write,ref_contiguous_alloc}.cpp`

**Interfaces**
- Consumes: Tasks 1–2, 4 (`MountRequests::resume`, `requireCurrent`, `MountAccess::capture`).
- Produces: `Pool` and `CasRefLedger` expose `WriteResult stagingPutIfAbsent(Origin origin, const String & key, const String & bytes)`.
- Spec: inventory row 24.

- [ ] **Regressions** `CASPartWrite.StaleStageCannotCreateManifest` pauses before a manifest create and before its retry. Rearm, then check `EXPECT_EQ(code, 210)`, `EXPECT_EQ(successor_sends, 0u)` and the original key on any checked send. Live control checks `EXPECT_EQ(creates, 1u)` and `EXPECT_EQ(heads, 0u)`.
- [ ] **Red** `focus='CASPartWrite.StaleStageCannotCreateManifest' && cas_gate t11 red "$focus"` must fail because manifest staging admits again instead of resuming the supplied origin.
- [ ] Thread the origin through both `stagingPutIfAbsent` layers and resume that operation for immutable creation. Keep the existing key, exact bytes and conflict handling. Expose the explicit path to the build and fixture only.
- [ ] Keep the existing `Pool` entry solely for the unconverted `PartWriteTxn::stageManifest` call at `B:735` until Task 12. It forwards to the explicit ledger method. Remove the old ledger form here. Check request counts for conflict, give-up and normal creation. Do not treat an unchanged read as proof that no send landed.
- [ ] `cas_gate t11 green "$focus" && cas_gate t11`. Commit as **Resume immutable CAS manifest creation under the supplied origin**.

### Task 12 · Bind a build through registration {#task-12-bind-a-build-through-registration}

**Files**
- Modify: `$C/Pool/CasPartWriteTxn.{h,cpp}`, `$C/Pool/CasPool.{h,cpp}`
- Test: `$U/gtest_cas_ref_writer.cpp`, `$U/gtest_cas_{part_write,pool,ref_wedge_every_attempt,writer_duties}.cpp`, `$U/cas_publication_test_support.h`
- Caller migration: `$U/gtest_cas_{b140_dangle,blob_publish_transport,confirm_exact_ref,deadline_gaps,decommission,event_dispatcher,event_log,fence_generation,gc_ack_floor,gc_frontier_gate,gc_intents,gc_leak,gc_log,gc_read_ahead,gc_rebuild,gc_shard_incarnation,gc_stop_request,holey_list_detector,migrate_pool,ns_file_incarnation,observability,orphan_manifest_sweep,parallel_commit,part_folder_access,part_write_root_dangle,pluggable_hash,promote_republish,protocol_scenarios,publish_policy,ref_carve,ref_chunked_flush,ref_install_safety,ref_read_contract,repoint,retirement_sweep,s3_staging,shared_deadline,throttling_gate,truncate_reclaim,upload_detached,upload_fanout,upload_guard}.cpp`, `$U/gtest_ca_wiring.cpp`

**Interfaces**
- Consumes: Tasks 1–2, 7, 11 (`MountAccess::capture`, `resumeMount`, `requireCurrent`, `stagingPutIfAbsent`, `appendRefOps`).
- Produces: `Pool` exposes `PartWriteTxnPtr beginPartWrite(Origin origin, PartWriteInfo info)`. `PartWriteTxn` declares private `PartWriteTxn(PoolPtr store_, UInt128 build_id_, uint64_t build_seq_, MountIncarnation origin_, PartWriteInfo info_)` and `void requireAlive() const`. Expose `Origin admission() const noexcept` and keep `ManifestId stageManifest(std::vector<ManifestEntry> entries)`. Keep `uint64_t writerEpoch() const` as a projection of the admission for diagnostics and existing scratch checks. It cannot grant work.
- Spec: inventory row 24.

- [ ] **Regressions** `CASPartWrite.RearmDuringRegistrationRetiresOnce` trips between allocation and registration, after registration and before staging. Check `EXPECT_EQ(code, 210)`, `EXPECT_EQ(retirements, 1u)`, `EXPECT_EQ(min_active, next_seq)` and `EXPECT_EQ(manifest_creates, 0u)`. The live control stages exactly one immutable manifest. Migrate the four `gtest_cas_ref_writer.cpp` uncertainty setups in this task, before changing `requireAlive`, using the two setups below. At lines 7381, 7407, 7712 and 8068, an absolute deadline of `100` on a real boot clock can already have expired when `precommitAdd` enters at `B:788`. That would bypass intent recording at `B:899–907`.
- [ ] **Red** `focus='CASPartWrite.RearmDuringRegistrationRetiresOnce:ContentAddressedTransaction.StagingEpochMatchesAdmissionGeneration:CASRefWriterRemount.RefusedStalledPrecommitKeepsAnEarlierDuty:CASRefWriterRemount.SupersededBuildWithUncertainPrecommitKeepsItsBody:CASRefWriter.AbandonEventsNameWhatWasDone:CASRefWriterRemount.CleanupDutyOfAnUnbornNamespaceBirthsNothing:CASWriterDuties.ProvenAbsentGrantDrainsAsNoOpBeforeTheNextMutation' && cas_gate t12 red "$focus"` must fail because a build samples new authority or leaks its sequence.
- [ ] Validate writable origin before sequence allocation and after registration in `CasPool.cpp`. Use private construction from `Pool` and a single retirement owner through allocation, registration, failed recheck and destructor. Keep `PartWriteTxn` noncopyable. Replace `txn_generation` and `epoch` with the origin and use its accessors in diagnostics and keys.
- [ ] Resume the saved origin for `requireAlive` and `stagingPutIfAbsent`. Preserve cancellation and supersession messages and the typed precommit boundary. Check before manifest create and before adopting its reply or dependency leaves. Preserve ordinal, identical-byte conflict and no-`HEAD` behavior. Once the build passes the value, remove the old pool forwarding call for staging. Change every fixture’s `beginPartWrite` call here. A publisher takes one saved admission into build creation, including the GC read-ahead and rebuild setup helpers. Keep GC work, list omissions, teardown, log and hash membership assertions independent.
- [ ] For the uncertain arms of `RefusedStalledPrecommitKeepsAnEarlierDuty`, `SupersededBuildWithUncertainPrecommitKeepsItsBody` and `AbandonEventsNameWhatWasDone`, use the existing one-shot `beforePrecommitAppend` hook (`gtest_cas_ref_writer.cpp:6936`) to inject an ordinary `NETWORK_ERROR` after recording the first intent and before submission. Assert hook entry, untyped failure, `Uncertain`, exact target and body. Clear or replace the hook before retry, remount or abandon. Keep the durable arm, typed second refusal restoring the earlier duty, zero second grants, retained body after supersession, pending destructor duty and no-binding event without `precommit_removed`.
- [ ] Keep a real catalog budget refusal in `CleanupDutyOfAnUnbornNamespaceBirthsNothing`. Use `openPoolWithConfig` with a controlled boot clock, renewal parked and backend timeout matched to the budget. At a fixed `now` give the rejected build `deadline = now + lease_safety_margin_ms + 1` with an attempt reservation above 1 ms. `checkFenceOrThrow` and `gate(0)` pass while one read cannot fit (`R:181–216`, `Q:522–548`). Assert the untyped budget error after intent, retained body, pending duty and pinned `minActive`. Restore a healthy window before the next actor. Force the actual remount in its hook. The stale caller cannot drain. Only a fresh non-creating caller can settle, with no namespace, `_ckpt` or grant and the floor finally advanced. Keep the independent frozen-clock budget controls in `gtest_cas_writer_duties.cpp` and `gtest_cas_ref_install_safety.cpp`.
- [ ] Preserve the existing cleanup behavior until Task 15. Use `requireCurrent` for the new entry check, without reserving the next request there. Only proven unsent supersession can use typed refusal. Preserve cancellation and earlier intent, duty and counter assertions through Task 13.
- [ ] `cas_gate t12 green "$focus" && cas_gate t12`. Commit as **Bind CAS builds before allocation and validate after registration**.

### Task 13 · Protect each grant and its prior intent {#task-13-protect-each-grant-and-its-prior-intent}

**Files**
- Modify: `$C/Pool/CasPartWriteTxn.{h,cpp}`, `$C/Pool/CasPool.cpp`
- Test: `$U/gtest_cas_{ref_writer,ref_install_safety,writer_duties}.cpp`

**Interfaces**
- Consumes: Tasks 5, 7–8, 12 (`admission`, `requireAlive`, `namespaceLifeAdmittedAt`, `appendRefOps`, `RefAppendAttempt`).
- Produces: `PartWriteTxn` keeps `void precommitAdd(const RootNamespace & target_ns, const String & final_ref_name, const ManifestId & id)`. Its saved intent includes `bool multiple_intents`.
- Spec: inventory rows 26, 28.

- [ ] **Regressions** `CASRefWriterRemount.SupersededGrantDuringDrainRestoresPriorIntent` stalls a first grant and a distinct second intent during cleanup. Assert `EXPECT_THROW(add(), RefAdmissionRefusedException)`, `EXPECT_EQ(after, prior)` including duty and flag, `EXPECT_EQ(grants, 0u)` and `EXPECT_EQ(counter_delta, 1u)` on epoch change. Repeat with an occupied live target, before birth and on closure re-execution. A fresh build appends once. Check `CleanupDutyOfAnUnbornNamespaceBirthsNothing` still requires a valid drainer after this switch.
- [ ] **Red** `focus='CASRefWriterRemount.SupersededGrantDuringDrainRestoresPriorIntent' && cas_gate t13 red "$focus"` must fail because the old build can grant idempotently or forget an earlier intent.
- [ ] Check the origin before birth and inside the closure before any idempotent answer. Require the exact staged ID and equality to the current writer epoch for a new grant. Pass the original value through drain, lookup and enqueue. Preserve canonical equality.
- [ ] Allocate captures and save all prior state before recording `Uncertain`. Set `multiple_intents` without allocation before replacing a distinct intent. Block private deletion while set. Only typed proof of no send restores all prior state. Count `CASPrecommitRefusedSupersededBuild` once at catch when epoch changed. Preserve a sent `Refused`, ambiguity, untyped budget failure or arbitrary post-intent exception as owed.
- [ ] Retain `SupersessionWhileBuildingOpsIsTypedAndCreatesNoObject`, `PrecommitThatCannotBuildItsAppendRecordsNoIntent`, typed runtime/epoch-open/carve cases, stalled first grant, re-add, prior duty, and the single-append control. Assert absence of writes even when admission now precedes a catalog read. Keep the four migrated uncertainty cases from Task 12 in the preservation list, including the real catalog budget refusal. Execute the hook only after recording the entire intent.
- [ ] `cas_gate t13 green "$focus" && cas_gate t13`. Commit as **Preserve CAS grant intent across prequeue supersession**.

### Task 14 · Validate promotion at the exact live binding {#task-14-validate-promotion-at-the-exact-live-binding}

**Files**
- Modify: `$C/Pool/CasPartWriteTxn.{h,cpp}`
- Test: `$U/gtest_cas_{promote_republish,ref_writer,ref_install_safety}.cpp`

**Interfaces**
- Consumes: Tasks 7, 12–13 (`admission`, `precommitAdd`, `appendRefOps`).
- Produces: `PartWriteTxn` keeps `bool promote(const RootNamespace & target_ns, const String & final_ref_name, UInt128 build_id, const ManifestId & id, PublishPolicy policy = {})` and `CommitState commitState() const`.
- Spec: inventory row 27.

- [ ] **Regressions** `CASPromoteRepublish.RearmBeforeIdempotentPromoteRefuses` trips after staging and before the promotion closure, including a committed match and a swept scratch grant. Assert `EXPECT_EQ(code, 210)`, `EXPECT_EQ(new_grants, 0u)` and `EXPECT_EQ(actual_ref, base)`. A live duplicate emits `EXPECT_EQ(outcome, "already_committed")`. Keep `PromoteStalledAcrossARemountAfterTheStaleSweepIsRefused`.
- [ ] **Red** `focus='CASPromoteRepublish.RearmBeforeIdempotentPromoteRefuses' && cas_gate t14 red "$focus"` must fail because a late match can acknowledge the wrong promotion.
- [ ] Carry the build through consumption, conditional replacement, publication-time change and removal. Require admission before early success, exact live precommit or committed match, expected base and current dependency proofs. Revalidate each re-execution.
- [ ] Keep occupied-destination diagnostics and `CommitState`. Record completion allocation-free before invalidation or events. Preserve the still-live scratch and swept-blob controls, ambiguous outcomes and `IdempotentRePromoteEventsSayNothingWasAppended`.
- [ ] `cas_gate t14 green "$focus" && cas_gate t14`. Commit as **Check CAS promotion against the originating build and binding**.

### Task 15 · Separate private abandon from outstanding removal {#task-15-separate-private-abandon-from-outstanding-removal}

**Files**
- Modify: `$C/Pool/CasPartWriteTxn.{h,cpp}`, `$C/Pool/CasPool.{h,cpp}`
- Test: `$U/gtest_cas_{ref_writer,observability,writer_duties,sweep_deletion_premise}.cpp`
- Preserve: `$U/gtest_cas_ref_install_safety.cpp`.

**Interfaces**
- Consumes: Tasks 2, 7, 12–14 (`admission`, `requireAlive`, `precommitAdd`, `promote`, `appendRefOpsIfBorn`, `resumeMount`).
- Produces: `PartWriteTxn` keeps `void abandon()` and `void cleanupStagedManifestDebrisBestEffort()`. `Pool` accepts `void enqueueWriterCleanupDuty(Origin origin, const RootNamespace & ns, const String & ref_name, const ManifestRef & manifest, uint64_t build_seq) noexcept`. `WriterCleanupDuty` owns `MountIncarnation origin` plus namespace, ref, manifest and sequence.
- Spec: inventory rows 28–29, 33, 61.

- [ ] **Regressions** `CASWriterDuties.ExpiredPrivateCleanupCanResumeInSameGeneration` expires without a trip. Abandon one private build, renew via `renewUntilDefinitive`, then abandon another. Check `EXPECT_EQ(deletes_before, 0u)`, `EXPECT_EQ(deletes_after, 1u)`, `EXPECT_NE(reason, "superseded")`. `CASSweepDeletionPremise.SupersededBodyNeedsALaterFoldHere` checks `EXPECT_TRUE(present_after_seal)` and `EXPECT_FALSE(present_after_later_record)`. `CASWriterDuties.MultipleIntentsKeepBothBodiesAfterSettlement` checks zero private deletes. Inspect both bodies after a second, distinct intent and distinguish this from a typed refusal restoring the first intent.
- [ ] **Red** `focus='CASWriterDuties.ExpiredPrivateCleanupCanResumeInSameGeneration:CASSweepDeletionPremise.SupersededBodyNeedsALaterFoldHere:CASWriterDuties.MultipleIntentsKeepBothBodiesAfterSettlement' && cas_gate t15 red "$focus"` must fail because stale cleanup sends requests or a possibly submitted body disappears.
- [ ] Update `expectTypedSupersessionRefusal`, `RefusedStalledPrecommitLeavesNoDuty` and the superseded arm of `AbandonEventsNameWhatWasDone` in this change. Check actual retained body, no cleanup `HEAD` or delete, no new duty, one retirement and `build_abort` with `superseded` and a retention reason. Keep current cancellation and `PreAttemptRefusedPrecommitIsAbandonedWithItsBody` deleting immediately.
- [ ] Join outstanding uploads. Classify supersession by domain or generation only. Cancelled or private current builds try conditional cleanup under their own origin. Exclude every possible submitted ID even after `Settled`. Treat a deadline-only refusal as a failed current cleanup. A superseded `NotAttempted` build finishes locally. Keep distinct removal, absent, private and already-settled reasons, and `precommit_removed` only on a committed removal.
- [ ] Use exact non-creating removal while current. Require a binding for `Durable`, tolerate absence for `Uncertain`, refuse stale owed abandon. Keep the `NotAttempted` path distinct from outstanding debt. Verify private retention and immediate current cleanup independently of destructor behavior.
- [ ] Exercise unchanged orphan GC with complete, unheld sealed coverage, no live or unfolded targets and catalog recheck after floor reads. A higher lease epoch passes the floor, but the old seal and a later fold elsewhere retain the body. Fold a strictly later epoch here to reclaim it.
- [ ] **Destructor handoff** Separately add `CASWriterDuties.DestructorPreservesOriginAndPinsOnEnqueueFailure`. Run `cas_gate t15_duty red 'CASWriterDuties.DestructorPreservesOriginAndPinsOnEnqueueFailure'` before changing queue ownership. Destroy outstanding `Durable` and `Uncertain` builds after rearm. Check the original domain, generation, epoch, namespace, ref, manifest and sequence in the queue, no destructor I/O, no premature retirement and no duty for a settled build. Deny allocation during enqueue on a tracker-enabled build. Require nonthrowing destruction, a pinned floor, sticky pending debt and no clean farewell.
- [ ] Copy the duty into the owned record in `B:232–249` and `P:1838–1879`, including after rearm. Keep the accepting queue’s existing failure handling. A drainer must never send a different origin’s duty. Apply the same-domain, strictly older epoch rule on this first origin-aware handoff and preserve the existing valid-drainer controls. Validate the drainer’s current origin before any local retirement. Task 36 covers wait, revalidation and pop races.
- [ ] `cas_gate t15_duty green 'CASWriterDuties.DestructorPreservesOriginAndPinsOnEnqueueFailure' && cas_gate t15 green "$focus" && cas_gate t15`. Commit as **Keep superseded private CAS bodies for the orphan sweep**.

### Task 16 · Check each blob source before grouping or sending {#task-16-check-each-blob-source-before-grouping-or-sending}

**Files**
- Modify: `$C/Pool/CasPartWriteTxn.{h,cpp}`, `$C/ContentAddressedTransaction.{h,cpp}`
- Test: `$U/gtest_cas_{upload_fanout,blob_publish_transport,blob_publish_digest,upload_guard}.cpp`
- Caller migration: `$U/gtest_cas_{b140_dangle,blob_intent_writer,deadline_gaps,decommission,event_dispatcher,event_log,fence_generation,gc_ack_floor,gc_frontier_gate,gc_intents,gc_leak,gc_log,gc_read_ahead,gc_shard_incarnation,gc_stop_request,holey_list_detector,inline_cap_gaps,migrate_pool,observability,part_write,part_write_root_dangle,pluggable_hash,pool,protocol_scenarios,ref_writer,retirement_sweep,s3_staging,shared_deadline,test_support,truncate_reclaim,upload_detached}.cpp`, `$U/gtest_ca_wiring.cpp`

**Interfaces**
- Consumes: Tasks 2, 12 (`admission`, `requireCurrent`, `resumeMount`).
- Produces: `BlobSource` gains `explicit BlobSource(MountIncarnation origin_)`, `Origin admission() const noexcept` and `static BlobSource fromString(Origin origin, String bytes)`. Keep `PutBlobResult putBlob(const BlobRef & ref, BlobSource source)`, `BlobUploadResult uploadBlobDetached(const BlobUploadRequest & req) const` and `void fanOutBlobUploads(PartWriteTxn & build, std::span<const BlobUploadRequest> requests, ThreadPool & pool, const BlobUploadFanoutHooksForTest * hooks = nullptr)`. Add `std::vector<BlobUploadRequest> applyManifestInlineBudget(Origin origin, std::vector<ManifestEntry> & entries_to_add_or_replace, uint64_t inline_bytes_from_unchanged_base_entries, BlobHashAlgo algo)` and `void appendStagedBlobUploads(Origin origin, const PartStaging & st, std::vector<Cas::BlobUploadRequest> & blob_upload_requests) const`. Keep `BlobUploadRequest` as the owning tuple of `BlobRef ref`, `BlobSource source` and the existing size field.
- Spec: inventory row 25.

- [ ] **Regressions** `CASUploadFanout.MixedOriginDuplicateIsRejectedBeforeGrouping` puts equal digests in both orders. `EXPECT_EQ(dispatches, 0u)` and `EXPECT_FALSE(proof)`. `CASUploadGuard.TripBeforePublicationStopsEachTransport` interrupts local stream, S3 stream and native copy. Check `EXPECT_EQ(reissues, 0u)` and `EXPECT_FALSE(adopted)`. The live path checks blob `HEAD` before `PUT` and at most one verbatim copy.
- [ ] **Red** `focus='CASUploadFanout.MixedOriginDuplicateIsRejectedBeforeGrouping:CASUploadGuard.TripBeforePublicationStopsEachTransport:ContentAddressedTransaction.StagingEpochMatchesAdmissionGeneration' && cas_gate t16 red "$focus"` must fail because deduplication hides the stale source or upload reopens on the successor.
- [ ] Carry the creating origin into owned strings, inline-budget spills and pending-source readers. Use the existing protecting build where present. For the buildless branch at `T:684–688` separate spill selection from source construction. Keep the selected bytes private until the protecting build exists, without an extra build on the no-spill path. Task 28 binds the earlier staging decision even before allocation. Preserve `publication_attempted` across copies. Convert direct fixture sources, including inline-budget, staged-copy, migration and publisher helpers, when introducing the new constructor. Use the same writer origin for each source and build. Any temporarily retained zero-argument and string overloads must have no admitted caller. Task 46 deletes those declarations and verifies the type boundary.
- [ ] Check every origin against the receiver before grouping, direct upload and worker dispatch. Use `resumeMount` for each staging reader and publication. Compose `requireCurrent` with the existing stop callback in `makeUploadGuard`, keep `BodyGuardScope` and `CasOperation::publish`. Preserve intent, fresh envelope, throttling, declared size, digest and retry semantics.
- [ ] `cas_gate t16 green "$focus" && cas_gate t16`. Commit as **Check CAS blob origins before deduplication and publication**.

### Task 17 · Adopt only this build’s upload results {#task-17-adopt-only-this-build-s-upload-results}

**Files**
- Modify: `$C/Pool/CasPartWriteTxn.{h,cpp}`, `$C/ContentAddressedTransaction.cpp`
- Test: `$U/gtest_cas_{upload_detached,part_write,deadline_gaps,gc_intents,gc_stop_request}.cpp`
- Caller migration: `$U/gtest_cas_{blob_intent_writer,migrate_pool}.cpp`, `$U/cas_test_helpers.h`

**Interfaces**
- Consumes: Tasks 12, 16 (`admission`, `uploadBlobDetached`, `fanOutBlobUploads`, `BlobUploadRequest`).
- Produces: Only `PartWriteTxn` constructs `BlobUploadResult` with `uint64_t build_seq`. Restrict `void mergeBlobUploadResults(std::span<const BlobUploadResult> results)` to the receiving fan-out. Keep `void requireAdoptable(std::string_view where) const`. For malformed tests use `static void tests::MountAccess::merge(PartWriteTxn & build, std::span<const BlobUploadResult> results)`. Preserve read-only result fields for `gtest_cas_blob_intent_writer.cpp` and `gtest_cas_migrate_pool.cpp`.
- Spec: inventory row 25.

- [ ] **Regressions** `CASUploadDetached.EqualBytesFromAnotherBuildCannotSupplyProof` mixes two builds in the same pool. Assert `LOGICAL_ERROR` and `EXPECT_EQ(deps, before)`. `CASUploadDetached.RearmBeforeDependencySwapDiscardsEveryResult` checks `EXPECT_EQ(code, 210)` and `EXPECT_EQ(deps, before)` after worker completion. Keep all-or-nothing allocation, size and conflicting-proof controls.
- [ ] **Red** `focus='CASUploadDetached.EqualBytesFromAnotherBuildCannotSupplyProof:CASUploadDetached.RearmBeforeDependencySwapDiscardsEveryResult' && cas_gate t17 red "$focus"` must fail because equal bytes pass merge without checking the issuing sequence.
- [ ] Make result construction private. Scope the receiving fan-out to one pool and build, tag each result with its sequence and reject a wrong sequence before even equal duplicates. Use `slot->emplace` for workers, preserve join and first-error behavior and forbid imports from other fan-outs.
- [ ] Validate every result into a candidate and call `requireAdoptable` immediately before swapping. Use real upload results and the fixture friend for malformed merge and exact adoption tests. Migrate remaining direct merge calls in the listed fixtures. Keep `adoptEvidence` on the fixture friend for `gtest_cas_gc_intents.cpp`.
- [ ] `cas_gate t17 green "$focus" && cas_gate t17`. Commit as **Limit CAS upload proof adoption to the issuing build**. After approval run `cas_phase phase3`.

## Phase 4 · Part-folder access and read callers {#phase-4-part-folder-access-and-read-callers}

### Task 18 · Read immutable manifests under the caller’s admission {#task-18-read-immutable-manifests-under-the-caller-s-admission}

**Files**
- Modify: `$C/Pool/CasPool.{h,cpp}`, `$C/Pool/CasManifestReader.{h,cpp}`
- Test: `$U/gtest_cas_{manifest_reader,pool}.cpp`
- Caller migration: `$U/gtest_cas_gc_read_ahead.cpp`

**Interfaces**
- Consumes: Tasks 1–2 (`resumeMount`, `requireCurrent`, `MountAccess::requests`).
- Produces: `Pool` and `CasManifestReader` expose `std::shared_ptr<const PartManifest> readManifestShared(Origin origin, const ManifestId & id, OnMemoryLimit on_memory_limit = OnMemoryLimit::Reissue)`. The inspector retains `PartManifest readManifest(const ManifestId & id)` as a pure read.
- Spec: inventory rows 8, 16, 22–23.

- [ ] **Regressions** `CASManifestReader.CachedDecodeCannotAuthorizeStaleWork` warms a decode and separately pauses an uncached read before reissue. Check `EXPECT_EQ(code, 210)` on the stale continuation, `EXPECT_EQ(successor_gets, 0u)` and `EXPECT_EQ(extra_gets, 0u)` on the live cache hit. Keep the missing-manifest exception.
- [ ] **Red** `focus='CASManifestReader.CachedDecodeCannotAuthorizeStaleWork' && cas_gate t18 red "$focus"` must fail because a manifest read can acquire fresh authority or return an unchecked cached answer.
- [ ] Pass one origin through manifest load and reissue. Keep a shared immutable decode by `ManifestId` and the separate inspection read used by `CasFsck`. Never let a cached decode stand for proof.
- [ ] Bind the fixture reader to the pool’s plane. Preserve manifest namespace and ID validation, the memory-limit mode, no additional `HEAD` requests and existing immutable cache counters. Migrate the explicit warm decode at `gtest_cas_gc_read_ahead.cpp:2554` without changing the GC worker plane.
- [ ] `cas_gate t18 green "$focus" && cas_gate t18`. Commit as **Resume CAS manifest reads with the initiating origin**.

### Task 19 · Confirm a pinned source on its issuing mount {#task-19-confirm-a-pinned-source-on-its-issuing-mount}

**Files**
- Modify: `$C/Pool/CasPool.{h,cpp}`, `$C/Pool/CasMountRuntime.{h,cpp}`, `$C/Pool/CasRefLedger.{h,cpp}`
- Test: `$U/gtest_cas_{confirm_exact_ref,shared_deadline}.cpp`

**Interfaces**
- Consumes: Tasks 2, 4 (`resolveRefPinned`, `resumeMount`, `requireCurrent`, `RefTableRuntime`).
- Produces: `Pool` has `ConfirmAnswer confirmPinnedRef(Origin origin, const CasRefLedger::TablePin & table, const RootNamespace & ns, const String & ref_name, const ManifestRef & manifest_ref) const` and `ConfirmVerdict confirmUnderSlot(Origin origin, const RootNamespace & ns, const String & ref_name, const std::function<ConfirmVerdict()> & ledger_snapshot, const Retry & slot_read_policy) const`. Ledger has `ConfirmVerdict confirmPinnedRef(Origin origin, const TablePin & table, const RootNamespace & ns, const String & ref_name, const ManifestRef & manifest_ref, uint64_t deadline_ms) const`. Runtime has `bool slotHeldBy(Origin origin, const MountSlotOwnership & ownership, const Retry & policy, Liveness liveness) const`. Thread `Origin origin` first through the sender’s `ConfirmAnswer confirmExactRef(Origin origin, const RootNamespace & ns, const String & ref_name, const ManifestRef & manifest_ref) const` on `Pool`.
- Spec: inventory rows 16, 22–23.

- [ ] **Regressions** `CASConfirmExactRef.PinCannotConfirmThroughSuccessorSlot` remounts after the ledger says yes and during polling. Check `EXPECT_FALSE(confirmed)` and `EXPECT_EQ(successor_slot_reads, 0u)`. The live control confirms the exact pin only after one fresh slot `GET`.
- [ ] **Red** `focus='CASConfirmExactRef.PinCannotConfirmThroughSuccessorSlot' && cas_gate t19 red "$focus"` must fail because the slot lookup samples a fresh generation.
- [ ] Thread the origin through the pin, poll, ownership snapshot and slot lookup. Compare the pinned table and original ownership before crediting a result. Retain the single slot read on a positive answer, no read on a negative, existing deadlines, shutdown and sender rules.
- [ ] Migrate the sender’s `Pool` confirmation alongside the pinned variant, keeping the existing external receiver contract. Retain the explicit forced-wedge origin introduced in Task 8. Keep the low-level mount plane for the runtime’s renewal driver. Validate the incoming domain at the pool boundary and resume its saved generation inside the slot check.
- [ ] `cas_gate t19 green "$focus" && cas_gate t19`. Commit as **Confirm CAS source pins on their issuing mount**.

### Task 20 · Separate part views, fills and invalidations {#task-20-separate-part-views-fills-and-invalidations}

**Files**
- Modify: `$C/Parts/PartFolderAccess.{h,cpp}`
- Test: `$U/gtest_cas_{part_folder_access,parallel_commit,repoint}.cpp`
- Caller migration: `$U/gtest_cas_{gc_intents,publish_policy}.cpp`, `$U/gtest_ca_transaction.cpp`, `$U/gtest_ca_wiring.cpp`

**Interfaces**
- Consumes: Tasks 2, 4, 18–19 (`resolveRef`, `resolveRefPinned`, `readManifestShared`, `confirmPinnedRef`, `requireCurrent`).
- Produces: `CachedPartFolderAccess` exposes `std::shared_ptr<const PartFolderView> getView(Origin origin, const PartRefKey & key, Freshness freshness) const`, `std::optional<Resolved> resolve(Origin origin, const PartRefKey & key, Freshness freshness, ResolveAudit audit = ResolveAudit::Emit) const`, `bool existsRef(Origin origin, const PartRefKey & key, Freshness freshness) const`, `std::optional<CopySource> resolveCopySource(Origin origin, const PartRefKey & key) const`, `ConfirmAnswer confirmCopySource(Origin origin, const CopySource & source) const` and `void eraseView(Origin origin, const PartRefKey & key)`. The pin retains its issuing origin by value. Use `ExplainResult explain(Origin origin, const PartRefKey & key) const` for generation-scoped decision and retention diagnostics.
- Spec: inventory rows 16, 21–23, 34.

- [ ] **Regressions** `CASPartFolderAccess.OldFillAndEraseCannotTouchNewView` parks a fill with a follower and, separately, an invalidation. Rearm and resolve the same key and manifest. Check `EXPECT_EQ(successor_joins, 0u)`, `EXPECT_EQ(stale_installs, 0u)`, `EXPECT_EQ(extra_gets, 0u)` on the successor hit and all waiters released. Keep `RetainedHitCostsNoRequest`.
- [ ] **Red** `focus='CASPartFolderAccess.OldFillAndEraseCannotTouchNewView' && cas_gate t20 red "$focus"` must fail because a late fill or erase changes the new generation’s view.
- [ ] Key all mutable cache, in-flight coalescing and decision state by original generation within the owning pool. Validate domain even on hits. Recheck under the target lock before publishing, waking or erasing. Release stale followers on their original entry.
- [ ] Keep the pin, manifest and original admission together in `CopySource`. Require the same origin for confirmation. Preserve freshness, audit emission and memory-limit handling. Convert facade callers of `resolve` and `explain` with the other view methods, including test-only journal reads. Keep diagnostics read-only.
- [ ] `cas_gate t20 green "$focus" && cas_gate t20`. Commit as **Scope CAS part views and in-flight fills to their mount generation**.

### Task 21 · Keep prepared writes on the protecting build {#task-21-keep-prepared-writes-on-the-protecting-build}

**Files**
- Modify: `$C/Parts/PartFolderAccess.{h,cpp}`, `$C/Pool/CasPartWriteTxn.h`
- Test: `$U/gtest_cas_{part_folder_access,publish_policy,promote_republish,observability,repoint}.cpp`
- Caller migration: `$U/gtest_cas_{parallel_commit,ref_writer}.cpp`, `$U/cas_test_helpers.h`

**Interfaces**
- Consumes: Tasks 12–15, 20 (`beginPartWrite`, `admission`, `stageManifest`, `precommitAdd`, `promote`, `abandon`, `resolve`, `eraseView`).
- Produces: `CachedPartFolderAccess` provides `PreparedPartWrite prepareEntries(Origin origin, const PartRefKey & dst, const std::vector<ManifestEntry> & entries, ProvenanceOp op)`, `CommitOutcome publishEntries(Origin origin, const PartRefKey & dst, const std::vector<ManifestEntry> & entries, ProvenanceOp op, PublishPolicy policy = {})`, `CommitOutcome repointRef(Origin origin, const PartRefKey & key, std::vector<ManifestEntry> entries, ProvenanceOp op, const ManifestRef & expected)` and `CommitOutcome promoteBuild(PartWriteTxn & build, const PartRefKey & key, UInt128 build_id, const ManifestId & manifest_id, PublishPolicy policy = {}, bool * commit_recorded = nullptr)`. `PreparedPartWrite` retains `CommitOutcome promote(PublishPolicy policy = {})` and `void abort()`. Provide matching fixture-only `tests::MountAccess` forwarding functions for `prepareEntries`, `publishEntries` and `repointRef` with `CachedPartFolderAccess & access` before the complete listed argument lists, keeping defaults and results.
- Spec: inventory rows 8, 23, 28.

- [ ] **Regressions** `CASPartFolderAccess.PreparedMoveAcrossRemountCannotPromote` moves a prepared handle, then remounts before promote, abort or destruction. Check `EXPECT_EQ(code, 210)`, `EXPECT_EQ(successor_builds, 0u)` and `EXPECT_EQ(duty_transfers, 1u)` when owed. Foreign builds raise `LOGICAL_ERROR`. Keep `AllocationFailureAtThePrepareHandoffIsReported` and allocation-free commit recording.
- [ ] **Red** `focus='CASPartFolderAccess.PreparedMoveAcrossRemountCannotPromote' && cas_gate t21 red "$focus"` must fail because a prepared replacement can start under the new mount.
- [ ] Use the supplied origin for preparation and replacement. Validate the build’s target pool, exact base, no-op result and origin before proof use, staging, promotion or invalidation. Pass the original build through moves. Expose raw entries only to the allowed transaction, confirmed copy, relink, replacement and fixture paths once adapters retire. Convert direct raw entry fixtures to those exact friend calls here. In `gtest_cas_ref_writer.cpp:7118,7139` pass the protecting scratch build’s `admission` in place of its writer epoch, including the swept and still-live cases.
- [ ] Keep `commit_recorded` ahead of throwable work. Retain conditional abort, nonthrowing handoff, occupied destinations and no repeated abort of a committed write. Keep prior epoch vetoes for remaining legacy callers.
- [ ] `cas_gate t21 green "$focus" && cas_gate t21`. Commit as **Retain the protecting CAS admission through prepared publication**.

### Task 22 · Remove only the manifest that was observed {#task-22-remove-only-the-manifest-that-was-observed}

**Files**
- Modify: `$C/Parts/PartFolderAccess.{h,cpp}`
- Test: `$U/gtest_cas_part_folder_access.cpp`, `$U/gtest_ca_wiring.cpp`
- Caller migration: `$U/gtest_cas_parallel_commit.cpp`

**Interfaces**
- Consumes: Tasks 7, 20 (`appendRefOpsIfBorn`, `dropRef`, `resolve`, `eraseView`).
- Produces: `CachedPartFolderAccess` provides `void dropRef(Origin origin, const PartRefKey & key)`, `void dropRefIfPresent(Origin origin, const PartRefKey & key)`, `void dropRefBestEffort(Origin origin, const PartRefKey & key) noexcept`, `bool dropRefIfMatches(Origin origin, const PartRefKey & key, const ManifestRef & expected) noexcept` and `Removal dropRefExact(Origin origin, const PartRefKey & key, const ManifestRef & expected)`.
- Spec: inventory rows 9–11, 34.

- [ ] **Regressions** `CASPartFolderAccess.DropIfPresentCannotEraseAReplacement` parks after resolution. Remount and repoint, then separately repoint on the same mount, remove first, or start absent. Assert `EXPECT_EQ(code, 210)` on supersession, ownership conflict on changed owner, success for `Gone`, `EXPECT_EQ(remaining, replacement)` and `EXPECT_EQ(births, 0u)`. Keep `AllocationFailureInTheDropInvalidationIsSwallowed`.
- [ ] **Red** `focus='CASPartFolderAccess.DropIfPresentCannotEraseAReplacement' && cas_gate t22 red "$focus"` must fail because the old by-name second lookup can delete the replacement.
- [ ] Pass the observed manifest from `dropRefIfPresent` to `dropRefExact`. Use `appendRefOpsIfBorn` and revalidate origin and expected manifest inside the mutation closure before any destruction. Map `Gone` to success, `Mismatch` to conflict. Preserve stored query and stop causes.
- [ ] Preserve distinct by-name, best-effort and conditional rollback contracts. Scope invalidation to that generation even on swallowed failures. Use the same exact primitive for both scratch callers.
- [ ] `cas_gate t22 green "$focus" && cas_gate t22`. Commit as **Drop only the observed CAS ref under its originating admission**.

### Task 23 · Carry the observed source through rename {#task-23-carry-the-observed-source-through-rename}

**Files**
- Modify: `$C/Parts/PartFolderAccess.{h,cpp}`
- Test: `$U/gtest_cas_{part_folder_access,gc_round_interleave}.cpp`
- Caller migration: `$U/gtest_cas_{gc_intents,ref_writer}.cpp`

**Interfaces**
- Consumes: Tasks 7, 20–22 (`appendRefOps`, `resolveCopySource`, `prepareEntries`, `confirmCopySource`, `dropRefExact`).
- Produces: `CachedPartFolderAccess` provides `std::optional<RefRename> renameCommittedRef(Origin origin, const PartRefKey & src, const PartRefKey & dst, const std::optional<ManifestRef> & expected = std::nullopt)`, `std::optional<RefRename> republishRef(Origin origin, const PartRefKey & src, const PartRefKey & dst, const std::optional<ManifestRef> & expected_source = std::nullopt)` and `bool moveRefExact(Origin origin, const PartRefKey & src, const PartRefKey & dst, const ManifestRef & expected)`.
- Spec: inventory rows 21–22.

- [ ] **Regressions** `CASPartFolderAccess.RenameKeepsObservedSourceAcrossEveryBoundary` remounts after source observation, before atomic move, after equal-destination check and after cross-namespace publication. Check `EXPECT_EQ(code, 210)`, `EXPECT_TRUE(source_survives)` and `EXPECT_EQ(destination, published_or_original)`. Same-mount rebind without caller-supplied `expected` must conflict. Retain the two-identical-republishes control.
- [ ] **Red** `focus='CASPartFolderAccess.RenameKeepsObservedSourceAcrossEveryBoundary' && cas_gate t23 red "$focus"` must fail because a re-read silently changes the source or a stale drop completes.
- [ ] Resolve both names on one origin. Pass the exact observed manifest even when `expected` is absent. Recheck before same-namespace atomic move and any cache update.
- [ ] For republication prepare, protect, confirm the pinned source, promote and conditionally drop with this origin. Repeat the check on equal destinations. Preserve completed publications and idempotent redrive. Keep the explicit publisher separate from GC during the interleave tests. Retain rename and replay coverage in the ref writer and GC intents fixtures.
- [ ] `cas_gate t23 green "$focus" && cas_gate t23`. Commit as **Keep the exact CAS rename source across republication**.

### Task 24 · Pin the relink receiver through final disposition {#task-24-pin-the-relink-receiver-through-final-disposition}

**Files**
- Modify: `$C/ContentAddressedMetadataStorage.cpp`
- Test: `$U/gtest_cas_gc_frontier_gate.cpp`, `$U/gtest_ca_wiring.cpp`

**Interfaces**
- Consumes: Tasks 3, 20–21 (`beginAccess`, `prepareEntries`, `PreparedPartWrite::promote`, `PreparedPartWrite::abort`).
- Produces: Keep `CaRelinkPrepare prepareAdoptFromManifest(const String & part_path, const String & manifest_bytes, std::unique_ptr<ICaPreparedRelink> & out) override` and `CaRelinkPromote promote() override`. `PreparedRelinkOverPartWrite` owns `PoolPtr`, `std::shared_ptr<CachedPartFolderAccess>` and `MountIncarnation` before its prepared write.
- Spec: inventory row 23.

- [ ] **Regressions** `CASWiringExchange.RearmDisallowsByteRetryAtPrepareAndPromote` trips before decode, after preparation and before delayed promotion or destruction. Check `EXPECT_EQ(code, 210)`, `EXPECT_EQ(byte_retries, 0u)`. `CASWiringExchange.UnresolvedPromotionOutranksSupersession` loses the append reply and checks `EXPECT_EQ(answer, CaRelinkPromote::Unresolved)`. Keep live malformed-offer handling and sender confirmation.
- [ ] **Red** `focus='CASWiringExchange.RearmDisallowsByteRetryAtPrepareAndPromote:CASWiringExchange.UnresolvedPromotionOutranksSupersession' && cas_gate t24 red "$focus"` must fail because a stale receiver allows byte retry or forgets an unresolved commit.
- [ ] Admit before decode and retain one access across the delayed handle. Order destruction so the prepared write dies first. Preserve the malformed-offer classification and existing sender confirmation.
- [ ] Check `commitIsUnresolved` first on failure. Require current authority before either return of `MechanismFallbackAllowed`. Propagate stale refusal and preserve whole-fetch retry. Keep abort/destruction on the original build.
- [ ] `cas_gate t24 green "$focus" && cas_gate t24`. Commit as **Keep CAS relink fallback decisions on the admitted receiver**.

### Task 25 · Bind read-triggered maintenance at storage entry {#task-25-bind-read-triggered-maintenance-at-storage-entry}

**Files**
- Modify: `$C/ContentAddressedMetadataStorage.{h,cpp}`, `$C/Pool/CasPool.{h,cpp}`
- Test: `$U/gtest_cas_{operation_gate,directory_probes}.cpp`, `$U/gtest_ca_wiring.cpp`
- Caller migration: `$U/gtest_cas_{gc_shard_incarnation,part_write,pool}.cpp`

**Interfaces**
- Consumes: Tasks 3–5, 18–20 (`beginAccess`, `listRefs`, `namespaceFilesLifeIfReadable`, `namespaceStillLogicallyPresent`, `getView`, `confirmExactRef`).
- Produces: `Pool` exposes `NamespaceListing listNamespaces(Origin origin, const String & prefix)` and `std::vector<String> listMirroredChildren(Origin origin, const String & prefix)`. Storage helpers take `std::optional<NamespaceLifeId> readableNamespaceFilesLife(const AdmittedAccess & access, const RootNamespace & ns) const`, `std::vector<std::string> detachedRefNames(const AdmittedAccess & access, const RootNamespace & ns) const` and `std::vector<std::string> movingRefNames(const AdmittedAccess & access, const RootNamespace & ns) const`.
- Spec: inventory rows 11–12, 16, 40, 43–44.

- [ ] **Regressions** `CASOperationGate.ProbeAndContentReadCannotRestartMaintenance` remounts between a directory probe or offer lookup and its nested read. Check `EXPECT_EQ(code, 210)`, `EXPECT_EQ(successor_recovery_requests, 0u)` and fresh independent recovery. A live empty enumeration checks `EXPECT_EQ(identity_probes, 1u)`.
- [ ] **Red** `focus='CASOperationGate.ProbeAndContentReadCannotRestartMaintenance:ContentAddressedTransaction.StagingEpochMatchesAdmissionGeneration' && cas_gate t25 red "$focus"` must fail because nested helpers admit again during a read.
- [ ] Pass the storage snapshot through path probes, existence, mirrored and shadow listings, file sizes, metadata, read buffers, offer generation, confirmation and read-driven maintenance. Resume catalog and root listings from it. Avoid repeated `store`, `partAccess` and gate calls inside one operation.
- [ ] Move `confirmExactRef` at the storage boundary to the sender’s admitted access. Preserve the empty-proof sentinel and sender confirmation token policy. Give plain reads an access-taking storage boundary now and thread it into plain delegates in Task 31. Keep independent GC and admin paths separate.
- [ ] `cas_gate t25 green "$focus" && cas_gate t25`. Commit as **Use one CAS admission for each storage read and its maintenance**. After approval run `cas_phase phase4`.

## Phase 5 · Transactions, staging and plain objects {#phase-5-transactions-staging-and-plain-objects}

### Task 26 · Bind a transaction once on first use {#task-26-bind-a-transaction-once-on-first-use}

**Files**
- Modify: `$C/ContentAddressedTransaction.{h,cpp}`, `$C/ContentAddressedMetadataStorage.h`
- Test: `$U/gtest_cas_operation_gate.cpp`, `$U/gtest_ca_transaction.cpp`

**Interfaces**
- Consumes: Tasks 3, 25 (`AdmittedAccess`, `beginAccess`, `resumeAccess`, `readableNamespaceFilesLife`, `detachedRefNames`, `movingRefNames`).
- Produces: `ContentAddressedTransaction` defines `std::optional<ContentAddressedMetadataStorage::AdmittedAccess> accessFor(CasOpClass op)` with `std::once_flag bind_once` and `std::optional<Cas::MountIncarnation> origin`. Preserve the existing `createTransaction` factory and public overrides.
- Spec: Bind once, 1–20.

- [ ] **Regressions** `CASTransactionRemount.ConcurrentFirstOpenBindsOnce` parks the first capture. Signal from the second thread immediately before `accessFor`, release the first before waiting for the second. Check `EXPECT_EQ(successful_captures, 1u)` and equal bindings. `CASTransactionRemount.ThrowingFirstOpenAllowsNextBinding` forces the first to throw, then `EXPECT_TRUE(second_bound)`. `CASTransactionRemount.EmptyOverlayKeepsItsOrigin` drains the overlay and checks `EXPECT_EQ(reopen_code, 210)` after rearm.
- [ ] **Red** `focus='CASTransactionRemount.ConcurrentFirstOpenBindsOnce:CASTransactionRemount.ThrowingFirstOpenAllowsNextBinding:CASTransactionRemount.EmptyOverlayKeepsItsOrigin:ContentAddressedTransaction.StagingEpochMatchesAdmissionGeneration' && cas_gate t26 red "$focus"` must fail because two openers can sample independently or reuse a drained transaction.
- [ ] Use `std::call_once` before the first decision, buffer open or overlay change. Return that call’s access on the winning invocation. Emplace the origin only after success, leave a thrown bind retryable, and keep a completed empty binding absent. Later calls recheck class and terminal state through `resumeAccess`. Hold no overlay or pool lock across a hook or I/O.
- [ ] Route direct and delayed opens, commit (`Write` for staged parts, `Remove` when empty), mutations, moves, removals and gated no-ops through `accessFor`. Keep pre-startup factory creation, empty commits, unsupported operations and overlay concurrency semantics. Cover settled absence followed by a write and first use after startup.
- [ ] Move the refusal boundary around second open or move in `StagedMoveOfContentFromBeforeARemountIsRefused` and `MoveFileOfInlineContentFromBeforeARemountIsRefusedAtCommit`. Require the first stale step to fail in each forced order. Keep cross-part, hard-link, base, scratch and no-publication postconditions.
- [ ] `cas_gate t26 green "$focus" && cas_gate t26`. Commit as **Bind each CAS transaction on its first admitted operation**.

### Task 27 · Retain the opener through delayed staging and cleanup {#task-27-retain-the-opener-through-delayed-staging-and-cleanup}

**Files**
- Modify: `$C/ContentAddressedTransaction.{h,cpp}`, `$C/ContentAddressedMetadataStorage.cpp`
- Test: `$U/gtest_cas_{s3_staging,upload_guard}.cpp`, `$U/gtest_ca_transaction.cpp`

**Interfaces**
- Consumes: Tasks 2, 16, 26 (`accessFor`, `requireCurrent`, `BlobSource`, `appendStagedBlobUploads`).
- Produces: Keep `std::unique_ptr<WriteBufferFromFileBase> tryCreateWriteBuffer(const std::shared_ptr<IDiskTransaction> & owner, const std::string & path, size_t buf_size, WriteMode mode, const WriteSettings & settings, bool autocommit)`, `std::unique_ptr<WriteBufferFromFileBase> writeFile(const std::string & path, size_t buf_size, WriteMode mode, const WriteSettings & settings)` and `void cleanupPendingTempFiles() noexcept`.
- Spec: inventory rows 3–4, 6.

- [ ] **Regressions** `CASTransactionRemount.LatePartFinalizeCannotAllocateOrStage` interrupts lazy creation, inline finalize, spill, local finalize and autocommit. Check `EXPECT_EQ(code, 210)`, `EXPECT_EQ(build_delta, 0u)` and local unlink. `CASS3Staging.StaleAbortLeavesOnlyItsOriginalKey` exercises streaming, finalize and abort. Assert `EXPECT_EQ(remote_deletes, 0u)` after rearm and live cleanup once. Run `ContentAddressedTransaction.StagingEpochMatchesAdmissionGeneration` explicitly.
- [ ] **Red** `focus='CASTransactionRemount.LatePartFinalizeCannotAllocateOrStage:CASS3Staging.StaleAbortLeavesOnlyItsOriginalKey:ContentAddressedTransaction.StagingEpochMatchesAdmissionGeneration' && cas_gate t27 red "$focus"` must fail because a deferred callback can open, finalize or delete under the new mount.
- [ ] Capture owner and origin by value through the creation, finalize and autocommit callbacks. Use one snapshot per call, resume the same origin when deferred, and check before handing bytes into `stageBlobPartFile`. Derive staging prefix, envelope and key from this access and the original random suffix.
- [ ] Combine stop and origin checks in `makeUploadGuard`, keep `check_fence_before_finalize` in `CaContentWriteBuffer` and guard direct storage writes and each remote cleanup on success, failure and destruction. Preserve independent local unlink. Leave stale keys for startup. Bind `tryReadFileInFlight` to the original pending key through direct reads and refills.
- [ ] `cas_gate t27 green "$focus" && cas_gate t27`. Commit as **Pin CAS staging and delayed finalizers to the opening transaction**.

### Task 28 · Protect buildless staging and removal marks {#task-28-protect-buildless-staging-and-removal-marks}

**Files**
- Modify: `$C/ContentAddressedTransaction.{h,cpp}`
- Test: `$U/gtest_cas_inline_cap_gaps.cpp`, `$U/gtest_ca_transaction.cpp`

**Interfaces**
- Consumes: Tasks 12, 16, 20–22, 26–27 (`accessFor`, `beginPartWrite`, `BlobSource`, `applyManifestInlineBudget`, `appendStagedBlobUploads`, `dropRefExact`, `repointRef`).
- Produces: Use `PartStaging & stagingFor(const ContentAddressedMetadataStorage::AdmittedAccess & access, const ContentAddressedMetadataStorage::Route & r)`, `PartWriteTxn & buildFor(const ContentAddressedMetadataStorage::AdmittedAccess & access, const ContentAddressedMetadataStorage::Route & r, PartStaging & st)` and `void admitStagedTransfer(const ContentAddressedMetadataStorage::AdmittedAccess & access, const PartStaging & src, PartStaging & dst, const ContentAddressedMetadataStorage::Route & dst_route, bool dst_needs_build)`.
- Spec: inventory rows 6, 15, 18, 20.

- [ ] **Regressions** `CASTransactionRemount.BuildlessDestinationKeepsFirstOrigin` moves `A/old.txt` into buildless `B`, then moves `C/new.bin` there. Trip after admission before either transfer or before allocating `B`’s first build. Repeat for projection rekeys and `replaceFile`. Assert `EXPECT_EQ(code, 210)`, `EXPECT_EQ(destination, before)`, `EXPECT_EQ(successor_builds, 0u)`. `CASTransactionRemount.RemovalMarkCannotRewriteAfterRearm` checks the base and scratch survive.
- [ ] **Red** `focus='CASTransactionRemount.BuildlessDestinationKeepsFirstOrigin:CASTransactionRemount.RemovalMarkCannotRewriteAfterRearm:ContentAddressedTransaction.StagingEpochMatchesAdmissionGeneration' && cas_gate t28 red "$focus"` must fail because the first build overwrites the destination’s earlier authority.
- [ ] Bind each `PartStaging` at insertion, including empty destinations. Bind entries, removal marks, bases and pending blobs to it. Construct values in place. Pass the snapshot to `stagingFor`, `buildFor`, inline budgeting and staged readers even with no build. Keep primitive overlay helpers bound through the staging owner and compare pending sources before deduplication.
- [ ] Before erasure or mutation compare existing destination, incoming source and proposed build against the transaction, then check currentness. Recheck in delegated moves and callbacks. Validate projections, staged merges, `moveFile`, `replaceFile`, `unlinkFile` and vacated bases. Remove `content_epoch`, `requireSameContentEpoch`, `staged_source_epoch` and reassignment in `admitStagedTransfer`. Switch both scratch drops and repoint call sites to the supplied origin.
- [ ] `cas_gate t28 green "$focus" && cas_gate t28`. Commit as **Preserve CAS staging ownership before the first destination build**.

### Task 29 · Transfer pending sources and confirm protected copies {#task-29-transfer-pending-sources-and-confirm-protected-copies}

**Files**
- Modify: `$C/ContentAddressedTransaction.{h,cpp}`
- Test: `$U/gtest_cas_s3_staging.cpp`, `$U/gtest_ca_transaction.cpp`

**Interfaces**
- Consumes: Tasks 16–21, 26, 28 (`accessFor`, `stagingFor`, `buildFor`, `admitStagedTransfer`, `BlobSource`, `resolveCopySource`, `confirmCopySource`).
- Produces: Keep `void createHardLink(const std::string & path_from, const std::string & path_to)`, `void retargetCopySource(const PartRefKey & from, const PartRefKey & to, const RefRename & renamed)` and `void confirmCopySources(const RootNamespace & ns, const String & ref, PartStaging & st, const PendingRefs & blob_refs_with_upload_requests)` bound to the transaction.
- Spec: inventory rows 16, 18, 20.

- [ ] **Regressions** `CASTransactionRemount.BuildlessLinkAndRetargetKeepTheirPins` repeats the buildless `B` order with a link, then parks a retargeted committed link between protection and confirmation. Check `EXPECT_EQ(successor_proofs, 0u)`, `EXPECT_EQ(base_after, base_before)` and no new publication. Live pending hard links in both part orders check `EXPECT_LE(native_copies, 1u)`.
- [ ] **Red** `focus='CASTransactionRemount.BuildlessLinkAndRetargetKeepTheirPins:ContentAddressedTransaction.StagingEpochMatchesAdmissionGeneration' && cas_gate t29 red "$focus"` must fail because a borrowed proof or stale retarget lets the destination publish.
- [ ] Transfer pending source records and the shared copy-attempt flag in `adoptStagedBlob`. Revalidate both sides before staging. Establish destination proofs afresh, including when a duplicate pending source supplies the bytes.
- [ ] Preserve exact pins through `retargetCopySource`. Under the original access, protect the destination before confirming the source, including a retarget. Reject changed or unconfirmable pins without publishing. Keep existing same-transaction liveness controls.
- [ ] `cas_gate t29 green "$focus" && cas_gate t29`. Commit as **Confirm CAS copies under their original pins after protection**.

### Task 30 · Publish and roll back all parts with one binding {#task-30-publish-and-roll-back-all-parts-with-one-binding}

**Files**
- Modify: `$C/ContentAddressedTransaction.{h,cpp}`
- Test: `$U/gtest_cas_parallel_commit.cpp`, `$U/gtest_ca_transaction.cpp`

**Interfaces**
- Consumes: Tasks 12–17, 20–23, 26–29 (`accessFor`, `stagingFor`, `buildFor`, `confirmCopySources`, `fanOutBlobUploads`, `repointRef`, `dropRefExact`, `dropRefIfMatches`, `promoteBuild`).
- Produces: Keep `void commit(const TransactionCommitOptionsVariant & options) override` and `TransactionCommitOutcomeVariant tryCommit(const TransactionCommitOptionsVariant & options) override`. Use `void publishStaging(const ContentAddressedMetadataStorage::AdmittedAccess & access, const RootNamespace & ns, const std::string & ref, PartStaging & st, std::optional<CommitOutcome> & out_slot)`.
- Spec: inventory rows 7–10, 15, 18, 27–28.

- [ ] **Regressions** `CASTransactionRemount.TripInsideEitherScratchDropKeepsReplacement` trips inside each removal closure after observation, for commit and directory rename. Check `EXPECT_EQ(code, 210)` and `EXPECT_EQ(scratch, replacement)`. `CASTransactionRemount.SecondPartCannotBorrowSuccessorAfterFirstCommit` checks `EXPECT_EQ(later_grants, 0u)` and no unrelated rollback. Retain `RewriteStalledAcrossARemountIsRefused` and `RefusedRewriteDestroyedWhileAllocationsFailExits`.
- [ ] **Red** `focus='CASTransactionRemount.TripInsideEitherScratchDropKeepsReplacement:CASTransactionRemount.SecondPartCannotBorrowSuccessorAfterFirstCommit' && cas_gate t30 red "$focus"` must fail because a later part, scratch cleanup or rollback can run under fresh authority.
- [ ] Pass the commit access through each serial part iteration and parallel blob worker, `precommitAndUpload`, confirmation, fan-out, promotion and abandon. Preserve precommit before observation, inline budget, expected base and conditional replacement. Check both scratch closures before any drop.
- [ ] Keep existing result semantics for partial commit and `tryCommit`. Under `OwnerScope::owed` roll back only newly created exact matches on the same origin. In `RewriteStalledAcrossARemountIsRefused`, verify sweep then GC physically remove the scratch-only blob, the old commit gets 210, the base ref stays exact and `dangling == 0`. Preserve `EXPECT_EQ(min_active, floor_with_scratch)` after destruction and `EXPECT_GT(min_active, floor_with_scratch)` after valid drain. Keep the allocation-denial exit test on tracker-enabled builds.
- [ ] `cas_gate t30 green "$focus" && cas_gate t30`. Commit as **Keep CAS part commit and conditional rollback on one origin**.

### Task 31 · Resume plain reads, writes and conflict loops {#task-31-resume-plain-reads-writes-and-conflict-loops}

**Files**
- Modify: `$C/Pool/CasPool.{h,cpp}`, `$C/Pool/CasPlainObjects.{h,cpp}`, `$C/ContentAddressedMetadataStorage.cpp`
- Test: `$U/gtest_cas_{plain_objects,namespace_file_request_profile,ns_file_read_contract}.cpp`
- Caller migration: `$U/gtest_cas_{decommission_catalog_duties,directory_probes,fence_generation,fsck,gc_frontier_gate,ns_file_incarnation,pool,ref_writer}.cpp`, `$U/gtest_ca_wiring.cpp`

**Interfaces**
- Consumes: Tasks 2, 5, 25 (`MountRequests::resume`, `requireCurrent`, `namespaceFilesLifeIfReadable`, `readableNamespaceFilesLife`).
- Produces: `Pool` and `CasPlainObjects` expose `void putNamespaceFile(Origin origin, const NamespaceLifeId & life, const String & name, const String & bytes)`, `void removeNamespaceFile(Origin origin, const NamespaceLifeId & life, const String & name)`, `void putMountpointObject(Origin origin, const String & key, const String & bytes)`, `void removeMountpointObject(Origin origin, const String & key)`, `std::optional<String> getNamespaceFile(Origin origin, const NamespaceLifeId & life, const String & name)`, `std::vector<String> listNamespaceFiles(Origin origin, const NamespaceLifeId & life)`, `std::optional<String> getMountpointObject(Origin origin, const String & key)` and `bool mountpointObjectExists(Origin origin, const String & key)`. Internals use `void casPutObject(Origin origin, const String & full_key, const String & bytes)`, `std::optional<String> casGetObject(Origin origin, const String & full_key)` and `void casRemoveObject(Origin origin, const String & full_key)`. Construct the delegate with `CasPlainObjects(MountRequests & requests_, const Layout & layout_)`.
- Spec: inventory rows 1–2, 13–14, 17, 19.

- [ ] **Regressions** `CASPlainObjects.RearmStopsConflictReheadForBothFamilies` trips between mismatch and recheck on write and delete. Assert `EXPECT_EQ(code, 210)`, `EXPECT_EQ(reissues, 0u)` and unchanged replacement. `CASPlainObjects.HeldDeleteUsesExactlyTheObservedToken` delays application past the last check. Assert changed token survives, repeated token may match exactly once and `EXPECT_EQ(stale_installs, 0u)`. Keep the live re-head control.
- [ ] **Red** `focus='CASPlainObjects.RearmStopsConflictReheadForBothFamilies:CASPlainObjects.HeldDeleteUsesExactlyTheObservedToken' && cas_gate t31 red "$focus"` must fail because a plain delegate admits afresh on retry or accepts a stale reply.
- [ ] Give plain delegates the pool’s `MountRequests` and matching fixture plane. Carry the original operation through presence-only CAS, GET, list pages, existence and `removeCurrent`. Thread storage reads from Task 25 through these methods. Preserve no extra GET on write and zero catalog reads for a held life. Convert all plain fixture calls now. Limit the pool forwarding forms to the verbatim transaction entries that switch in Tasks 32–33 and 35.
- [ ] Drop the old `CasPlainObjects` overloads as the pool switches. Journal expected absence and repeated content tokens separately from changed tokens. Preserve late application with the old precondition, even on mountpoint keys. Prevent a second send and discard stale authoritative continuations.
- [ ] `cas_gate t31 green "$focus" && cas_gate t31`. Commit as **Resume CAS plain object retries on the deciding origin**.

### Task 32 · Freeze verbatim buffers at open {#task-32-freeze-verbatim-buffers-at-open}

**Files**
- Modify: `$C/ContentAddressedTransaction.cpp`
- Test: `$U/gtest_cas_{ns_file_read_contract,directory_probes}.cpp`, `$U/gtest_ca_transaction.cpp`, `$U/gtest_ca_wiring.cpp`

**Interfaces**
- Consumes: Tasks 5, 26–27, 31 (`accessFor`, `writeFile`, `namespaceLife`, `getNamespaceFile`, `getMountpointObject`, `putNamespaceFile`, `putMountpointObject`).
- Produces: Keep `std::unique_ptr<WriteBufferFromFileBase> writeFile(const std::string & path, size_t buf_size, WriteMode mode, const WriteSettings & settings)` and `void CaInlineWriteBuffer::finalizeImpl()`.
- Spec: inventory rows 1–2.

- [ ] **Regressions** `CASTransactionRemount.VerbatimOpenOwnsEmptyRewriteAndAppend` opens both families through both entry points, remounts, writes replacement bytes, then finalizes. Assert `EXPECT_EQ(code, 210)`, `EXPECT_EQ(bytes, replacement)` and `EXPECT_EQ(token, replacement_token)`. For live append `EXPECT_EQ(bytes, prefix + suffix)` with one prefix read. Keep `DelayedInlineFinalizeCannotChangeSuccessorTokenOrBytes`.
- [ ] **Red** `focus='CASTransactionRemount.VerbatimOpenOwnsEmptyRewriteAndAppend' && cas_gate t32 red "$focus"` must fail because the delayed inner creation reads a new prefix or life.
- [ ] Resolve namespace life or mountpoint key at outer open, including lazy and empty buffers. Freeze the append prefix and final payload. Carry the opening origin and lifetime pin across delayed construction and finalize. Never reread the append base on token conflict.
- [ ] Resume before writing either family and before reporting success. Keep the single-appender assumption, unsupported content append and verbatim autocommit semantics.
- [ ] `cas_gate t32 green "$focus" && cas_gate t32`. Commit as **Freeze CAS verbatim writes and append bases at open**.

### Task 33 · Keep both halves of a verbatim move together {#task-33-keep-both-halves-of-a-verbatim-move-together}

**Files**
- Modify: `$C/ContentAddressedTransaction.cpp`
- Test: `$U/gtest_cas_ns_file_incarnation.cpp`, `$U/gtest_ca_transaction.cpp`

**Interfaces**
- Consumes: Tasks 25–26, 31–32 (`accessFor`, `readableNamespaceFilesLife`, `mountpointObjectExists`, `removeNamespaceFile`, `removeMountpointObject`, `writeFile`).
- Produces: Keep `void moveFile(const std::string & path_from, const std::string & path_to)`, `void replaceFile(const std::string & path_from, const std::string & path_to)` and `void unlinkFile(const std::string & path, bool if_exists, bool should_remove_objects)`.
- Spec: inventory rows 13–14, 19–20.

- [ ] **Regressions** `CASTransactionRemount.VerbatimMoveStopsBeforeSourceRemoval` trips after destination copy and before source delete for each family and delegated replacement. Check `EXPECT_EQ(code, 210)`, `EXPECT_TRUE(source_exists)` and `EXPECT_EQ(copy, original)`. `CASTransactionRemount.UnlinkIfExistsDoesNotRecheckOnSuccessor` checks `EXPECT_EQ(successor_deletes, 0u)` and no namespace birth.
- [ ] **Red** `focus='CASTransactionRemount.VerbatimMoveStopsBeforeSourceRemoval:CASTransactionRemount.UnlinkIfExistsDoesNotRecheckOnSuccessor' && cas_gate t33 red "$focus"` must fail because an admitted copy is followed by a fresh source delete.
- [ ] Carry one access from existence and non-creating resolution through source read, destination decision, copy and conditional removal. Validate before replacing a destination or taking a delegated path. Keep `if_exists` and stopped-owner behavior.
- [ ] Preserve earlier copies, even when both names remain. Keep missing-life deletes non-creating and current operations on their original request profile.
- [ ] `cas_gate t33 green "$focus" && cas_gate t33`. Commit as **Bind CAS verbatim moves and unlinks to one access**. After approval run `cas_phase phase5`.

## Phase 6 · Namespace removal and writer duties {#phase-6-namespace-removal-and-writer-duties}

### Task 34 · Bind removal to the first catalog observation {#task-34-bind-removal-to-the-first-catalog-observation}

**Files**
- Modify: `$C/Pool/CasPool.{h,cpp}`, `$C/Pool/CasRefLedger.{h,cpp}`
- Test: `$U/gtest_cas_{ref_catalog_birth_wiring,ref_writer,ref_lane_exception_safety}.cpp`
- Caller migration: `$U/gtest_cas_{deadline_gaps,decommission_catalog_duties,gc_frontier_gate,gc_intents,ns_file_incarnation,pool,recovery_streaming,ref_chunked_flush,ref_read_contract,ref_recovery_cas_walk,shared_deadline,throttling_gate,truncate_reclaim,writer_duties}.cpp`

**Interfaces**
- Consumes: Tasks 2, 4–5, 7 (`resume`, `requireCurrent`, `acquireMutableRefTableRuntime`, `namespaceLifeAdmittedAt`, `mutateRefsAfterWriterCleanup`).
- Produces: `Pool` and `CasRefLedger` expose `DropNamespaceStats dropNamespace(Origin origin, const RootNamespace & ns)` and `DropNamespaceStats dropNamespace(Origin origin, const NamespaceLifeId & life)`. Ledger uses `DropNamespaceStats dropNamespaceImpl(Origin origin, const RootNamespace & ns, const std::optional<UInt128> & expected_incarnation)`.
- Spec: inventory rows 12, 30–31.

- [ ] **Regressions** `CASRefCatalogBirthWiring.RemountAfterCreatingReadCannotCancelOrReopen` holds the initial catalog result, rearms and replaces the row. Assert `EXPECT_EQ(code, 210)`, `EXPECT_EQ(cancel_writes, 0u)` and `EXPECT_EQ(row, replacement)`. Keep `DropAdmittedBeforeAFenceMoveCannotCancelTerminalCreating` and `NamespaceRemovalAdmittedBeforeAFenceMoveIsRefused`. At the production exact-life overload also park after selection, remount and recover the same life. Require 210, no terminal append and a successful fresh read. A new live caller can still remove that life. Preserve the streaming and recovery walk fixtures’ catalog and byte budgets.
- [ ] **Red** `focus='CASRefCatalogBirthWiring.RemountAfterCreatingReadCannotCancelOrReopen' && cas_gate t34 red "$focus"` must fail because entry or cancellation still samples its own generation.
- [ ] Introduce the two origin-taking routes through `Pool` and ledger. Resume the initial origin for the first catalog read, exact requested life match and cancellation of only the observed stalled `Creating` row. Revalidate after waits and unresolved responses. Migrate direct namespace removal calls, including both recovery suites. Preserve the exact old origin across selection. Convert the facade’s two fixture calls in Task 35 when its own signature changes.
- [ ] Carry it into runtime acquisition and `beginRemoving`. Preserve the uncertainty barrier across a possibly landed transition, reread and conflicting removal. Keep the queue pre-drain temporarily until Task 38 changes both wrappers together.
- [ ] `cas_gate t34 green "$focus" && cas_gate t34`. Commit as **Use the initial CAS removal admission for catalog cancellation**.

### Task 35 · Stop table moves and recursive removal between items {#task-35-stop-table-moves-and-recursive-removal-between-items}

**Files**
- Modify: `$C/ContentAddressedTransaction.cpp`, `$C/Parts/PartFolderAccess.{h,cpp}`
- Test: `$U/gtest_cas_{operation_gate,gc_frontier_gate,ns_file_incarnation}.cpp`, `$U/gtest_ca_transaction.cpp`
- Caller migration: `$U/gtest_cas_part_folder_access.cpp`

**Interfaces**
- Consumes: Tasks 20, 22–23, 25–26, 28, 31, 33–34 (`accessFor`, `renameCommittedRef`, `republishRef`, `dropRefIfPresent`, `listNamespaces`, `readableNamespaceFilesLife`, `dropNamespace`).
- Produces: `CachedPartFolderAccess` exposes `void dropNamespace(Origin origin, const RootNamespace & ns)`. Keep `void removeDirectory(const std::string & path)`, `void removeRecursive(const std::string & path, const ShouldRemoveObjectsPredicate & should_remove_objects)` and `void moveDirectory(const std::string & path_from, const std::string & path_to)`.
- Spec: inventory rows 11–13, 17–18, 30.

- [ ] **Regressions** `CASTransactionRemount.TableMoveCannotResumeAtTheNextRef` rebinds an observed source or remounts after one republish or file copy. `CASTransactionRemount.RecursiveDropStopsBetweenItems` trips between detached, moving, shadow, backup-prefix and namespace-file iterations. Check `EXPECT_EQ(code, 210)`, `EXPECT_EQ(later_mutations, 0u)`, published destinations retained and replacement sources intact.
- [ ] **Red** `focus='CASTransactionRemount.TableMoveCannotResumeAtTheNextRef:CASTransactionRemount.RecursiveDropStopsBetweenItems' && cas_gate t35 red "$focus"` must fail because an iteration or final namespace drop acquires the successor.
- [ ] Take the initial origin through `removeDirectory`, `removeRecursive` and `moveDirectory`. Pass the same snapshot into listings and detached/moving helpers. Send the observed source even without explicit `expected`. Recheck before each file, ref, namespace birth and final drop. Preserve immediate-call semantics and existing shutdown ownership.
- [ ] Stop the outer loop on supersession, even when a previous destination or `Removing` row is durable. Pass the original access through each namespace file and the final namespace call. Preserve the backup-prefix and shadow scoping checks.
- [ ] `cas_gate t35 green "$focus" && cas_gate t35`. Commit as **Stop CAS table moves and recursive removal at the next stale step**.

### Task 36 · Drain only under a validated claimant {#task-36-drain-only-under-a-validated-claimant}

**Files**
- Modify: `$C/Pool/CasPool.{h,cpp}`
- Test: `$U/gtest_cas_{writer_duties,ref_writer,forget,deadline_gaps,shared_deadline}.cpp`

**Interfaces**
- Consumes: Tasks 2, 7, 12, 15 (`requireCurrent`, `appendRefOpsIfBorn`, `enqueueWriterCleanupDuty`, `WriterCleanupDuty`).
- Produces: `Pool` completes `void drainWriterCleanupDuties(Origin origin, const RootNamespace & ns)` and `template <typename Mutation> decltype(auto) mutateRefsAfterWriterCleanup(Origin origin, const RootNamespace & ns, Mutation && mutation)`. Keep `bool writerCleanupDutiesPending() const`.
- Spec: inventory rows 28–29, 34–36, 43.

- [ ] **Regressions** `CASWriterDuties.DefeatedRearmCannotRetireAnOlderDuty` queues a duty, publishes a higher epoch and trips again. Check `EXPECT_EQ(capture_code, 210)`, `EXPECT_EQ(min_active, pinned)` through failed rearm, then one local retirement, zero duty I/O after successful `tryRemountOnce`. `CASWriterDuties.OldDrainerCannotPopNewDuty` parks before pop, remounts, enqueues both a successor duty and a late old destructor, then checks `EXPECT_TRUE(new_duty_pending)`. In `CleanupDutyOfAnUnbornNamespaceBirthsNothing` require a valid caller and zero catalog or `_ckpt` birth.
- [ ] **Red** `focus='CASWriterDuties.DefeatedRearmCannotRetireAnOlderDuty:CASWriterDuties.OldDrainerCannotPopNewDuty' && cas_gate t36 red "$focus"` must fail because an epoch publication alone can discharge debt or a blocked drainer pops new work.
- [ ] Check before entry. Serialize a single drainer per namespace using `writer_cleanup_mutex`. Revalidate after waits, before each item and before popping that exact front. Unlock for I/O and retirement. Always release and wake. Preserve stop and query causes. `OwnerScope::owed` never changes the origin.
- [ ] On match use the ledger’s `appendRefOpsIfBorn` directly. Pop only after exact removal or proven absence. Retire once outside the queue lock and continue to empty. Failure keeps the front and floor. Only a current same-domain drainer may retire an older epoch locally. Test foreign, equal or higher mismatched duties as `LOGICAL_ERROR`. A successful arm must use a strictly higher durable counter value. Mere epoch publication proves nothing while the fence remains closed.
- [ ] Keep retirement lazy. Neither remount nor teardown drains old sequences. Check pending and failed-enqueue debt prevent clean farewell from `Pool` destruction and `forgetDisk`. Retain the stopped drainer, killed query and settlement retry controls.
- [ ] `cas_gate t36 green "$focus" && cas_gate t36`. Commit as **Validate the CAS cleanup drainer before every settlement**.

### Task 37 · Close and cancel only the removed runtime {#task-37-close-and-cancel-only-the-removed-runtime}

**Files**
- Modify: `$C/Pool/CasRefLedger.{h,cpp}`, `$C/Pool/CasPool.{h,cpp}`, `$C/Pool/CasMountRuntime.{h,cpp}`
- Test: `$U/gtest_cas_{ref_writer,ref_chunked_flush}.cpp`
- Caller migration: `$U/gtest_cas_detached_work.cpp`

**Interfaces**
- Consumes: Tasks 4, 7, 12, 34, 36 (`RefTableRuntime`, `appendRefOpsOnRuntime`, `PartWriteTxn::admission`, `dropNamespace`, `dropNamespaceImpl`, `drainWriterCleanupDuties`).
- Produces: `Pool` and `CasMountRuntime` expose `void cancelInflightBuildsForNamespace(Origin origin, const RootNamespace & ns)`. Inject `std::function<void(Origin, const RootNamespace &)> cancel_inflight_builds`. Keep `DropNamespaceStats dropNamespaceImpl(Origin origin, const RootNamespace & ns, const std::optional<UInt128> & expected_incarnation)`.
- Spec: inventory rows 31–32.

- [ ] **Regressions** `CASRefWriterNamespaceRemoval.LateTerminalCannotCancelSuccessorBuild` parks after terminal durability, rearms and registers a new build. Assert `EXPECT_FALSE(new_build_cancelled)` and no stale runtime install. `CASRefWriterNamespaceRemoval.AmbiguousRemovingKeepsLaneClosed` checks `EXPECT_FALSE(ordinary_append_allowed)` and exact-life resumption. Retain `DropNamespaceOverOpCapSucceeds`.
- [ ] **Red** `focus='CASRefWriterNamespaceRemoval.LateTerminalCannotCancelSuccessorBuild:CASRefWriterNamespaceRemoval.AmbiguousRemovingKeepsLaneClosed' && cas_gate t37 red "$focus"` must fail because a late removal cancels by name across generations.
- [ ] Keep one runtime for all terminal binding removals across epochs and the final `RemoveNamespace`. Authorize only this terminal append, suppress ordinary sweep and preserve lane closure and shutdown semantics. Resume an existing `Removing` on its exact life. Verify `ServerShutdownAfterPossibleRemovingWriteRetainsClosure` and `ShutdownAfterTerminalRecordDoesNotStopRemoval` through the full release gate.
- [ ] Define normal completion solely as durable terminal evidence for the initial life, proven absence of name or life, or exact creator cancellation. Throw on mismatch, failed cancellation, ambiguity or failed append. Cancel only matching namespace and origin after durable removal. Recheck under registry ownership. Change the injected cancellation lambda in `ManualDetachedLedger` with the ledger constructor and the `Pool` binding in this commit.
- [ ] `cas_gate t37 green "$focus" && cas_gate t37`. Commit as **Constrain CAS terminal removal and build cancellation to one runtime**.

### Task 38 · Settle the exact queue prefix claimed by a remover {#task-38-settle-the-exact-queue-prefix-claimed-by-a-remover}

**Files**
- Modify: `$C/Pool/CasPool.{h,cpp}`
- Test: `$U/gtest_cas_{writer_duties,ref_writer,gc_intents}.cpp`

**Interfaces**
- Consumes: Tasks 15, 34, 36–37 (`WriterCleanupDuty`, `dropNamespace`, `dropNamespaceImpl`, `writerCleanupDutiesPending`, `cancelInflightBuildsForNamespace`).
- Produces: Both `Pool` overloads keep `DropNamespaceStats dropNamespace(Origin origin, const RootNamespace & ns)` and `DropNamespaceStats dropNamespace(Origin origin, const NamespaceLifeId & life)`. Use `std::shared_ptr<const WriterCleanupDuty>` identity at `pending.back()` as the inclusive boundary.
- Spec: inventory rows 29–32.

- [ ] **Regressions** `CASWriterDuties.RemovingRetrySettlesOnlyItsClaim` fails the terminal append once and retries both overloads. Assert `EXPECT_TRUE(pending_after_failure)`, `EXPECT_EQ(cleanup_appends, 0u)` and `EXPECT_EQ(retired, 1u)` on success. `CASWriterDuties.EmptyClaimCannotReleaseAnotherRemover` parks A with `removal_attempt_active` and empty queue, enqueues, lets same-origin B claim and wait for A, then enqueues a lower sequence. Check `EXPECT_TRUE(b_still_owns_after_a)`, `EXPECT_EQ(claim_retirements, 1u)` and `EXPECT_TRUE(later_pending)`.
- [ ] **Red** `focus='CASWriterDuties.RemovingRetrySettlesOnlyItsClaim:CASWriterDuties.EmptyClaimCannotReleaseAnotherRemover' && cas_gate t38 red "$focus"` must fail because pre-drain blocks a `Removing` retry or an empty claimant steals B’s work.
- [ ] Change `DropNamespaceOverloadsServicePendingDutyBeforeRemoval` to assert settlement after removal with no cleanup append. Check retained claims on mismatched life, failed cancellation and ambiguous outcomes, plus remount after a proven terminal result.
- [ ] Bypass `mutateRefsAfterWriterCleanup` in both wrappers. Before the first read wait for `draining` to clear under `writer_cleanup_mutex`, revalidate and claim only a nonempty queue. Mark it draining and copy its tail pointer. Empty means no settlement or release. Unlock before calling the ledger. Do not pass a drain callback.
- [ ] On proven success pop only through the claimed pointer, accepting matching origins or older epochs in this domain. The proof survives a later trip. Retire each sequence once under `builds_mutex` outside the queue lock. Leave every later enqueue pending. Only the claim holder clears the flag and wakes on all exits, including exceptions. Assert B observes the terminal record, retires only its claimed prefix once and releases its own flag.
- [ ] `cas_gate t38 green "$focus" && cas_gate t38`. Commit as **Settle only the writer duties claimed by CAS namespace removal**. After approval run `cas_phase phase6`.

## Phase 7 · Renewal, decommission and scheduled work {#phase-7-renewal-decommission-and-scheduled-work}

### Task 39 · Capture renewal generation under the driver lease {#task-39-capture-renewal-generation-under-the-driver-lease}

**Files**
- Modify: `$C/Pool/CasMountRuntime.{h,cpp}`, `$C/Pool/CasServerRoot.{h,cpp}`
- Test: `$U/gtest_cas_{heartbeat,mount,mount_runtime}.cpp`
- Caller migration: `$U/gtest_cas_{event_log,gc_ack_floor,pool}.cpp`

**Interfaces**
- Consumes: Tasks 1–2 (`fenceGeneration`, `CasRequests::resume`). `AdmittedRenewerCall admitRenewerCall(RenewalDriverState required, RenewalDriverState active)`, `MountRenewResult renewForRemount(const MountRenewOperationEnvironment & environment)` and `MountRenewResult renewUntilDefinitive(const MountRenewOperationEnvironment & environment)`.
- Produces: `CasMountRuntime::AdmittedRenewerCall` retains `std::unique_ptr<DriverLease> lease` and `MountLeaseRenewer * renewer`, adding `uint64_t admitted_generation`. `MountLeaseRenewer` uses `MountRenewResult renew(uint64_t admitted_generation, const MountRenewOperationEnvironment & environment)` and `MountRenewResult renewOn(CasOperation & op, const MountRenewOperationEnvironment & environment, bool until_definitive)`.
- Spec: inventory rows 47, 52.

- [ ] **Regressions** `CASMountRuntime.TripAfterDriverAdmissionPreventsWriterRenewal` trips before the operation starts, including direct, startup redo and bounded admin calls. Check `EXPECT_EQ(stale_sends, 0u)`. `CASHeartbeat.LateRenewalCannotOverwriteNewSlot` holds application until the slot changes. Assert `EXPECT_EQ(slot_token, new_token)` and `EXPECT_EQ(reissues, 0u)` after refusal.
- [ ] **Red** `focus='CASMountRuntime.TripAfterDriverAdmissionPreventsWriterRenewal:CASHeartbeat.LateRenewalCannotOverwriteNewSlot' && cas_gate t39 red "$focus"` must fail because writer renewal currently admits inside the I/O path.
- [ ] Capture renewer and generation in both `admitRenewerCall` and `renewalLoop` under `driver_mutex`. Hold the driver lease across unlocked I/O. Distinguish the actual plane, including bounded worker calls.
- [ ] Resume the saved writer generation with `environment.live` and pass that operation to `renewOn`. Keep `renewForRemount` and `renewUntilDefinitive` on lease operations. Preserve token, attempt ID, frozen bytes, progress and retries. Migrate all direct fixture calls with `MountLeaseRenewer::renew`, including `gtest_cas_pool.cpp:5789`, `gtest_cas_gc_ack_floor.cpp:853` and `gtest_cas_event_log.cpp:347`. Use the issuing plane’s admitted generation. Remove the old signature here.
- [ ] `cas_gate t39 green "$focus" && cas_gate t39`. Commit as **Save CAS writer renewal admission with its driver lease**.

### Task 40 · Install renewal deadlines under the correct plane {#task-40-install-renewal-deadlines-under-the-correct-plane}

**Files**
- Modify: `$C/Pool/CasMountRuntime.{h,cpp}`, `$C/Pool/CasServerRoot.h`
- Test: `$U/gtest_cas_{mount_runtime,pool,gc_ack_floor,event_log}.cpp`

**Interfaces**
- Consumes: Task 39 (`AdmittedRenewerCall`, `renew`, `renewOn`). `uint64_t renewRenewerOnce(AdmittedRenewerCall call, RenewalDriverState active, bool propagate_failure, bool worker_call)`.
- Produces: Define `enum class RenewalPlane` with `Writer` and `Lease`, and `RenewalDriverState DriverLease::finish(RenewalDriverState ordinary_destination, const AdmittedRenewerCall & call, RenewalPlane plane, const MountRenewResult & result)`. Retain the result-free `RenewalDriverState finish(RenewalDriverState ordinary_destination)` for non-renewal transitions.
- Spec: inventory rows 47, 51–52.

- [ ] **Regressions** `CASMountRuntime.TripAfterRenewCommitCannotPublishWriterDeadline` trips just before `finish`. Check `EXPECT_EQ(deadline, prior)` and driver release. `CASMountRuntime.LeaseRedoAndExpiredBackgroundRenewalInstall` checks `EXPECT_EQ(deadline, attempt_start + ttl)` with latch closed and after expiry respectively, and `EXPECT_TRUE(lost_until_rearm)` on redo.
- [ ] **Red** `focus='CASMountRuntime.TripAfterRenewCommitCannotPublishWriterDeadline:CASMountRuntime.LeaseRedoAndExpiredBackgroundRenewalInstall' && cas_gate t40 red "$focus"` must fail because a stale committed call refreshes the deadline or lease redo is blocked.
- [ ] Recheck direct renewals, acknowledgment floors and event attribution with the explicit generation from Task 39. Keep the `CASForget` and `CASFenceGeneration` suites green.
- [ ] Under `driver_mutex` directly verify active driver ownership, lease and renewer identity. Only a matching `Committed` result may publish before release. For writer calls check the same `readFence` snapshot for clear latch and `call.admitted_generation == fenceGenerationOf(fence.state)`. Avoid `op.admitted` and reentrant callbacks. The lease plane skips writer-fence checks.
- [ ] Keep stopping, park-request, terminal and scheduling transitions. Verify `tryRemountOnce` still trips at step zero under `remount_mutex`, checks intent, identity, catalog and ownership, claims, rechecks owner, installs renewer, publishes epoch, joins recovery, quiesces publishers, clears slots and redoes the lease before one `compare_exchange_strong` from that word.
- [ ] Assert failed CAS leaves the fence closed and skips `noteRemounted`. Keep retries at 1, 2, 4, 8, 16 then 30 seconds capped, including unscheduled trips. Preserve `lockTerminalPublication`, both `FORGET` trips around join, restart/replacement, identity loss and earned farewell. Keep the existing model controls listed below.
- [ ] `cas_gate t40 green "$focus" && cas_gate t40`. Commit as **Check CAS driver ownership and plane before deadline installation**.

### Task 41 · Carry the admin claim through the victim drain {#task-41-carry-the-admin-claim-through-the-victim-drain}

**Files**
- Modify: `$C/Pool/CasPool.h`, `$C/Tools/CasDecommission.cpp`, `$C/Gc/CasOrphanManifestSweep.{h,cpp}`
- Test: `$U/gtest_cas_{decommission,decommission_catalog_duties,orphan_manifest_sweep,sweep_deletion_premise}.cpp`

**Interfaces**
- Consumes: Tasks 1–2, 34, 38–40 (`captureMountIncarnation`, `resumeMount`, `dropNamespace`, `renew`).
- Produces: `Tombstone writeTombstone(Origin origin, CasOperation & control, Pool & admin, const Layout & layout, const String & srid, UInt128 victim_uuid, uint64_t admin_epoch, std::vector<String> & warnings)`, `void drainVictim(Origin origin, Pool & admin, const CasRefCatalog::Snapshot & catalog_cut, const String & victim_srid, DecommissionReport & report, bool & gc_round_needed)` and `uint64_t sweepNamespace(Origin origin, Pool & store, const RootNamespace & ns, const BuildPrefix & prefix, std::vector<String> * warnings = nullptr)`.
- Spec: inventory rows 45–46, 64.

- [ ] **Regressions** `CASDecommission.TripBetweenVictimPrefixesStopsTheDrain` stops after the first prefix and separately before tombstone submission. Check `EXPECT_EQ(next_prefix_requests, 0u)`, `EXPECT_EQ(admin_epoch, origin.writerEpoch())` and no earned farewell on uncertainty. Retain `FencedAdminFailsInsteadOfRemounting`, exact-life rebirth, claim confirmation and rollback controls.
- [ ] **Red** `focus='CASDecommission.TripBetweenVictimPrefixesStopsTheDrain' && cas_gate t41 red "$focus"` must fail because a later drain stage acquires fresh authority.
- [ ] Allow `decommissionPoolMember` to capture once after `openForDecommission`. Derive and check `admin_epoch` from it. Retain the preflight cut and exact victim evidence. Resume this claim for tombstone, life-specific drops, each build sweep, `deleteListedPrefix`, staging and server roots.
- [ ] Keep the separate control operation for exact confirmation, rollback and verification after pool release. Preserve withheld farewell, GC notification for partial progress and the special late-tombstone limitation. Never drain via control. Keep the regular orphan sweep on GC authority.
- [ ] `cas_gate t41 green "$focus" && cas_gate t41`. Commit as **Bind CAS decommission writes to the original admin claim**.

### Task 42 · Gate startup staging deletes {#task-42-gate-startup-staging-deletes}

**Files**
- Modify: `$C/Pool/CasServerRoot.{h,cpp}`, `$C/ContentAddressedMetadataStorage.cpp`
- Test: `$U/gtest_cas_s3_staging.cpp`

**Interfaces**
- Consumes: Tasks 1–3, 27 (`captureMountIncarnation`, `requireCurrent`, `cleanupPendingTempFiles`).
- Produces: `void sweepOwnMountStaging(Pool & pool, Origin origin, IObjectStorage & object_storage, const String & mount_staging_prefix) noexcept`.
- Spec: inventory row 5.

- [ ] **Regressions** `CASStagingSweeper.TripAfterListOrFirstDeleteStopsCleanup` remounts after listing and separately after one delete. Assert `EXPECT_EQ(deletes, allowed_prefix_count)` with 0 or 1 respectively, `EXPECT_TRUE(successor_key_exists)` and no new list. Keep old, flat legacy, nested member, equal/newer and deeper-path controls.
- [ ] **Red** `focus='CASStagingSweeper.TripAfterListOrFirstDeleteStopsCleanup:ContentAddressedTransaction.StagingEpochMatchesAdmissionGeneration' && cas_gate t42 red "$focus"` must fail because an old list can continue deleting under the next mount.
- [ ] At writable S3 startup capture from the local pool before listing. Derive the epoch boundary from the value. Validate before list and each direct delete, outside the per-key catch so loss terminates the pass. Keep the `noexcept` boundary, prefix parsing and strictly older epoch rule.
- [ ] Skip read-only and local startup cleanup. Preserve the possibility that a late upload remains after a pass. Update every direct sweeper fixture to use a real captured origin.
- [ ] `cas_gate t42 green "$focus" && cas_gate t42`. Commit as **Stop CAS startup staging cleanup on admission loss**.

### Task 43 · Bind scheduled creator cancellation independently of GC {#task-43-bind-scheduled-creator-cancellation-independently-of-gc}

**Files**
- Modify: `$C/Pool/CasPool.cpp`, `$C/Pool/CasRefLedger.{h,cpp}`
- Test: `$U/gtest_cas_{own_creating_cleanup,gc_teardown_stop,gc_round_interleave,forget}.cpp`
- Caller migration: `$U/gtest_cas_{gc_frontier_gate,shared_deadline}.cpp`

**Interfaces**
- Consumes: Tasks 1–2, 4–5 (`captureMountIncarnation`, `resume`, `requireCurrent`, `namespaceLifeAdmittedAt`).
- Produces: Keep `void Pool::cancelIdleOwnCreatingRows(const std::function<bool()> & stop_requested = {})`. Ledger takes `void cancelIdleOwnCreatingRows(Origin origin, const Liveness & alive, std::function<void(uint64_t)> pause, const std::function<bool()> & stop_requested = {})`.
- Spec: inventory rows 39, 53–55.

- [ ] **Regressions** `CASOwnCreatingCleanup.RearmAfterSelectionStopsOnlyTheScheduler` pauses after selecting the row. Rearm with a concurrent GC round. Check `EXPECT_EQ(old_cancels, 0u)`, `EXPECT_TRUE(gc_kept_lease)` and cursor/stop behavior on a fresh pass. Retain stop-before-pass and stop-on-conflict cases.
- [ ] **Red** `focus='CASOwnCreatingCleanup.RearmAfterSelectionStopsOnlyTheScheduler' && cas_gate t43 red "$focus"` must fail because a selected creator can be cancelled by a newly admitted operation.
- [ ] Capture once in the pool before selection. Reuse its epoch pair, generation and `resume` with the exact liveness, pause and stop predicate through each exact row decision. Preserve bounded work, cursor and conflict behavior.
- [ ] Keep GC reconciliation under its own cut and lease. Verify a GC fence of this server remains visible to the writer while the GC heartbeat and completed-removal cleanup continue independently. GC never writes the foreground terminal append.
- [ ] `cas_gate t43 green "$focus" && cas_gate t43`. Commit as **Bind scheduled CAS creator cleanup to its selecting admission**. After approval run `cas_phase phase7`.

## Phase 8 · Restricted authorities, fixtures and adapter removal {#phase-8-restricted-authorities-fixtures-and-adapter-removal}

### Task 44 · Expose read-only diagnostics and verify late hints {#task-44-expose-read-only-diagnostics-and-verify-late-hints}

**Files**
- Modify: `$C/Pool/CasPool.{h,cpp}`, `$C/ContentAddressedMetadataStorage.{h,cpp}`, `src/Storages/System/StorageSystemContentAddressedMounts.cpp`
- Test: `$U/gtest_cas_{empty_proof,hot_keys,pool,part_write}.cpp`

**Interfaces**
- Consumes: Tasks 1–3, 25 (`MountAccess::open`, `beginAccess`, `listNamespaces`). `SentinelProbeResult probeSentinel(CasOperation & op, const String & key, const Retry & policy)` and `std::vector<MountInfo> listMounts(CasOperation & op, const Layout & layout, uint64_t now_ms, uint64_t skew_margin_ms)`.
- Produces: `Pool` exposes `SentinelProbeResult probePoolIdentity()` and `std::vector<MountInfo> inspectMounts(uint64_t now_ms, uint64_t skew_margin_ms)`. Make `const ObjectStoragePtr & objectStorage() const` private to staging.
- Spec: inventory rows 48, 53–54, zombie equivalence.

- [ ] **Regressions** `CASEmptyProof.ReadOnlyDiagnosticsNeedNoWriterAdmission` checks `EXPECT_EQ(probes, 1u)`, visible mount rows after a trip and zero mutations. `CASHotKeys.LateHintRequiresAuthoritativeReread` delivers a stale positive or negative after replacement. Check `EXPECT_EQ(answer, fresh_answer)` and `EXPECT_EQ(stale_installs, 0u)` with token-validated writes.
- [ ] **Red** `focus='CASEmptyProof.ReadOnlyDiagnosticsNeedNoWriterAdmission:CASHotKeys.LateHintRequiresAuthoritativeReread' && cas_gate t44 red "$focus"` must fail because diagnostic callers still require a writable plane or a late hint decides the result.
- [ ] Replace storage and system-table raw plane access with these operations. Preserve the authoritative uncached `Retry::once` empty proof, open-plane slot listing, expired-mount visibility and per-disk error handling. Limit direct object storage to the existing staging adapters.
- [ ] Exercise the shared hint cache across a delayed reply. Keep existing reread and token checks, including conflict, absence and repeated tokens. Audit the storage and system probes for zero data-write authority.
- [ ] `cas_gate t44 green "$focus" && cas_gate t44`. Commit as **Expose narrow CAS identity and mount diagnostics**.

### Task 45 · Restrict raw evidence and prepared entry creation {#task-45-restrict-raw-evidence-and-prepared-entry-creation}

**Files**
- Modify: `$C/Pool/CasPartWriteTxn.h`, `$C/Parts/PartFolderAccess.h`
- Test: `$U/gtest_cas_{b140_dangle,gc_leak,gc_shard_incarnation,part_write_root_dangle,protocol_scenarios}.cpp`, `$U/cas_test_helpers.h`
- Caller migration: `$U/gtest_cas_{gc_intents,part_write,pool,promote_republish}.cpp`

**Interfaces**
- Consumes: Tasks 1, 12, 16–17, 20–21, 24, 29–30 (`MountAccess::adopt`, `admission`, `prepareEntries`, `publishEntries`, `repointRef`, `prepareAdoptFromManifest`, `confirmCopySources`).
- Produces: Keep `void PartWriteTxn::adoptEvidence(const ManifestEntry & entry)` private. Route intentional test cases through `static void tests::MountAccess::adopt(PartWriteTxn & build, const ManifestEntry & entry)`.
- Spec: inventory rows 8, 16, 22–23, 25.

- [ ] **Regressions** `CASProtocol.RawEvidenceRequiresAConfirmedPath` defines a dependent `CanAdopt` concept for a public call. Check `static_assert(!CanAdopt<PartWriteTxn>)` and `EXPECT_FALSE(unprotected_proof)` after an unconfirmed copy. Keep the tokenless GC-sharing and no-dangle controls.
- [ ] **Red** `focus='CASProtocol.RawEvidenceRequiresAConfirmedPath' && cas_gate t45 red "$focus"` must fail because ordinary code can import evidence directly.
- [ ] Move the raw evidence method and raw entry imports behind the transaction, confirmed-copy, relink, replacement and fixture boundaries. Require origin-bearing fixture calls. Do not expose a production helper accepting an arbitrary proof. Make `adoptEvidence` private to `PartWriteTxn` and use friends at the named trusted boundaries. Route direct fixture entry construction through the same fixture friend before narrowing visibility.
- [ ] Use the fixture friend for intentional malformed or tokenless cases in the named suites. Keep distinct pools and same-digest sources distinct. Check dependency roots before and after GC. Preserve request counts. Route direct evidence calls in `gtest_cas_part_write.cpp`, `gtest_cas_promote_republish.cpp`, `gtest_cas_gc_intents.cpp` and `gtest_cas_pool.cpp` through the friend wherever still public. Verify that the raw-entry fixture forwarding functions from Task 21 are the only test path to the restricted facade. Keep their explicit admissions.
- [ ] `cas_gate t45 green "$focus" && cas_gate t45`. Commit as **Restrict CAS manifest evidence to protected publication paths**.

### Task 46 · Require a bound blob source at construction {#task-46-require-a-bound-blob-source-at-construction}

**Files**
- Modify: `$C/Pool/CasPartWriteTxn.{h,cpp}`, `$C/ContentAddressedTransaction.{h,cpp}`
- Test: `$U/gtest_cas_{blob_intent_writer,test_support,migrate_pool,truncate_reclaim}.cpp`
- Preserve: `$U/gtest_cas_{event_dispatcher,gc_log,gc_read_ahead,holey_list_detector,pluggable_hash,retirement_sweep}.cpp`.

**Interfaces**
- Consumes: Tasks 1, 12, 16–17, 27–30, 45 (`admission`, `BlobSource`, `fromString`, `applyManifestInlineBudget`, `appendStagedBlobUploads`, `fanOutBlobUploads`).
- Produces: The sole initial constructor is `explicit BlobSource(MountIncarnation origin_)` with `Origin admission() const noexcept` and `static BlobSource fromString(Origin origin, String bytes)`.
- Spec: inventory rows 6, 25.

- [ ] **Regressions** `CASTestSupport.BlobSourcesRequireAnOrigin` checks `static_assert(!std::is_default_constructible_v<BlobSource>)`, `EXPECT_EQ(copy.admission(), original.admission())` and `EXPECT_FALSE(copy.beginPublication())` after spending the original privilege. Recheck one-use staged copies and pending inline spills.
- [ ] **Red** `focus='CASTestSupport.BlobSourcesRequireAnOrigin' && cas_gate t46 red "$focus"` must fail because the unbound source constructor still compiles.
- [ ] Check the converted publishers from Tasks 12 and 16. In particular retain the event dispatcher, GC log and read-ahead, holey-list detector, pluggable hash and retirement sweep controls. The writer’s origin must precede the simulated decision. Keep GC fold, rebuild and artifact creation on their own plane. Use `emplace` for optional or grouped sources.
- [ ] Remove default, unbound string and pre-build budgeting adapters. Check all direct upload, spill and fan-out sites reach the same admission without a missing-origin branch. Keep the confirmed manifest evidence and stop checks.
- [ ] `cas_gate t46 green "$focus" && cas_gate t46`. Commit as **Require a CAS origin on every blob source**.

### Task 47 · Close unbound build and part entry points {#task-47-close-unbound-build-and-part-entry-points}

**Files**
- Modify: `$C/Pool/CasPool.{h,cpp}`, `$C/Parts/PartFolderAccess.{h,cpp}`
- Test: `$U/gtest_cas_{part_folder_access,ref_read_contract,ref_carve,throttling_gate}.cpp`
- Preserve: `$U/gtest_cas_{gc_rebuild,list_liar_end_to_end,ref_gc,ref_recovery_cas_walk,recovery_streaming}.cpp`.

**Interfaces**
- Consumes: Tasks 1–2, 12, 18–23, 25, 30, 35, 45–46 (`beginPartWrite`, `admission`, `readManifestShared`, `CachedPartFolderAccess`, `PreparedPartWrite`).
- Produces: Keep only `Pool::beginPartWrite` from Task 12 and these `CachedPartFolderAccess` contracts. Task 20 supplies `getView`, `resolve`, `existsRef`, `resolveCopySource`, `confirmCopySource`, `explain` and `eraseView`. Task 21 supplies `prepareEntries`, `publishEntries`, `repointRef`, bound `promoteBuild` and `PreparedPartWrite::promote` and `abort` with Task 45 visibility. Task 22 supplies `dropRef`, `dropRefIfPresent`, `dropRefBestEffort`, `dropRefIfMatches` and `dropRefExact`. Task 23 supplies `renameCommittedRef`, `republishRef` and `moveRefExact`. Task 35 supplies `dropNamespace`. Expand every signature in this list.
- Spec: inventory rows 8–11, 16–24, 34.

- [ ] **Regressions** `CASPartFolderAccess.UnboundCallersCannotStartOrDrop` defines dependent expressions for `beginPartWrite(info)`, `getView(key, freshness)` and `dropRefIfPresent(key)`. Assert `static_assert(!UnboundBuild<Pool>)` and `static_assert(!UnboundDrop<CachedPartFolderAccess>)` and `static_assert(!UnboundView<CachedPartFolderAccess>)` alongside the corresponding positive forms and a live round trip.
- [ ] **Red** `focus='CASPartFolderAccess.UnboundCallersCannotStartOrDrop' && cas_gate t47 red "$focus"` must fail because the temporary adapters still permit omitted admission.
- [ ] Check the explicit build, carve, throttle, read and removal calls converted with their APIs in Tasks 4–7, 12, 18–23 and 34–35. Keep observational GC and recovery operations separate. Check the actual recovery read, exact-life drop, omission and streaming controls without adding tests of fixture helpers.
- [ ] Remove unbound build and part adapters after their last caller. Keep the bound prepared verbs. Ensure that production cannot start a build other than via `Pool`. Preserve bound source confirmation, read-only diagnostics and the two exact scratch checks.
- [ ] `cas_gate t47 green "$focus" && cas_gate t47`. Commit as **Require admission at CAS build and part entry points**.

### Task 48 · Confine GC authority to its own callers {#task-48-confine-gc-authority-to-its-own-callers}

**Files**
- Modify: `$C/Pool/CasPool.h`, `$C/Gc/CasGc.cpp`, `$C/Gc/CasOrphanManifestSweep.cpp`, `$C/Tools/CasMigratePool.cpp`, `$C/Tools/CasFsck.cpp`, `programs/disks/CommandCaInspect.cpp`, `programs/disks/CommandFsck.cpp`
- Test: `$U/gtest_cas_{gc_attempt,fsck,migrate_pool}.cpp`, `$U/gtest_cas_pool.cpp`
- Caller migration: `$U/gtest_cas_{gc_bulk_delete_fallback,gc_frontier_gate,gc_intents,gc_teardown_stop,namespace_janitor_batches,orphan_manifest_sweep,orphan_nomination,bulk_delete_backend,gc_resume,probe,gc_redelete_concurrency,gc_read_ahead,bulk_delete_engine}.cpp`, `$U/cas_sweep_test_support.h`, `$U/cas_test_helpers.h`

**Interfaces**
- Consumes: Tasks 1–2, 18, 25, 41, 43–44 (`MountAccess::open`, `MountAccess::backend`, `inspectMounts`, `probePoolIdentity`, `cancelIdleOwnCreatingRows`). `void Gc::pulseHeartbeat(Pool & store, UInt128 gc_id)`, `void Pool::beginTeardown() noexcept` and the existing GC lease and per-batch proof checks.
- Produces: Make `CasRequests & Pool::openRequests()` private with the listed grants. Add fixture-only `static CasOperation tests::MountAccess::gcOperation(Pool & pool)` over that pool’s real generation-zero, teardown-fenced GC plane. Use `MountAccess::backend` for setup and checks of negotiated limits. Shared maintenance routines consume `CasOperation & op`. The private backend grant itself closes in Task 49.
- Spec: inventory rows 53–63.

- [ ] **Regressions** `CASGCAttempt.ClosedMountDoesNotAuthorizeOrStopGc` runs with the writer latched. Assert `EXPECT_EQ(gc_generation, 0u)`, live GC progress, `EXPECT_EQ(writer_sends, 0u)` and no tail after GC lease or teardown loss. Add a dependent check `static_assert(!PublicGcPlane<Pool>)` on access to `openRequests`. `CASOrphanNomination.TeardownStopsTheNextGcChunk` drives production GC on the real pool. Trip the writer, complete one live GC chunk at generation zero, then force `beginTeardown` between chunks. Check exactly one first chunk, zero later calls and no writer sends. A control without teardown completes both chunks despite the writer trip. Keep the existing teardown, held-token and immutable-key controls.
- [ ] **Red** `focus='CASGCAttempt.ClosedMountDoesNotAuthorizeOrStopGc:CASOrphanNomination.TeardownStopsTheNextGcChunk:CASGCBulkDeleteFallback.TeardownBegunBetweenTwoFallbackKeysStopsTheRemainderAtAdmission:CASGCTeardownStop.RemoveManyWriteOnceIsRefusedAfterTeardownBeganAndNeverReachesTheBackend' && cas_gate t48 red "$focus"` must fail because writer-facing paths still expose the open plane. The teardown control may already pass. Keep it as a production regression and require the public-access check to fail before narrowing.
- [ ] Make `openRequests` private with narrow grants for the tools, fixture friend and GC. Pass the plane into local helpers from the authorized entry. Preserve teardown generation zero, heartbeat fencing, lease checks before destructive work and exact rebuild lease return. Convert `cas_sweep_test_support.h` and the listed bulk, janitor, GC, orphan and tool fixtures in this change. Use separate test operations for setup and `MountAccess::gcOperation` for GC work. Supply both CLI users at `CommandCaInspect.cpp:51` and `CommandFsck.cpp:103`. Route access through authorized entries for `CasMigratePool.cpp:151,353,366` and `CasFsck.cpp:944,2020,2029`.
- [ ] Audit GC catalog reconciliation, intents, runs, seals, outcome and state adoption, token-bound blob deletes, typed write-once deletes, generation prefixes, manifest sweep, covered logs/snapshots and janitor cursors. Keep their proof and per-chunk gates. Verify none resumes writer continuations. Follow `Gc::redeleteBlobs` into `removeManyByConditional` at `G:1321`. Preserve original per-key tokens, partial answers, retry subsets, chunk and in-flight limits, admission on workers, lease checks before the tail and no further send after teardown. Keep the existing write-once fallback and conditional batch probes independent. Leave S3 implementation files untouched.
- [ ] `cas_gate t48 green "$focus" && cas_gate t48`. Commit as **Confine CAS garbage collection to its existing authority**.

### Task 49 · Confine offline and administrative access {#task-49-confine-offline-and-administrative-access}

**Files**
- Modify: `$C/Pool/CasPool.{h,cpp}`, `$C/Tools/CasFsck.cpp`, `$C/Tools/CasDecommission.cpp`, `$C/Gc/CasGc.cpp`, `programs/disks/CommandCaDropMember.cpp`, `src/Interpreters/InterpreterSystemQuery.cpp`
- Test: `$U/gtest_cas_{fsck,migrate_pool,inspect,decommission}.cpp`, `$U/gtest_cas_pool.cpp`
- Caller migration: `$U/gtest_cas_{event_log,gc_leak,gc_round_interleave,namespace_file_request_profile,ns_file_read_contract,operation_gate,ref_carve,ref_chunked_flush,ref_gc,ref_writer,s3_staging,truncate_reclaim}.cpp`, `$U/gtest_ca_transaction.cpp`, `$U/gtest_ca_wiring.cpp`

**Interfaces**
- Consumes: Tasks 1–2, 18, 25, 41, 44, 48 (`MountAccess::backend`, `MountAccess::lease`, `openRequests`, `listNamespaces`, `readManifest`, `writeTombstone`, `drainVictim`). Shared helpers take `CasOperation & op` from the selecting authority.
- Produces: `Pool` keeps private `CasRequests & openRequests()`, `CasRequests & leaseRequests()` and `BackendPtr poolBackendPtr() const`. For inspection use `NamespaceListing listNamespaces(CasOperation & op, const String & prefix)` under restricted access.
- Spec: inventory rows 48–52, 64–66.

- [ ] **Regressions** `CASFsckAuthority.InspectionCannotReachWriterOrRepairByDefault` checks `EXPECT_EQ(mutations, 0u)` on ordinary inspection and only exact legacy marker deletion with explicit repair. Add dependent `static_assert(!PublicControlPlane<Pool>)` for ordinary callers. Keep decommission rollback and migration marker controls.
- [ ] **Red** `focus='CASFsckAuthority.InspectionCannotReachWriterOrRepairByDefault:ContentAddressedTransaction.StagingEpochMatchesAdmissionGeneration' && cas_gate t49 red "$focus"` must fail because the generic pool surface still exposes backend or lease authority.
- [ ] Restrict access to the exact bootstrap, migration, GC, inspection, explicit repair, decommission and lease callers. Grant only the needed command or function friendship. Pass the caller’s operation into internal helpers, including the two `CasFsck` listings and immutable manifest inspection. Preserve CLI deadlines. Convert the listed backend and lease fixture accesses to `MountAccess`. Preserve GC capability reads at `G:658,947`, control construction at `D:544` and backend selection at `CommandCaDropMember.cpp:49` and `InterpreterSystemQuery.cpp:1200`. Keep the migration probe’s conditional batch opt-out at `Tools/CasMigratePool.cpp:378`.
- [ ] Check `programs/disks/CommandCaInspect.cpp`, `programs/disks/CommandFsck.cpp`, `programs/disks/CommandCaDropMember.cpp` and `src/Interpreters/InterpreterSystemQuery.cpp` still compile through their narrow grants. Keep migration membership, reader floor, legacy repair, dead-slot fence and rollback authority separate. Preserve bootstrap probes, anchors, claim/fence, rejoin and earned release. No alternate writer path through these tools.
- [ ] `cas_gate t49 green "$focus" && cas_gate t49`. Commit as **Restrict CAS control access to bootstrap and dedicated tools**.

### Task 50 · Remove the enumerated pool and ledger adapters {#task-50-remove-pool-and-ledger-adapters}

**Files**
- Modify: `$C/Pool/CasPool.{h,cpp}`, `$C/Pool/CasRefLedger.{h,cpp}`, `$C/Pool/CasMountRequests.h`
- Test: `$U/gtest_cas_{pool,fence_generation,ref_writer}.cpp`, `$U/gtest_cas_detached_work.cpp`

**Interfaces**
- Consumes: Tasks 1–2, 4–9, 11–12, 18–19, 25, 31, 34, 36–40, 43–44, 47–49. Include the `CasRefLedger` constructor, `ManualDetachedLedger` fixture and `setCasRetrySleepForTest` wiring. The raw ledger plane is temporary.
- Produces: `Pool` and `CasRefLedger` keep the exact `Origin` forms of `resolveRef`, `resolveRefPinned`, `listRefs`, `hasAnyRefWithPrefix` (4), `namespaceLife`, `namespaceFilesLifeIfReadable`, `namespaceStillLogicallyPresent` (5), `appendRefOps`, `appendRefOpsIfBorn`, `dropRef`, `updateRefPublishedAt` (7), `tryPublishSnapshotAndAdvanceCheckpointOnce` (9) and both `dropNamespace` forms (34). `Pool` keeps `readManifestShared` (18), `confirmExactRef` and `confirmPinnedRef` (19), `listNamespaces` and `listMirroredChildren` (25), the eight plain-object routes (31) and the separate inspection listing (49).
- Produces: Keep only `MountRequests & mount_requests_` as the ledger request argument. Preserve the remaining constructor parameters with Task 37’s callback. Keep `Pool::resumeMount`, `MountRequests::resume` and both `requireCurrent` declarations from Task 2. Retain the private raw plane for the wrapper and the driver’s private saved generation for `MountLeaseRenewer::renew` (39).
- Spec: mandatory-origin signatures, restricted minting, rows 1–2, 11–14, 24–29, 34–44 and 47.

- [ ] **Regressions** `CASFenceGeneration.WriterSurfaceRequiresOrigin` checks dependent `static_assert(!RawMount<Pool>)`, `static_assert(!IntegerResume<MountRequests>)` and `static_assert(!ImplicitAppend<Pool>)` with positive origin forms. Include `namespaceLife`, `dropNamespace`, plain writes and read-triggered maintenance. A real fresh transaction must still succeed after a refused old one.
- [ ] **Red** `focus='CASFenceGeneration.WriterSurfaceRequiresOrigin:ContentAddressedTransaction.StagingEpochMatchesAdmissionGeneration' && cas_gate t50 red "$focus"` must fail because the final legacy calls are still viable.
- [ ] Remove only the legacy forwarding variants enumerated in Interfaces and public `Pool::mountRequests`. The restricted wrapper exposes neither `admit` nor scalar `resume`. Do not remove low-level `CasRequests::resume` for independent planes. Confirm that the earlier owners removed the integer wedge, staging, build, scratch and renewal alternatives. Check the names `admitted_fence_generation`, `expected_writer_epoch`, `protecting_build_epoch` and `admitting_epoch` are gone from writer paths. Keep `forceWedgeForTest` origin-only.
- [ ] Remove Task 4’s second raw constructor parameter and member at `Pool/CasRefLedger.h:152` and `L:261`, changing the `Pool` initializer and `ManualDetachedLedger` at `gtest_cas_detached_work.cpp:149,234` together. At `L:353` leave the ledger hook responsible for the recovery pause. `Pool::setCasRetrySleepForTest` already sets the raw plane’s pause at `P:2199–2209`. In the manual fixture set that pause through `MountAccess::mount` alongside its virtual clock. Preserve recovery dispatch and failure injection. Remove only obsolete grants for these adapters.
- [ ] Verify each deleted form has zero remaining callers and each authorized form is usable. Check the already converted checkpoint, frontier, forced-wedge and detached controls. An unexpected consumer belongs to the task that introduced its contract. Return it to that owner under the adapter rules before closing this task.
- [ ] `cas_gate t50 green "$focus" && cas_gate t50`. Commit as **Remove implicit and integer CAS writer admission**. After approval run `cas_phase phase8`.

## Phase 9 · Operator documentation {#phase-9-operator-documentation}

### Task 51 · Document interruptions and safe retries {#task-51-document-interruptions-and-safe-retries}

**Files**
- Modify: `$D/architecture/mounts-and-leases.md`, `$D/architecture/part-lifecycle.md`, `$D/architecture/replication.md`, `$D/architecture/namespaces.md`, `$D/operations/troubleshooting.md`.
- Test: these five pages using the documentation checks below. Read `$D/operations/migration.md#rejoin-rerun-rule` without modifying it.

**Interfaces**
- Consumes: Tasks 3, 7–10, 12–15, 21–24, 26–43, 48–50. Preserve the verified outcomes of rows 1–47, `NETWORK_ERROR` (210), `NO_REPLICA_HAS_PART` (234), `UNFINISHED` (341), terminal status in `system.cas_mounts` and the spec’s user-visible behaviour table.
- Produces: five anchored sections explaining recovery and retries per upgraded writer. No settings, code, migration or model changes.

- [ ] **Step 1 · Define the documentation checks before editing.** Inspect all five files for `AUTOGENERATED_START` and `AUTOGENERATED_END`. Preserve frontmatter and generated regions. Define `cas_docs_check` in the same shell.

```bash
pages=("$D"/architecture/{mounts-and-leases,part-lifecycle,replication,namespaces}.md "$D"/operations/troubleshooting.md)
rg -n 'AUTOGENERATED_(START|END)' "${pages[@]}"
cas_docs_check() (
    log=$(mktemp "$PWD/build/cas_docs_$1_XXXXXX.log") || exit 1
    printf '%s\n' "$log"
    exec >"$log" 2>&1
    python3 - "${pages[@]}" <<'PY'
from pathlib import Path
import re, sys
checks = [
    ("admission-across-remount", "system.cas_mounts"),
    ("interrupted-publication", "EpochSeal"),
    ("retrying-a-fetch", "NO_REPLICA_HAS_PART"),
    ("interrupted-namespace-changes", "Removing"),
    ("retry-after-remount", "non_replicated_deduplication_window"),
]
for path, (anchor, term) in zip(sys.argv[1:], checks, strict=True):
    page = Path(path).read_text()
    headings = re.findall(r"^#+ .*$", page, re.M)
    assert all(re.search(r"\{#[a-z0-9-]+\}$", h) for h in headings), path
    assert sum(h.endswith("{#" + anchor + "}") for h in headings) == 1, (path, anchor)
    assert term in page, (path, term)
    if anchor == "retrying-a-fetch":
        assert "its mount was superseded before the append) falls back" not in page
print("five pages checked")
PY
)
```

- [ ] **Step 2 · Run** `cas_docs_check red`. Expect missing `{#admission-across-remount}`. Verify the existing promotion table still permits byte fallback on supersession. This is the behavior to correct.
- [ ] **Step 3 · Update mounts and leases.** Explain read gates, observe-only opens, per-writer rollout, terminal versus transient status, conditional rearm, the two renewal planes, and requests that already passed the check. Cover late plain writes/deletes under absence or repeated tokens and non-authoritative cache hints. Link the manual `owner_life` repair under the existing rerun rule if the victim ran after tombstone time.
- [ ] **Step 4 · Update part lifecycle.** Describe durable but unacknowledged writes, abandoned private bodies, protected grants, partial publication, lazy duty retirement, `minActive`, withheld farewell and possible lease-expiry wait. A higher lease epoch passes the build floor. In a catalogued namespace the old `EpochSeal` alone cannot reclaim the body. Explain the strictly later local fold, coverage, hold and protection conditions and indefinite retention in idle namespaces.
- [ ] **Step 5 · Update replication.** Correct both the diagram and outcome table. Stale or unresolved promotion requires retrying the whole fetch. Only a current, safe mechanism refusal allows a byte retry. Describe the replication queue, 210, and `Unresolved` becoming 234. Preserve sender confirmation and malformed-offer handling.
- [ ] **Step 6 · Update namespaces.** Cover interrupted `Creating`, initial `_ckpt`, possible empty `Live`, lane closure after a possibly landed transition, exact-life retries on `Removing`, terminal settlement, and GC’s later role. Explain partial moves and why earlier destination copies may stand.
- [ ] **Step 7 · Update troubleshooting.** Map each operation to who retries, what may persist, what to inspect and when to wait for a live mount and start a fresh transaction. Compare all eleven cases against the binding table.

| Operation | Required guidance |
|---|---|
| `INSERT` | Check earlier durable parts/partitions and deduplication before retrying 210. Plain `MergeTree` can duplicate beyond a matching block in `non_replicated_deduplication_window`. |
| Merge | Scheduler reselects or replication retries. Temporary parts, grants and unacknowledged result refs may remain. |
| Mutation | Completed parts stay changed. Check `system.mutations.latest_fail_reason`, queued work and synchronous 341 with cause. |
| Fetch | Check for a durable precommit or promotion and explain the 210/234 whole-fetch rule. |
| Foreground `ALTER` | Check schema and mutation status, 341, durable repoints, both names and `tmp_mutation_*.txt` / `mutation_*.txt`. |
| Data-moving `RENAME TABLE` | Inspect both namespaces for split refs or `Removing`. Never retry a partial move or drop the table. `Ordinary` rejects `EXCHANGE TABLES` before moving. |
| `TRUNCATE` | Check replacement parts and replication progress, including queued partition drops. |
| `FREEZE` and `SYSTEM UNFREEZE` | Inspect partial shadow publications, removals and `Removing` rows. |
| `BACKUP` | Check backup state and destination debris. `Atomic` pins parts in memory. The `Ordinary` hard-link path returns `SUPPORT_IS_DISABLED`. |
| `DROP TABLE` on `Atomic` | Distinguish client 210 before enqueue from `DatabaseCatalog` retries after enqueue. Async can return with the name gone and refs/files remaining. `SYNC` waits and can be cancelled. |
| `SELECT` | A fenced read can return 210 after streaming rows. Recovery writes may stand. A failed sweep alone defers maintenance. |

- [ ] **Step 8 · Verify** `cas_docs_check green && git diff --check && cas_gate t51`. Require `five pages checked` and both gate exits zero. Review links, error codes, diagram and wording against the actual code and the binding table.
- [ ] **Step 9 · Commit** with subject `Document CAS self-remount outcomes and safe retries` and the required trailers. Stage with `git add -- "${pages[@]}"`.
- [ ] **Step 10 · Review** the five-page diff independently. After task approval run `cas_phase phase9`. Hand the approved tip and operator checklist to Task 52.

## Completion checks and final review {#completion-checks-and-final-review}

### Task 52 · Audit contracts, authorities and regression coverage {#task-52-audit-contracts-authorities-and-regression-coverage}

**Files**
- Read only the implementation diff, `$C/`, `$U/`, `src/Storages/System/StorageSystemContentAddressedMounts.cpp`, `programs/disks/`, `src/Interpreters/InterpreterSystemQuery.cpp`, the five Task 51 pages and `/home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/models/`. No tracked edits or commit.

**Interfaces**
- Consumes: Tasks 1–51, the binding design’s admission, required signatures, 66 inventory rows, forced orders and acceptance tables, the baseline name list and each task’s preservation record.
- Produces: A review record keyed by SHA with one verdict per inventory row, a reverse map from every durable operation to its authority, a contract and regression comparison, and model evidence with its limits. Report gaps against their owning tasks.

- [ ] **Step 1 · Trace the actual branch.** Use these read-only starting points and follow forwarding calls, lambdas, captures, workers, retries, direct storage and delayed installs. Review declarations as well as definitions. Include the unchanged lower-level transport boundary.

```bash
git diff --check 7e36707c88cb..HEAD
git diff --name-only 7c5228c9d7cd..HEAD
rg -n 'captureMountIncarnation|finishCapture|MountIncarnation[({]|beginAccess|resumeAccess|resumeMount|mountRequests|openRequests|leaseRequests|poolBackendPtr|objectStorage\(' "$C" "$U" src/Storages/System programs/disks src/Interpreters
rg -n '(\.|->)(create|replace|readModifyWrite|readModifyWriteOnPresence|submit|publish|remove|removeCurrent|removeManyWriteOnce|removeManyByConditional|removeManyIfTokensMatch|writeObject|removeObjectIfExists|copyObject)\(' "$C"
rg -n 'admitted_fence_generation|expected_writer_epoch|protecting_build_epoch|admitting_epoch|content_epoch|requireSameContentEpoch|staged_source_epoch|txn_generation' "$C"
git diff -U0 7c5228c9d7cd..HEAD -- "$U"
```

- [ ] **Step 2 · Check both directions.** Trace storage admission, writable startup staging, scheduled own-creator cancellation and admin claim forward. Classify the fixture friend separately. For rows 1–46 check bound identity before the first decision, each attempt, retry and install. Verify row 47’s saved driver generation and row 52’s independent lease plane. Account for all durable sinks, including shared helpers and read-triggered maintenance. Follow bootstrap, ownership, GC, migration, repair and control independently for rows 48–66. Record exact tokens and deletion proofs, late application versus installation, stop causes, locks and request counts. Include PR 3076’s probe and conditional workers. No new store call, changed byte, key, eligibility, setting or transport edit.
- [ ] **Step 3 · Reconcile the public and internal contracts.** Compare every required declaration, visibility, default and callback with the design. No public raw plane, synthesized authority, missing-origin path or retired writer scalar may remain. Keep `casUpdate` and `casAdmitEntry` fixture-only. Check `$C/benchmarks/benchmark_cas_ref_protocol.cpp` remains a protocol-value consumer. It has no writer API to migrate at the pinned tip. Verify the four prepared-chunk cases, six wedge fixture files, detached and checkpoint wiring, raw-evidence restrictions and frontiers.
- [ ] **Step 4 · Reconcile names and assertions.** Compare the initial list, pinned source and final source with both build variants’ task and phase summaries. Account for every branch regression, positive control, death/exception pair, allocation and exit case, all forced orders and the separate staging name. Check all four uncertainty setups, unchanged safety assertions after earlier refusals, both queue claims, all five review cases and eleven operator outcomes. Verify barriers force the necessary order without timing assumptions. Treat an absent, renamed without mapping, disabled or newly skipped case as a finding.
- [ ] **Step 5 · Check existing model evidence.** Read `/home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/models/CaDiskLifecycle_RESULTS.md` and the adjacent model and configs. Confirm `main` and `fence_cond` green, `witness_refusedrearm` reaches refusal then recovery, `sab_uncondrearm` violates `TripDuringAttemptSurvives` and `sab_cond_notrip2` violates `I1ForgetTerminal`. Retain `TrippedMatchesGeneration` and `I2EarnedFarewell`. Check the broader model intent race against the C++ step-zero gate. No model edit is required.
- [ ] **Step 6 · Respect the evidence limits.** A lost reply or unchanged read cannot prove no late application. Ref-log late-landing results assume `ClockLies = FALSE` and the combined search is incomplete. Manifest models omit seals or bound admission. Stale GC acknowledgements, atomic model renewal and multipart fall outside parts of this evidence. The owner model excludes a tombstone landing after GC fences the admin. Check exact tokens and the rerun warning in code and docs. Use forced orders for C++ publication.
- [ ] **Step 7 · Record approval.** Run `cas_gate t52` and attach its summary. Route findings to their contract owners, repeat affected gates and refresh this audit on the corrected SHA. Independent approval hands a single audited SHA to Task 53.

### Task 53 · Validate the audited tip and review the whole branch {#task-53-validate-and-review-the-whole-branch}

**Files**
- Read only `src/CMakeLists.txt`, `$C/benchmarks/{CMakeLists.txt,benchmark_cas_ref_protocol.cpp}`, the branch diff, the design and approval records. Use only the three local build directories for generated state and logs. No source changes, commit or publication.

**Interfaces**
- Consumes: Task 52’s approved SHA, contract and authority map, name reconciliation, model limits and operator checklist, plus the phase logs, exact command definitions and filters from the dispatch packet.
- Produces: Local validation record and independent whole-branch verdict for that SHA. List post-push evidence separately as pending.

- [ ] **Step 1 · Confirm configuration.** Match `git rev-parse HEAD` and the tracked tree to the approved revision. Check the three caches point to `cas-pr1`, release and sanitizer tests include S3 and `SANITIZE` is `address,undefined` in `build_asan/`. Verify Fast’s `clickhouse` target. Preserve unrelated work and existing build settings.
- [ ] **Step 2 · Compile only.** `src/CMakeLists.txt:151–152` gates the CAS benchmark directory on `ENABLE_BENCHMARKS`. Its `CMakeLists.txt:1–4` defines one CAS target, `benchmark_cas_ref_protocol`. The inspected release cache has the option off. `cas_gate final bench` enables it in the existing `build/` cache under the shared lock when needed and builds just that target. Require successful configuration and compilation. Never run or time the benchmark.
- [ ] **Step 3 · Verify the same tip.** Execute the following chain once, including Step 2. Require all four compilations to succeed. For both test runs require `CAS*:S3BulkDeleteFallback*:ContentAddressedTransaction.StagingEpochMatchesAdmissionGeneration` with any further named cases appended. Compare actual case names, counts, expected tracker skips, exits and log summaries with Task 52. Recheck the SHA and dirty paths.

```bash
cas_gate final bench && cas_gate final && cas_phase final
```

- [ ] **Step 4 · Whole-branch review.** A fresh reviewer compares `7e36707c88cb..HEAD` to the binding design and `7c5228c9d7cd..HEAD` to isolate the implementation. Check the five review cases, Task 52’s record, operator advice and all local evidence. Require explicit approval. Any correction gets a new commit from its owner, renewed affected task and phase checks, an updated audit and the final chain again before re-review.

## Post-push CI checks {#post-push-ci-checks}

After a separately authorized push, the PR owner checks the robot’s Praktika links first for the exact pushed SHA. Use `node .claude/tools/fetch_ci_report.js "$pr_url" --all` and inspect failures with `--failed --cidb`. Record the links, SHA, job names, shard results and unresolved failures. These are CI follow-ups outside the local task gates. This plan grants no publication authority.

- Check the CAS regression selection `ci_regression_cas` from `.github/PULL_REQUEST_TEMPLATE.md:43` and its `cas` jobs in `.github/workflows/regression.yml`, including `CASSuite` and `CASS3CacheSuite`.
- Check every scheduled CAS stateless lane in `AltinityJobConfigs.cas_functional_tests_jobs` at `ci/defs/altinity_jobs.py:65–124`, including `cas storage`, `cas s3 storage` and sanitizer shards.
- Check the applicable `Integration tests` jobs in `.github/workflows/pull_request.yml` and their `tests/integration/test_cas_*` results, including `test_cas_mount_renewal_retry`, `test_cas_early_commit_restart`, `test_cas_replicated_relink`, `test_cas_gc_bulk_delete` and `test_cas_gc_conditional_batch_delete`. Check style in CI. A missing, skipped or different-revision result remains outstanding.

## Scope and self-review {#scope-and-self-review}

| Design requirement | Owning tasks |
|---|---|
| Capture, gate, read-only opens, once-only binding and rearm | 1–3, 25–27, 39–40, 44 |
| Inventory 1–6 | 26–28, 31–32, 42 |
| Inventory 7–15 | 21–22, 28, 30–38 |
| Inventory 16–23 | 18–25, 28–30, 33, 35 |
| Inventory 24–29, 33 | 11–17, 27, 36, 38 |
| Inventory 30–32 | 34–38 |
| Inventory 34–44 | 4–10, 22, 25, 36, 43 |
| Inventory 45–47 | 39–41 |
| Independent authorities 48–66 | 2, 15, 39–44, 48–49, 52 |
| A1–A5, C1 and CAS-350 controls | 5–17, 21, 28–30, 36 |
| Round 4, Round 5, rename and Round 6 | 4–9, 16–17, 22–24, 26–38 |
| Direct callers, fixtures and absence of implicit authority | At first contract change, with access restrictions and adapter removal in 45–50 |
| Acceptance, forced orders, all 66 rows and model evidence | Production tasks and audit in 52 |
| Local validation, benchmark compilation and whole-branch review | 53 |
| All five pages and eleven operator outcomes | 51 |

**Scope boundary.** Backlog item 1 is covered by Tasks 34–38. Leave items 2–9 separate as directed, including worker stop during replacement, promoted-candidate accounting, partial commit policy, new-part slot preallocation, post-commit diagnostics, full multiple-intent tracking, the trip before `noteRemounted` and the broader `noexcept` audit. Keep the one-sided live ledger check without changing trusted replay or adding a `cas-fsck` rule. Same-mount life binding, CAS-350 reacquisition and performance work remain separate.
