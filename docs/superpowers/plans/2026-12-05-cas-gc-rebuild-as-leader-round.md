# CAS GC baseline rebuild as a round of the leader: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `SYSTEM CAS GC REBUILD [FORCE] <disk>` queues a request that the GC lease holder runs as its next round,
on a running pool with live writers; `clickhouse-disks cas-gc-rebuild` is removed.

**Architecture:** The scheduler's own `Gc` runs the rebuild under its stable identity, lease and heartbeat. The
owner replay of `rebuildBaselineUnlogged` stays; the one-shot identity, the lease give-back and the per-shard
attempt counter go. An unreadable or absent `gc/state` has no lease: the round then writes `gc/state` once, at its
commit, conditional on the object's token.

**Tech stack:** C++, gtest, one integration test, docs under `docs/en/antalya/cas`.

**Spec:** `docs/superpowers/specs/2026-12-05-cas-gc-rebuild-as-leader-round-design.md`. Test numbers and D-numbers
below are the spec's. The spec was written by reading code and ran nothing: where code and spec differ, the code
wins and the difference is reported.

Worktree: `/home/mfilimonov/workspace/ClickHouse/cas-pr1`, branch `work/antalya-26.8/cas-observability`. `CAS/` is
`src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.

## Decisions {#decisions}

Owner, 2026-12-05. These replace the exclusive offline rebuild of CAS-506 (owner, 2026-11-19).

| № | Decision |
|---|---|
| 1 | A round refuses to create `gc/state` when `gc/gen/` lists a key. A first round creates `gc/state` in its lease step, before any write under `gc/gen/` (`CAS/Gc/CasGc.cpp:858`, `:6642-6650`), so an interrupted first round is not refused |
| 2 | `clickhouse-disks cas-gc-rebuild` is removed in this change |
| 3 | The statistics baseline is not part of this plan |
| 4 | The command answers one row with status `Queued` and does not wait for the round |
| 5 | Without `FORCE` the command accepts only an absent or undecodable `gc/state` |
| 6 | The pass that lists every manifest and adds `+1` edges for unowned ones is removed (task 7). The rebuild deletes nothing; it restores edges from ref logs, snapshots and the manifests they name. A snapshot carries every unfinished part (`CAS/Pool/CasRefProtocol.cpp:665-667`), and a writer makes its unfinished part durable before it touches a blob (`CAS/Pool/CasPartWriteTxn.cpp:363-369`), so no live owner is unowned. What nothing names is reclaimed by the orphan manifest sweep |

## Amendments after review {#amendments}

Review of the design and this plan: `tmp/gc-bastille/review/observability/sol_rebuild_round.findings.txt`
(verdict REJECT, 4 MAJOR, 1 MINOR; no trace that loses a live edge was found; decision 6 judged sound). Binding:

| № | Finding | Change |
|---|---|---|
| A1 | Task 2 exposed the scheduler entry point with the old attempt numbering: a failed round leaves runs at attempts 1..F of generation G+1, and a later ordinary round whose lease sequence falls there throws `CORRUPTED_DATA` | Tasks 2 and 3 are one correctness boundary: the entry point lands only with attempts from the lease sequence |
| A2 | A rebuild over an absent `gc/state` with no seal, stopped after its first flush, leaves keys under `gc/gen/`: the ordinary round then refuses the bootstrap (decision 1) and the next rebuild refuses in `newestFoldSealRef` (objects under `gc/gen/` without a seal) | Task 5: a rebuild over an absent or garbage state accepts "generation objects, no seal" as "never sealed" and takes a generation above every listed one; tests: stop after the first flush and before the seal, over an absent state and over a garbage state, then a second rebuild succeeds |
| A3 | A busy life can keep the replay chasing its chain end without bound while the round holds the lease and no regular round runs | Task 4: the round has a time limit (a setting in seconds, in line with the other GC time budgets); on expiry it ends without adoption with a retry-later status, and regular rounds resume. Test: sustained appends, the round ends, authority unchanged, the next regular round commits |
| A4 | "Old-version server" had no floor. 26.6 builds cannot open a generation-4 pool at all | Docs (task 6) name the floor: the handover holds between servers that open a generation-4 pool; 26.6 is behind the migration boundary |
| A5 | Pin 10 sets no resume position | Task 4: the test builds a non-empty condemned queue and consumes the rotating intent-create and redelete budgets before the rebuild |

## Global constraints {#constraints}

- A baseline that misses one live edge loses data. Every unclear case refuses or over-protects. The round sends no
  delete.
- The cut of a life is the end of its ref chain, never the snapshot id (D2).
- `gc/state` of a newer format version is never replaced.
- No new stored field or object kind: the format is frozen since 26.6.4. A finished round leaves a state an
  old-version leader reads as an ordinary one.
- No automatic run, no durable request, no lease steal by the rebuild.
- HEAD-before-PUT and reuse by `HEAD` stay; a fold never throws on a 404; no `GET` of a condemned object to revive it.
- Allman braces; no `sleep`; comments only for a non-obvious reason; "exception", not "crash"; unit-test suite names
  start with `CAS`; a test that expects `LOGICAL_ERROR` is a death test.
- Tests first; each product change has a test seen red before it.
- Gates per task on the exact tree: `CAS*` in `build` and `build_asan` (filter exactly `CAS*`), compile of the
  touched objects in `build_fast`; `ninja` without `-j`; logs in the build directory; one build at a time.
- Commits: exact files; trailers by hand, no `-s`: `Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>`
  then `Co-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>`. No push.

## Review focus {#review-focus}

1. A writer appends to a life after the round replayed it: the record folds at the next regular round; a blob
   shared with a part removed later survives (test 6).
2. A part removed and its manifest deleted by an earlier round, with a snapshot older than the removal: the round
   does not name the part as committed (test 9).
3. The leader's own `Gc` folds correctly right after its rebuild: no memo or resume position of the old baseline
   is used (test 10).
4. Two servers start the round over a garbage `gc/state`: at most one baseline is installed (test 13).
5. A follower's loop during a long round: it does not steal the lease (test 4).

## Tasks {#tasks}

### Task 1: pins of today's behaviour {#task-1}

**Files:** `src/Disks/tests/gtest_cas_gc_rebuild.cpp` (or a new `gtest_cas_gc_rebuild_round.cpp`); tests only.

- [ ] Tests 6, 7, 9, 10 and 11 of the spec, on the unmodified rebuild entry point (`Gc::rebuildBaseline`), each
  with the concurrent step injected by a `GET` hook on one key. They must pass today. A test that fails today is
  not committed: report the defect with the trace.
- [ ] Gates. Commit: `Pin the CAS GC baseline rebuild against concurrent writers`.

### Task 2: the request and the round {#task-2}

**Files:** `CAS/Gc/CasGcScheduler.{h,cpp}`, `CAS/Gc/CasGc.{h,cpp}`, `CAS/ContentAddressedMetadataStorage.{h,cpp}`,
`src/Interpreters/InterpreterSystemQuery.cpp`, the command output field table and
`docs/en/antalya/cas/operations/debugging.md` section `{#command-output}`.

**Interfaces:**
- Produces: a scheduler entry point that queues one rebuild request (`force` flag) and returns the command's row;
  the loop runs a queued request as its next round with trigger `Rebuild`; `Gc` exposes the rebuild as a round that
  shares lease, heartbeat, catalog drain, mount check, seal, statistics object, commit and log rows with a regular
  round (spec table "The special round").

- [ ] Tests 1, 2, 4 and 15, red first. The command's answers of the spec table "Trigger and command", one test per
  row, including status `Queued` and the refusal that names the lease owner.
- [ ] Implement. The one-shot identity in `runGcRebuildNow` goes. The round writes a complete statistics object;
  `forgetStatistics` after a rebuild goes.
- [ ] Gates. Commit: `Run the CAS GC baseline rebuild as a round of the lease holder`.

### Task 3: attempts from the lease sequence {#task-3}

**Files:** `CAS/Gc/CasGc.{h,cpp}`, `src/Disks/tests/gtest_cas_gc_rebuild*.cpp`.

- [ ] Tests 3 and 5, red first. Delete the give-back tests the spec lists.
- [ ] Implement: a lease renewal before each flush, the new `seq` is the attempt; generation `snap_generation + 1`
  on a readable state; `giveBackRebuildLease`, `claimed_never_held` and the per-shard attempt counter go.
- [ ] Gates. Commit: `Number CAS GC rebuild attempts by the lease sequence`.

### Task 4: retry of one life and the reset of the leader's memory {#task-4}

**Files:** `CAS/Gc/CasGc.{h,cpp}`, the rebuild gtests.

- [ ] Test 8, red first (it inverts `RebuildFailsWhenTheBaseMoves`); test 10 extended to the scheduler's `Gc`.
- [ ] Implement the per-life retry (at most `kRefReadOnlyRecoveryMaxRestarts`) and the reset of `ref_fold_memo`,
  both resume positions and `rounds_since_last_fold_` at the commit.
- [ ] Gates. Commit: `Retry one life when its base moves during a CAS GC rebuild`.

### Task 5: unreadable or absent `gc/state` {#task-5}

**Files:** `CAS/Gc/CasGc.{h,cpp}`, `CAS/Gc/CasGcScheduler.cpp`, gtests.

- [ ] Tests 12, 13 and 14, red first; a pin that a first round interrupted after its lease step is not refused
  (decision 1); a pin that a newer-format state is never replaced.
- [ ] Implement: the round without a lease, one write of `gc/state` at the commit (conditional replace on the
  token, or a create when absent); the bootstrap refusal when `gc/gen/` lists a key, with the text
  `gc/state is absent on a pool with GC history; run SYSTEM CAS GC REBUILD`.
- [ ] Gates. Commit: `Rebuild an unreadable CAS gc/state by a round that commits on its token`.

### Task 6: remove the offline command; docs; integration test {#task-6}

**Files:** `programs/disks/CommandCaGcRebuild.cpp` and its registration, the texts in
`CAS/Tools/CasMigratePool.cpp` that name it, `docs/en/antalya/cas/architecture/garbage-collection.md`,
`operations/debugging.md`, `operations/configuration.md`, `operations/monitoring.md`, `operations/migration.md`,
`tests/integration/test_cas_cross_table_copy_gc`.

- [ ] Remove the command and every reference (untruncated search for `cas-gc-rebuild`).
- [ ] Docs: when to run the rebuild, what it does to pending deletions, what an operator sees in `system.cas_gc`
  and `system.cas_gc_log`, the refusals.
- [ ] The integration test of the spec (two servers, at most 30 s) replaces
  `test_gc_rebuild_force_on_a_pool_with_gc_history`.
- [ ] Full gates and the touched integration suites (`DOCKER_BASE_TAG=1864-amd64`). Commit:
  `Remove clickhouse-disks cas-gc-rebuild and document the rebuild round`.

### Task 7: remove the pass over unowned manifests {#task-7}

**Files:** `CAS/Gc/CasGc.{h,cpp}` (the loop after `rep.namespaces`, `owned_manifest_keys`, the report field
`unowned_alive_manifests`), the command output field table and its docs, `CAS/Tools/CasFsck.cpp` only if the
`stale-edge` class loses its only producer, the rebuild gtests.

- [ ] Pins first, on the unmodified code (task 1 carries the first one): an unfinished part alive across a snapshot
  and a ref-log cleanup is counted from the snapshot's `precommits`; a manifest uploaded before its record is durable
  gets its edges when the record is folded; a manifest nothing names is reclaimed by the orphan manifest sweep, and
  its retirement deletes no blob another owner references.
- [ ] Remove the pass. Tests that assert the `+1` are inverted, each with the reason in its name.
- [ ] Measure on the request golden of `CASGCRebuildReadAhead`: the `LIST` pages of manifests and the mount lease
  reads are gone.
- [ ] Gates. Commit: `Stop counting unowned manifests in the CAS GC baseline rebuild`.

### Later, outside this plan {#later}

- Soak card (spec section "Tests"), in the tooling worktree.
- Statistics baseline for shards no round has reduced.
