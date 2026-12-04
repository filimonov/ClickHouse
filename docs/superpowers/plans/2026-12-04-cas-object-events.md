# CAS: events that say what happened to objects: design and plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `system.events`, and so `query_log.ProfileEvents`, `part_log.ProfileEvents` and `cas_gc_log.ProfileEvents`,
say how many blobs and manifests an operation wrote, reused and deleted, in objects and in payload bytes.

**Architecture:** Ten new events, incremented next to the code that already knows the fact. Nothing existing is
renamed, removed or recounted: old events stay until a later change removes them.

**Tech stack:** C++, `ProfileEvents`, gtest, one stateless test.

**Spec:** this file (the object events of step 3 of
`docs/superpowers/specs/2026-12-03-cas-observability-design.md`, decision D4, rule R2; the request events of that
step are not part of this plan). Names, descriptions and increment sites come from
`docs/superpowers/specs/2026-12-03-cas-observability-appendices.md`, Appendix A ("Events that remain", lines 446-451,
472, 504-506, and the increment-site table, lines 540-544). Review input:
`tmp/gc-bastille/review/observability/sol_r1.findings.txt` ("The claimed publication counter site misses a confirmed
publication"; "`CASBlobsDeletedBytes`: Appendix A says payload bytes; the spec says stored bytes").

Worktree: `/home/mfilimonov/workspace/ClickHouse/cas-pr1`, branch `work/antalya-26.8/cas-observability`. Paths below
are under `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/` unless they start with `src/`, `tests/` or
`docs/`. Line numbers are of commit `39af98edcf4a`; the branch is a few commits ahead, so find the named function.

## Events {#events}

| Event | Counts | Boundary |
|---|---|---|
| `CASBlobsWritten` | blob bodies published: a new version of the object exists (upload to an absent key, upload over a body that has a deletion intent, server-side copy) | completed publications; counted at the point the publication is proven, before the admission check that can still fail the write; a publication retried by the request engine counts once |
| `CASBlobsWrittenBytes` | payload bytes of those bodies, without the blob header | same |
| `CASBlobsReused` | times a part write needed a blob and found its body present, so nothing was uploaded | per part write, not per distinct blob; includes a blob trusted through a published manifest |
| `CASBlobsReusedBytes` | payload bytes of the blobs counted by `CASBlobsReused` | same; every counted reuse adds its size |
| `CASManifestsWritten` | part manifests published | completed writes; a manifest of a part write that fails later still counts |
| `CASInlineFilesWrittenBytes` | payload bytes of files stored inside those manifests | same |
| `CASRefLogRecordsWritten` | records appended to ref logs | completed appends; an append with an unknown outcome is not counted until proven |
| `CASBlobsDeleted` | blob bodies GC confirmed absent after its delete: removed, or already gone; a body a writer replaced is not counted | per round attempt; an attempt that does not commit can count a body again |
| `CASBlobsDeletedBytes` | payload bytes of those blobs, from the size recorded when each was condemned; not space reclaimed | same |
| `CASManifestsDeleted` | manifest bodies GC confirmed absent after its delete, of removed parts and of orphans | per round attempt |

Bytes are payload bytes everywhere in this table. `ValueType::Bytes` for the four byte events, `Number` otherwise.

## Design notes {#design}

- **Additive.** `CASBlobBodyPutAvoided`, `CASRefBatchFlushes`, `CASGCRetiredBodyDeleted` and every other existing
  event keep their increments and meanings. Where a new event has the same boundary as an old one it is incremented
  on the next line; where the boundary differs (`CASBlobsDeleted` excludes a replaced body, which
  `CASGCRetiredBodyDeleted` counts) it has its own condition.
- **Sizes.** A written blob's payload size is `source.size` in `PartWriteTxn::ensureBlobPresent`. A reused blob's
  size is `source.size` on the `HEAD`-hit path, and the manifest entry's `blob_size` on the trusted path
  (`Pool/CasPartWriteTxn.cpp`, the site that emits `BlobReuseAdopt` near `:1049`). If the size is not reachable on
  the trusted path, stop and report: the events must not disagree on population.
- **Condemned size.** `CASBlobsDeletedBytes` uses the size stored in the condemned row. Find out whether that is
  the payload size or the stored size (`CondemnedRow::size`, `Gc/CasBlobInDegree.h`; where it is filled,
  `Gc/CasBlobInDegree.cpp:859-862`). If it is the stored size, subtract the pool's blob header length
  (`poolMeta().blob_header_len`) and say so in the description; do not add a second byte definition.
- **No change** to log tables, to `cas_gc_log` columns, to request counting, to any existing test's expectations.

## Global constraints {#constraints}

- Event descriptions in `src/Common/ProfileEvents.cpp` are one or two sentences, say what is counted and the
  boundary, and use literal names in backticks. Add the events next to the existing `CAS` events, keeping that
  block's order conventions.
- `docs/en/antalya/metrics_and_events.md` carries the same text as `system.events` for CAS events: add the ten.
- Allman braces; no `sleep`; comments only for a non-obvious reason; unit-test names start with `CAS`.
- Gates: `CAS*` in `build` (release) and `build_asan`, Fast-test compile of touched product files in `build_fast`;
  `ninja` without `-j`, logs in the build directory, one build at a time.
- Commits: exact files, `-s`, trailers `Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>` then
  `Co-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>`. No push.
- A new event adds a `ProfileEvent_<name>` column to `system.metric_log`: say so in the commit that adds the events,
  as the earlier commits on this branch do.

## Review focus {#review-focus}

1. A blob published by a write that fails afterwards (admission lost after the `PUT`): counted as written.
2. The same blob needed twice inside one part (hardlinked copies collapse to one upload task): one write or one
   reuse, not two.
3. A part with only inline files: `CASManifestsWritten` 1, `CASInlineFilesWrittenBytes` its payload, no blob event.
4. A GC round that finds a body already absent, and one that finds it replaced by a writer.
5. A round attempt that fails after deleting: the events keep what was done (with the round thread group of the
   previous change, in `cas_gc_log` too).

## Tasks {#tasks}

### Task 1: register the events {#task-1}

**Files:**
- Modify: `src/Common/ProfileEvents.cpp`, `docs/en/antalya/metrics_and_events.md`

- [ ] **Step 1:** add the ten events with the descriptions of the table (description = "Counts" sentence, then the
  boundary sentence), `ValueType::Bytes` for the byte events.
- [ ] **Step 2:** build `clickhouse` and `unit_tests_dbms`; run the existing test that checks every CAS event has a
  description or a docs line, if one exists (`git grep -n "metrics_and_events" src/Disks/tests tests`), and fix what
  it asks for.
- [ ] **Step 3:** commit: `Add CAS events for objects written, reused and deleted`.

### Task 2: writer events {#task-2}

**Files:**
- Modify: `Pool/CasPartWriteTxn.cpp`
- Test: the gtest file that already tests `ensureBlobPresent` outcomes through events (`git grep -ln
  "CASBlobBodyPutAvoided" src/Disks/tests`), new tests there

**Interfaces:**
- Consumes: the events of task 1.

- [ ] **Step 1: failing tests**, each reads event deltas around one part write on the counting test backend:
  - `CASObjectEvents.NewBlobIsWrittenOnceWithItsPayloadBytes`: a part with one blob of 1000 payload bytes:
    `CASBlobsWritten` 1, `CASBlobsWrittenBytes` 1000, `CASBlobsReused` 0.
  - `CASObjectEvents.PresentBlobIsReusedWithItsPayloadBytes`: the same content written by a second part write:
    `CASBlobsReused` 1, `CASBlobsReusedBytes` 1000, `CASBlobsWritten` 0.
  - `CASObjectEvents.TrustedBlobCountsAsReused`: the path that adopts a blob through a published manifest (take the
    setup from the existing test of `CASBlobAdoptTrusted`): `CASBlobsReused` 1 and `CASBlobsReusedBytes` equal to
    the entry's payload size.
  - `CASObjectEvents.BlobOverADeletionIntentIsWritten`: a present body with a deletion intent: `CASBlobsWritten` 1.
  - `CASObjectEvents.BlobPublishedBeforeALostAdmissionIsCounted`: the publication succeeds and the admission check
    after it fails (use the existing hook or fault that the `requireAdmitted` tests use): the call throws,
    `CASBlobsWritten` 1.
  - `CASObjectEvents.HardlinkedCopiesCountOneBlob`: two entries with the same blob in one part: one write.
- [ ] **Step 2:** build, run, see each fail on its first assertion with 0.
- [ ] **Step 3:** add the increments: written, at the proven publication boundary and before `requireAdmitted`;
  reused, at the two reuse sites.
- [ ] **Step 4:** run the new tests and the file's old tests: pass.
- [ ] **Step 5:** commit: `Count blobs a part write wrote and reused`.

### Task 3: manifest and ref log events {#task-3}

**Files:**
- Modify: `Pool/CasPartWriteTxn.cpp` (`stageManifest`), `Pool/CasRefLedger.cpp` (the site of `CASRefBatchFlushes`)
- Test: same gtest file as task 2

- [ ] **Step 1: failing tests:**
  - `CASObjectEvents.ManifestWrittenWithInlinePayloadBytes`: a part with two inline files of 10 and 20 bytes and one
    blob: `CASManifestsWritten` 1, `CASInlineFilesWrittenBytes` 30.
  - `CASObjectEvents.InlineOnlyPartWritesNoBlob`: only inline files: `CASManifestsWritten` 1, no blob event.
  - `CASObjectEvents.RefLogRecordsCountCommittedAppends`: one part published and renamed: `CASRefLogRecordsWritten`
    equals the delta of `CASRefBatchFlushes` and is at least 2.
- [ ] **Step 2:** build, run, see them fail with 0.
- [ ] **Step 3:** add the increments. Inline payload bytes: the sum of the sizes of entries with inline placement in
  the manifest being staged.
- [ ] **Step 4:** run: pass.
- [ ] **Step 5:** commit: `Count manifests, inline bytes and ref log records written`.

### Task 4: GC deletion events {#task-4}

**Files:**
- Modify: `Gc/CasGc.cpp` (where a re-delete outcome is counted, `countRetired(RetiredCount::BodyDeleted)` near
  `:716`; where `report.manifests_deleted` is incremented near `:1612`; the orphan deletions near `:1685`)
- Test: `src/Disks/tests/gtest_cas_gc_intents.cpp` or the file that tests re-delete outcomes

- [ ] **Step 1: failing tests:**
  - `CASObjectEvents.GCDeletedBlobsAndPayloadBytes`: 8 garbage blobs of known payload sizes, two rounds:
    `CASBlobsDeleted` 8, `CASBlobsDeletedBytes` the sum of payload sizes.
  - `CASObjectEvents.GCAlreadyAbsentBodyCountsAsDeleted`: remove one body from the backend before the delete round:
    still 8.
  - `CASObjectEvents.GCReplacedBodyIsNotDeleted`: replace one body (a new version) before the delete round, using the
    existing test's way to produce a `Mismatch` answer: 7, while `CASGCRetiredBodyDeleted` says 8.
  - `CASObjectEvents.GCDeletedManifests`: a dropped part: `CASManifestsDeleted` 1; an orphan manifest removed by the
    sweep: counted as well.
- [ ] **Step 2:** build, run, see them fail with 0.
- [ ] **Step 3:** add the increments with the stated conditions; settle the condemned-size question of the design
  notes and write the answer in the event's description.
- [ ] **Step 4:** run the new tests and `CASGC*`: pass.
- [ ] **Step 5:** commit: `Count blobs and manifests GC confirmed deleted`.

### Task 5: per-query visibility {#task-5}

**Files:**
- Create: a stateless test with `./tests/queries/0_stateless/add-test <name>.sh` (name it
  `cas_object_events_per_query`), modelled on `tests/queries/0_stateless/05486_cas_blob_intent_requests.sh` (same
  tags, same way of reading `system.query_log`)

- [ ] **Step 1:** the test inserts a part into a CAS table, then inserts the same rows into a second table, flushes
  logs and prints, per insert, from `query_log.ProfileEvents`: whether `CASBlobsWritten` is positive and
  `CASBlobsReused` is zero for the first, the reverse for the second, whether `CASBlobsReusedBytes` of the second
  equals `CASBlobsWrittenBytes` of the first, and `CASManifestsWritten` = 1 for both. The reference file holds
  booleans and small integers only.
- [ ] **Step 2:** run it if a server can be started under the rules of the worktree (standalone server on ports
  19381 to 19383 only, after showing they are free; stop it by exact PID). If not, say it was not run.
- [ ] **Step 3:** commit: `Test CAS object events per query`.

### Task 6: gates {#task-6}

- [ ] `build`: `CAS*`. `build_asan`: build, `CAS*`, no sanitizer line. `build_fast`: compile the touched product
  files. Style check of the new stateless test if `ci/jobs/check_style.py` has a function for test tags.

## Revision 2: narrower boundaries {#revision-2}

Review round 1 (`tmp/gc-bastille/review/observability/sol_plan3.findings.txt`, sol, REJECT): the sites named above
cannot deliver the boundaries stated above without new state kept across retries and recovery. This revision
narrows the boundaries to what one site proves, instead of adding state. It is binding and overrides the tables and
tasks above where they differ.

**Principle:** an event counts a fact that the incrementing call itself proved. No counting state is kept across
calls, retries or recovery.

| Event | Boundary in this revision | Site |
|---|---|---|
| `CASBlobsWritten`, `CASBlobsWrittenBytes` | a publication whose success this call received. A publication whose answer was lost and whose body was then observed present counts as reused: a present body does not name its publisher. Each fresh publication of the outer retry loop that succeeds counts | `PartWriteTxn::ensureBlobPresent`, at the proven publication (`Pool/CasPartWriteTxn.cpp:562`), before `requireAdmitted`; covers streaming, an upload over a deletion intent, a rejected token, a staged S3 copy |
| `CASBlobsReused`, `CASBlobsReusedBytes` | one per reuse decision of a part write: a `HEAD` hit (`:462`, `source.size`) or a manifest entry trusted through a published manifest (`:1062`, `entry.blob_size` from `adoptEvidence`). Per decision, not per distinct blob: duplicate entries of one manifest on the trusted path each count, and a repeated upload or promote call counts again | those two sites |
| `CASManifestsWritten`, `CASInlineFilesWrittenBytes` | as above; a restaged manifest counts again | after the proven write in `stageManifest` (`:769`), `inline_total` (`:669`) |
| `CASRefLogRecordsWritten` | **dropped from this change.** Counting every proven append needs state kept across wedge resolution and recovery (`Pool/CasRefLedger.cpp:2920`, `:3559`, `:1446`, `:1303`). `CASRefBatchFlushes` stays as it is | none |
| `CASBlobsDeleted`, `CASBlobsDeletedBytes` | a body delete that GC sent and the store answered `Removed` or `Gone`. A body found absent before the delete step (`IntentStep::Standing`, `Gc/CasBlobInDegree.cpp:819`) is not counted: GC sent no delete. A `Mismatch` answer is not counted. Sizes are payload bytes already (`Gc/CasGc.cpp:2632` subtracts the envelope): no conversion | immediately after the answer (`Gc/CasGc.cpp:682`), before the apply hook and bookkeeping that can throw |
| `CASManifestsDeleted` | a manifest delete that GC sent and the store completed: owner removals and orphan removals answered `Removed` or `Gone`. Counted per completed subrequest, so keys deleted before a later key of the same batch fails still count (`Gc/CasGc.cpp:626`). Writer debris cleanup is not GC and is not counted | the batch path (`:1613`), the per-key fallback (`:626`), the orphan path after the mismatch check (`:1682`) |

Nine events remain. Descriptions in `ProfileEvents.cpp` state these boundaries.

**Tests, corrected and added** (fixtures named by the review):
- Writer: `gtest_cas_upload_detached.cpp:67`, `:101`, `:216` (new, present, intent); `gtest_cas_part_write.cpp:970`
  (trusted); `BlobPublicationFenceBackend`, `gtest_cas_fence_generation.cpp:155` (lost admission);
  `gtest_cas_upload_fanout.cpp:507` (duplicates within one fan-out: one write).
- New `CASObjectEvents.LostPublicationAnswerCountsAsReused`: the setups of `gtest_cas_part_write.cpp:2692` and
  `:2959`: `CASBlobsWritten` 0, `CASBlobsReused` 1 for the streaming and the copy case.
- New `CASObjectEvents.TrustedDuplicateEntriesEachCount`: a manifest with two entries of one blob on the trusted
  path: `CASBlobsReused` 2.
- Manifest: `gtest_cas_part_folder_access.cpp:314`, `:342`. The ref-log test is dropped.
- GC: `IntentPool::makePending` (`gtest_cas_gc_intents.cpp:337`). `GCAlreadyAbsentBodyIsNotCounted` replaces the
  "still 8" test: one body removed before the round (`:1499`): `CASBlobsDeleted` 7. `GCReplacedBodyIsNotDeleted`
  produces `Mismatch` with `before_body_delete` (`:1293`): 7, and it does not assert the old event's value.
- New `CASObjectEvents.GCFailedRoundKeepsDeletedCounts`: `gtest_cas_gc_redelete_concurrency.cpp:1051`: the round
  fails after some deletes; the events hold the deletes that were answered.
- New `CASObjectEvents.GCManifestFallbackCountsCompletedKeys`: the per-key fallback with a later key failing.
- Manifests: `gtest_cas_gc_manifest_bulk_delete.cpp:42`, `gtest_cas_orphan_manifest_sweep_schedule_gc.cpp:488`.

**Unchanged:** every existing event, its increments and the audit rows; `gtest_cas_part_write.cpp:2723` and
`05486_cas_blob_intent_requests.sh:110` keep passing untouched. Task 3 loses its ref-log step; the rest of the task
list stands.

## Amendments from review round 2 {#amendments-2}

Review: `tmp/gc-bastille/review/observability/sol_plan3_r2.findings.txt` (sol, APPROVE WITH CHANGES; the other eight
boundaries fit their sites; nothing existing changes). Binding; they override revision 2 for `CASManifestsDeleted`.

1. **Count per completed subrequest, not at the outer site.** `removeCohortWriteOnce` splits a cohort by the
   backend's batch limit; a later request can fail after earlier ones succeeded (`Gc/CasGc.cpp:1610-1613`).
   Increment after each successful bulk or fallback subrequest; do not also increment at `:1613`.
2. **The fallback helper deletes other objects too** (`Gc/CasGc.cpp:626` also serves blob-intent deletion, `:665`,
   and ref cleanup, `:5074`). Pass a completion callback that only the owner-manifest caller sets.
3. **An absent orphan sends no delete** (`Gc/CasGc.cpp:1664-1686`: `outcome` defaults to `Gone` when `HEAD` finds
   nothing). Count only when the manifest was observed and a delete was sent.
4. **Description:** "Number of manifest keys in successful GC delete calls, including keys those calls report
   already absent."
