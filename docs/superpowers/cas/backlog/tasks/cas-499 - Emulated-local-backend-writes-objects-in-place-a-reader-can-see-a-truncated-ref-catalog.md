---
id: CAS-499
title: "Publish local CAS objects atomically"
status: To Do
assignee: []
created_date: '2026-11-18 17:13'
updated_date: '2026-11-22 10:34'
labels:
  - 'user-impact:medium'
  - cas
  - local-backend
  - 'area:backend'
  - 'risk:medium'
  - 'confidence:plausible'
  - 'impact:wrong-result'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
  - 'ga-20261122:unproven'
  - 'ga-gate:G1'
dependencies: []
priority: medium
type: bug
ordinal: 604000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A local CAS reader can see a partly written object, including the catalog of live references.

**Example.** A background table drop saw `CAS cas_ref_catalog: truncated object (line without terminator)` and retried successfully.

**Goal.** Readers see complete objects when local CAS metadata is replaced.

**Details.**
- `ObjectStorageBackend::emuWrite` in `CasObjectStorageBackend.cpp:495` calls the plain `LocalObjectStorage::writeObject` path at `LocalObjectStorage.cpp:630`. The call truncates the file on open. The current `emuWrite` is at `CasObjectStorageBackend.cpp:504`.
- A reader can observe a partial object through `stream`, which holds `emu_mutex` only for the open. A failed write before `finalize`, or another backend instance on the same path, can also expose it.
- In stateless test `04284_cas_backup_pointer_holding` under `-j4`, a background `dropTableFinally` logged `CAS cas_ref_catalog: truncated object (line without terminator)` with `CORRUPTED_DATA`. The drop retried and succeeded. Six reruns did not reproduce it.
- The behavior predates the `blob-intents` branch and was unchanged since `0aa837e942e`. An S3 store cannot show this local-file behavior.
- One option is a temporary file and rename, as in `emuPublishBlobAtomically`. But `listUnder` lists the directory before taking the lock, formerly at `:1105`. It must hide temporary names from listings of refs, `blob-intents/` and `gc/gen/`.
- The emulated backend's token table never shrinks. The comment in `CasBackend.h` calls the backend tests-and-development only, while the docs describe a single-node setup.

- From CAS-277 (merged 2026-11-30):
  - Blob bodies on the emulated backend are installed atomically (`emuPublishBlobAtomically`, `CA/Backend/CasObjectStorageBackend.cpp:488`). Ordinary metadata and ref writes go through `emuWrite` (`:478`, called at `:867`) and `LocalObjectStorage::writeObject` on the final key with `O_TRUNC`. Lines `:478`, `:488` and `:867` are from 2026-09-26; on 2026-11-21 they were `:495` (the `emuWrite` body spans `:495-503`), `:505` and `:881`.
  - A known case: two concurrent fetches write one `detached/<part>` ref, and a reader of that key can see a half-written object.
  - Safe on S3 (atomic PUT). The problem shows in CI, unit tests and local pools only.
  - Provenance: `BACKLOG/formats-and-storage.md` [B66a]; the POSIX backend would retire it. Verified 2026-09-26 against `8b87aa15d21` (`cas-gc-rebuild`) and `8d62c314ec1` (`altinity/antalya-26.6`).
  - The same truncation path as this task: a parked raw reader catches it; a same-adapter full read waits for the writer.
  - Fix shape: stage ordinary writes in an exclusively created sibling, keep the current read-only and path checks, and finalize before rename. Keep the precondition, rename and token mint under the existing lock. Remove failed scratch files and surface the original error.
  - CAS-276 (Mode::Posix) and its planning task CAS-276.1 may eventually retire the adapter. CAS-278 covers expiry, CAS-279 mountpoint reads, CAS-276.2 the deployment contract.
  - Estimate when the two were merged: 1.5-2.5 d shared, size S to M, risk low to medium. Full notes: `docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md`, section CAS-277. Grooming 2026-11-21 found `LocalObjectStorage` first mentioned in docs on 2026-06-11 (`99466809c92`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Mutable emulated writes go through a sibling temporary file plus rename, keeping the existing lock and token semantics
- [ ] #2 A gtest with a concurrent reader never observes a partial object
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
Merged from CAS-277 (2026-11-30):

First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `LocalObjectStorage` is 2026-06-11 (99466809c92); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Backend/CasObjectStorageBackend.cpp:495-499 emuWrite still calls object_storage->writeObject(..., WriteMode::Rewrite) and writes in place; a temporary file plus rename exists only for blobs (emuPublishBlobAtomically, ~line 909). Changes: area set to backend; size unset -> small (S): temp file plus rename, and hide temporary names from listUnder; risk set to medium; confidence set to plausible; impact:wrong-result; type unset -> bug: a reader can see a truncated object. Size: S. Pointers stale: line numbers match (:495).
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 1.5–2.5 days.
Assessment: size S -> M, estimate 1.5–2.5 days (bucket 2-3d), complexity medium, risk medium, certainty high.
Recommendation: schedule: Give emulated local CAS writes atomic visibility and prove exact-token behavior before putting the fix into a stabilization PR.
Finding: Emulated metadata writes truncate in place. Full catalog GET locks one backend only, and expiry rejects real local ETags.
Remaining work: Factor a CAS-local staged-file publish seam for `emuWrite` and `emuPublishBlobAtomically`. Use exclusive temporary creation, the existing read-only and path checks, cancel/cleanup on any pre-rename failure, and same-filesystem publication. Reserve an unambiguous temporary name or subtree and keep it out of the logical list before token conversion, limit and cursor, including after an interrupted process.
Links: No hard dependency. CAS-498 shares the local transport but still needs independent administrative exclusion. Keep deleted-token reclamation a separate change.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-499
---

author: ga-review-20261122
created: 2026-11-22 10:34
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н9, gate G1: no silent wrong result or data loss).
What a user meets: The local backend writes objects in place, so a reader can see a truncated catalog.
Trigger and evidence: Mechanism found by reading the code; not reproduced and not excluded.
Workaround today: None recorded.
This task's part: The emulated local backend writes objects in place, so a reader can see a truncated ref catalog.
Needs: An experiment: a gtest with a parallel read during a replace.
---
<!-- COMMENTS:END -->
