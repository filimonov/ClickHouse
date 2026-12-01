---
id: CAS-238
title: Correct misleading CAS source comments
status: To Do
assignee: []
created_date: '2026-08-04'
updated_date: '2026-12-01 04:06'
labels:
  - 'user-impact:none'
  - 'area:write-path'
  - 'area:ref-ledger'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
milestone: m-4
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasRequests.h
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasRequests.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPartWriteTxn.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefCatalog.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasOrphanManifestSweep.cpp
  - utils/ca-soak/configs/storage_conf_s3cache_ch1.xml
priority: low
type: chore
ordinal: 303000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Several internal comments describe behavior that has changed.

**Why.** Some GC comments still name the removed `recoverRefTable` function.

**Goal.** Make the current comments match the code.

**Details.**
- Correction: the `Task 2 review` citation is already absent on the checked branch. The old marker and checkpoint comments apply only to refs that retain those protocols. The 26.6 port is dropped under the 2026-11-22 freeze. Coordinate with `CAS-130`, `CAS-236` and `CAS-237`.
- Historical record, as originally reported; current corrections are above:

Comment-only fixes, one pass (same text on both branches unless noted):
- `CA/Backend/CasRequests.h:28` `isDefinitelyRefusedWrite`: drop the "no reissue left to sign" disjunct; under `once` no refresh runs.
- `CasRequests.h:336-339` `any_ambiguous`: the "saw the precondition move" claim holds only in the ambiguous arm; `!any_ambiguous` returns `Conflict{NotObserved}`.
- `CasRequests.cpp:900` `writeLoop`: the proof is the observed precondition, not "DIFFERENT bytes" (`decide` may repeat bytes).
- `CasRequests.h:168-170` `admit`/`resume`: neither reads the backend, `resume` reads no member; fix the enumeration.
- `CA/Pool/CasPartWriteTxn.cpp:330-337` `reconcileMetaClean`: an absent body does not imply an absent marker.
- `CA/Pool/CasRefCatalog.cpp:655` cites "the Task 2 review's own note"; keep the reason, drop the reference.
- `CA/Gc/CasOrphanManifestSweep.cpp:35,172`, `CA/Gc/CasGc.cpp:84` name the dead `recoverRefTable`; the function is `recoverRefTableDetailedFromAuthority`.
- `src/Disks/tests/gtest_ca_wiring.cpp:2160` names the deleted `CasRequestControl.cpp`.
- `utils/ca-soak/configs/storage_conf_s3cache_ch1.xml:7` claims cache-over-CA fails with `NOT_IMPLEMENTED`; fixed by `3ed0e5f5030`.

Provenance: BACKLOG/docs-and-cleanup.md#minor ([stale-recover-ref-table-comments], U9 prose, U6 re-review prose, engine fix round prose 2026-09-03, [s3cache-config-comment-stale]); related CAS-130 (B-tag sweep). Verified 2026-09-26 against 6eb16e1cc56 and 8d62c314ec1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Correct each remaining listed comment; remove stale `recoverRefTable`, `CasRequestControl` and review-task references.
- [ ] #2 Change comments only. Build and pass the `CAS*` gtest gate.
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
First recorded: 2026-08-04 (967849c785b, by 's3cache-config-comment-stale')

2026-11-11: one more false comment. `CA/Pool/CasRefLedger.h`, comment above `publishCkptContribution`, bullet on `runRecoveryWalkOnce`: "it is the only writer that mints seals, so it is the only writer that can record where the chain now ends". False: the commit path in `CA/Pool/CasRefLedger.cpp` (the contribution built with `.last_epoch_seal = refLogTxnIsEpochSeal(txn) ...`) also contributes an epoch seal's id when the committed transaction is a seal. Truth to state: both the recovery walk and the commit of a seal transaction contribute `last_epoch_seal`. The line predates the ref cleanup bundle branch (`fix/antalya-26.8/cas-ref-cleanup-per-life-licence`), which left it untouched.

Split off: the comment fixes in CasRequests.h (isDefinitelyRefusedWrite, any_ambiguous), CasRequests.cpp (writeLoop), CasGc.cpp and CasOrphanManifestSweep.cpp (page hook) and gtest_ca_wiring.cpp are done by the task "Correct eight misleading comments in the CAS request engine, GC page hook and a wiring test". Left here: the s3cache XML comment in utils/ca-soak/configs/storage_conf_s3cache_ch1.xml (the file exists in the master harness, outside the stabilization branch tree). The CasRefLedger.h note about "the only writer that mints seals" and the old marker and review references are absent at this head and need no edit; release-ref work stays outside this task. New task: CAS-613.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: still present in cas-pr1: recoverRefTable in Gc/CasOrphanManifestSweep.cpp:35 and Gc/CasGc.cpp:183; CasRequestControl in src/Disks/tests/gtest_ca_wiring.cpp:2299; NOT_IMPLEMENTED claim in utils/ca-soak/configs/storage_conf_s3cache_ch1.xml:7. The 'Task 2 review' text in CasRefCatalog.cpp is no longer found, so that bullet is already done. Changes: none. Pointers stale: gtest_ca_wiring.cpp:2160 now :2299; CasGc.cpp:84 now :183; CasRefCatalog.cpp:655 bullet already fixed.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 3–5 h + gates.
Assessment: size S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Correct the live comments in one comment-only commit and track the legacy protocol comments on the release refs that still contain them.
Finding: Request and GC comments still misstate proof. Marker and checkpoint fixes apply only to refs retaining those protocols.
Remaining work: On intent HEAD, rewrite the request header and inner-write reset comment, describe delivered pages at both GC hooks, and update the wiring test comments to describe immediate deterministic failure and compensation. Reword the XML in its master harness tree to describe the supported cache layering, preserving the config. Leave the removed sites alone on 26.8 intent.
Links: CAS-130 can absorb overlapping provenance cleanup in the wiring test. CAS-236 also removes a dead `CasRequestControl.cpp` citation in shared S3 code. Coordinate the GC page-hook wording with CAS-237. No code prerequisite or unblocker found.
Owner questions: 1. Which release refs should receive the comment ports, intent only, intent plus 26.8 base, or both maintained releases and intent?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-238
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: Inaccurate protocol comments.
Exposure: Maintainers.
Fix: 3-5 h plus 2-3 h for release ports.
Effect on this task: The 26.6 comment port is dropped; the task continues for the intent line.
---
<!-- COMMENTS:END -->
