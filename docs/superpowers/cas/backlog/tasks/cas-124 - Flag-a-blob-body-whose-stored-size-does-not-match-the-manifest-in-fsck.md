---
id: CAS-124
title: "Report referenced blobs with the wrong stored size"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 12:40'
labels:
  - 'user-impact:low'
  - 'area:fsck'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
  - 'ga-20261122:blocker'
  - 'ga-gate:G4'
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Tools/CasFsck.cpp
priority: medium
type: enhancement
ordinal: 162000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The checker can call a truncated blob reachable without reporting its wrong length.

**Example.** A referenced body shorter than its manifest claim can pass the existence check.

**Goal.** Report a confirmed size mismatch with the expected and actual sizes.

**Details.**
- The original no-request claim below is too broad. Scoped scans use `HEAD`; global LIST mismatches need a confirming `HEAD` and a surviving current witness. A healthy-looking LIST size can hide a wrong body.
- Historical task detail and provenance follow:

fsck takes each blob's size from the LIST (`CA/Tools/CasFsck.cpp:729-746`) and HEADs only listing misses (`:750-761`), but
never compares the size with the expected envelope plus logical size, so a truncated body passes as `Reachable`. The size is
already in hand, so the check costs no requests. The write path already refuses such a body at adoption
(`PartWriteTxn::ensureBlobPresent`, `CA/Pool/CasPartWriteTxn.cpp:408-422`); fsck is the only detector for one that lands later.

Provenance: BACKLOG/operability-and-introspection.md#disk-error-audit-followups-2026-07-21 (DESIRABLE fsck physical-size check); verified 2026-09-26 against dd0ed2f263a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 fsck reports a size-mismatched reachable blob as a hard finding with its key, expected and actual size
- [ ] #2 A gtest truncates a referenced blob and fsck fails `clean`
- [ ] #3 The new finding is added to `kFsckHardFindings` and every render surface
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `Reachable` is 2026-06-04 (0f24cea5ab2); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 CasFsck.h has no size-mismatch finding or field. Changes: none. Would settle it: CasFsck.cpp blob classification not read for a size comparison.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 1.5–2.5 days + CI.
Assessment: size S -> M, estimate 1.5–2.5 days (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Add a confirmed hard size finding in both scan modes and expose it through the SQL, CLI and soak consumers.
Finding: Both FSCK modes accept a present wrong-length body. Confirm suspect LIST metadata and original owners before a hard verdict.
Remaining work: Retain expected logical sizes and typed original-life/ref ownership alongside unique reachable keys at the manifest walk. Compare with the persisted envelope using an underflow-safe subtraction and safely report the expected on-store byte count. Keep multiple owners and surface contradictory lengths when current owners actually disagree, including the case where the stored body matches one claim. Use LIST size for the healthy full-scan fast path.
Links: No prerequisite. CAS-308 concerns how bad bodies arrive or are treated on publication; CAS-33 concerns bodies with no ref edge.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-124
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б4, gate G4: pool is operable and verifiable).
What a user meets: `cas-fsck` on a real pool takes hours or does not reach a verdict, and a partial run exits with code 0.
Trigger and evidence: Observed (GCS 2026-11-19, 43,227 bodies): the summary took 2 min 23 s before GC, hung for 8+ min after GC and was killed at 12 min 43 s; `--detail` takes 0.29 s per manifest, about 3.5 h for 43k, killed at 27 min; `--verify-intents` took 14 min 43 s for 4,393 intents. In July: a 29 GiB pool, code 159 with no result after 731 s (CAS-140). Progress reporting by phase is already fixed; the speed is not.
Workaround today: Run `--namespace` and `--partial` in pieces; there is no overall verdict.
This task's part: Flags a blob body whose size differs from the manifest (today truncated data counts as reachable and clean); 2 d. Other tasks of the item: CAS-502, CAS-140, CAS-9.
Needs: Just the work.
---

author: stabilization-20261122
created: 2026-11-22 12:40
---
Spec and review 2026-11-22 (tmp/intents/stab/c124-fsck-wrong-length-body/: SPEC.md pinned to 633c8b3bb1d, review-astra.out). Confirmed: fsck checks only that a body exists; the expected stored size is exact (blob_header_len + blob_size; blob_header_len for the empty blob; inline files have no object), so a present body of the wrong length passes as healthy. An over-long body is read without notice and a later insert of the same content throws CORRUPTED_DATA; the opt-in S3 staging copy publishes with no length check. Proposed: a hard finding 'wrong_length' (class, detail row, summary token appended after the existing fields, SQL column at position 27, exit 1); a LIST size only triggers one HEAD and is never a verdict; no added request for accurate matching listings. The review's verdict is 'ready with the listed changes', and the changes are substantive: the hard condition needs a surviving WITNESS (at least one re-resolved ref whose current payload claim disagrees with the observed HEAD size, kept through the late confirmation: re-using the existing owner recheck unchanged reports corruption against a correct surviving owner when the only wrong claim was dropped meanwhile); the confirmation read must be under the scan deadline; 'reachable' keeps its meaning (a mismatched present key counts once in reachable and once in wrong_length). Size with those changes: well over 100 production lines plus a SQL column. Not implemented: not observed on any stand, and larger than a stabilization story. Known limit of the proposal: in global mode a LIST that reports a healthy-looking size hides a wrong body.
---
<!-- COMMENTS:END -->
