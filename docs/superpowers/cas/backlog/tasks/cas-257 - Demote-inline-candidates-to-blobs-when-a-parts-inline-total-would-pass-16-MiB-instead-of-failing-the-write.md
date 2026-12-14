---
id: CAS-257
title: Store excess inline files as blobs instead of failing a part write
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-14 16:56'
labels:
  - 'user-impact:medium'
  - 'area:write-path'
  - 'area:formats'
  - 'complexity:medium'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:medium'
  - 'estimate:2w'
  - 'ga-20261122:unproven'
  - 'ga-gate:G6'
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPartWriteTxn.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedTransaction.cpp
priority: medium
type: bug
ordinal: 322000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A part write fails when its small files exceed the combined inline limit.

**Example.** A part with more than 16 MiB of inline candidates raises `LIMIT_EXCEEDED`.

**Goal.** Store enough candidates as blobs to keep the manifest within its limits.

**Details.**
- `PartWriteTxn::stageManifest` refuses a manifest whose inline entries total more than `kMaxManifestInlineBytesTotal = 16 MiB` (`CA/Pool/CasPartWriteTxn.cpp:57`, check `:612-614`) with `LIMIT_EXCEEDED`.
- The per-entry cap has a spill path (a candidate above `INLINE_CAP` becomes a blob, `CA/ContentAddressedTransaction.cpp:100`, `:968-1000`), the total has none.
- A part whose inline-eligible files sum past 16 MiB fails every INSERT, merge or repoint, permanently for that schema and data shape.
- Inline candidates are everything `partFileMustStayBlob` (`:67-75`) misses: `.cmrk4`, skip-index `.idx`, `primary.cidx` and each projection's `<proj>.proj/primary.idx`.
- Projection files live in the parent manifest. The earlier estimate was 8-17 near-1-MiB files; exceeding 16 MiB requires at least 17 files under the 1 MiB per-entry cap.
- Fail-closed and loud; no corruption.
- CAS-80 (allowlist) shrinks the exposure but does not close it.
- Behavior-only, no wire-format change.
- Provenance: BACKLOG/formats-and-storage.md#manifest-inline-budget-no-spill (2031-triage CAS-044); related CAS-80 (CAS-80).
- Verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A part with projections whose inline-eligible files total over 16 MiB is written, with the largest candidates stored as blobs
- [ ] #2 The manifest stays within all caps, and a gtest pins the demotion order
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
First recorded: 2026-08-21 (bab19a3de54, by 'manifest-inline-budget-no-spill')

2026-12-14: PR 2980 (https://github.com/Altinity/ClickHouse/pull/2980, "Limit memory retained by CAS inline file writers per transaction") merged into `antalya-26.8` as merge commit `ce48c5289fb5`. It adds a 16 MiB budget per transaction for inline writer payloads: a small file that does not fit goes to `cas_scratch_path` (event `CASInlineWriteMemoryBudgetSpills`). Whether the manifest inline total can still pass 16 MiB and raise `LIMIT_EXCEEDED` is not re-checked on the merged tree: recheck before working on this task. Open review items of that PR (comment of 2026-12-10: `UNREACHABLE` in `putEntryForHardLinkOrMove` after `commit`, two `moveDirectory` cases without tests, `has_finalized_file_write` not carried across parts, docs) wait for the author's follow-up PR.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasPartWriteTxn.cpp:59,637-639 still throws when inline_total exceeds kMaxManifestInlineBytesTotal; no demotion path found by grep. Changes: none. Links: related CAS-80 (allowlist shrinks exposure). Pointers stale: CasPartWriteTxn.cpp:57,:612-614 now :59,:637-639.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 4–6 d.
Assessment: size M, estimate 4–6 d (bucket 2w), complexity high, risk low -> medium, certainty high.
Recommendation: schedule: Ship deterministic aggregate placement for both fresh writes and committed-part repoints, using the ordinary blob publication protocol.
Finding: The 16 MiB cap still throws. Repoints must account for retained inline entries and publish real bodies for demotions.
Remaining work: Calculate inline bytes on the effective final entry set, after removals and replacements. If over budget, select descending payload size with an ascending path tie-break, stopping at or below the cap. Keep each selected entry's full algorithm/hash, set its logical size, and retain an owned repeatable payload source for upload. Use the existing staging/fan-out contract for new writes.
Links: CAS-15 is the preferred shared repoint change and needs owner approval for its one-build design. CAS-177 overlaps the scratch-abandon failure. CAS-80 narrows candidate types but is optional. CAS-16 needs this cap handling before wider inlining.
Owner questions: 1. Ship the one-build repoint seam with this fix under CAS-15, or retain the scratch build and land the cap fix first?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-257
---

author: ga-review-20261122
created: 2026-11-22 10:34
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н4, gate G6: writes survive storage stalls).
What a user meets: Inline files are limited to 16 MiB per part (files up to 1 MiB are inlined; Compact marks and skip indexes go inline), so a large merge of a wide table may fail every time.
Trigger and evidence: Mechanism found by reading the code; the failure was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: Demotes inline candidates to blobs when a part's inline total would pass 16 MiB, instead of failing the write. Other task of the item: CAS-80.
Needs: An experiment: count the inline bytes of the largest otel.demo parts; synthetic merge with 200 columns, 1e8 rows and skip indexes.
---
<!-- COMMENTS:END -->
