---
id: CAS-268
title: Reject incomplete GC outcomes and oversized state lines
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-01 00:48'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'area:formats'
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
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasGcOutcomesFormat.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasGcStateFormat.cpp
priority: low
type: chore
ordinal: 333000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Damaged GC outcome records can produce misleading counts.

**Example.** An outcome record without `kind` or `outcome` takes the default `Blob` or `Spared` value.

**Goal.** Reject incomplete records and prevent the state writer from emitting a line its reader rejects.

**Details.**
- Current review: Formats/CasGcOutcomesFormat.cpp:110-126 has no required-field check; Formats/CasGcStateFormat.cpp:42-77 caps only the decoder.
- Correction: The state writer now has two cursors, rather than the single variable LIST key described in the historical account.
- Historical account and provenance (the earlier line numbers and claims reflect the recorded review):
  - `decodeOutcomeLog` sets `kind` and `outcome` only when the keys are present (`CA/Formats/CasGcOutcomesFormat.cpp:105-111`), so a record without them decodes as `Spared`/`Blob`.
  - The only consumer is the round report's tally, so the impact is a skewed counter.
  - The fold seal already refuses incomplete records (`2bbcbb18683`).
  - `encodeGcState` checks only `gc_shards >= 1` (`CA/Formats/CasGcStateFormat.cpp:37-48`), while `decodeGcState` enforces a 64 KiB `line_cap`; `encodeFoldSeal` calls `checkLineBytes`.
  - The only variable field is a LIST key (~1 KiB), so it is unreachable today.
  - Both behavior-only, no wire-format change.
  - Provenance: BACKLOG/formats-and-storage.md#outcome-log-oc-not-required and #gc-state-encode-no-line-cap; verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 An outcome-log record missing `kind` or `outcome` is refused as `CORRUPTED_DATA`
- [ ] #2 `encodeGcState` refuses a line its decoder would refuse
- [ ] #3 gtests cover both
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
- First recorded: 2026-08-21 (bab19a3de54, by 'gc-state-encode-no-line-cap')

2026-12-01, stabilization batch 2: implemented on the working branch (commit 46969706926f) and REMOVED at the final review. The cap on the encoded gc/state line can be hit by ordinary growth: a state at the exact cap becomes one byte too long when its lease sequence grows from 9 to 10, so a renewal or a lease steal fails before the state write, and fails again on every retry; a migration can hit the cap when it adds intent_sweep_cursor after raising the reader floor (CA/Formats/CasGcStateFormat.cpp:60, CA/Gc/CasGc.cpp:6174,6232, CA/Tools/CasMigratePool.cpp:236). Needs the lease growth qualified and the migration encoding checked before the floor write. The outcome-log half (incomplete records refused) is sound on its own and could be taken separately. The implementation and its tests stay in the working branch history (the commit and its revert) for reuse. Evidence: tmp/stab/batch-02/final/FINAL-REVIEW-sol.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Formats/CasGcOutcomesFormat.cpp:~110-118 kind/outcome set only when key present, no required check; Formats/CasGcStateFormat.cpp has line_cap only on the decode path (:75), none on encode. Changes: none. Pointers stale: CasGcOutcomesFormat.cpp:105-111 now ~:110-118; CasGcStateFormat.cpp:37-48 not rechecked.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 3–5 h + CI.
Assessment: size XS -> S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Add the two format checks with narrow regressions and keep valid bytes identical.
Finding: Outcome omissions still default on replay. The state writer now has two cursors and lacks the reader line cap.
Remaining work: Track presence of each outcome field separately and throw `CORRUPTED_DATA` for either missing field. Keep enum checks, unknown-field rules and count framing. Add one omission case per field in `src/Disks/tests/gtest_cas_gc_outcomes_format.cpp` beside `RecordRequiresCompleteBlobRefAndTokenGroups` at line 95. When removing the leading `kind`, include its following comma so a JSON syntax error cannot satisfy the test.
Links: No prerequisites. CAS-29.11 covers outcome accounting when audit rows are truncated. CAS-266 covers broader bounds, including tolerant JSON keys. Neither shares this fix. Both checks fit in one stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-268
---
<!-- COMMENTS:END -->
