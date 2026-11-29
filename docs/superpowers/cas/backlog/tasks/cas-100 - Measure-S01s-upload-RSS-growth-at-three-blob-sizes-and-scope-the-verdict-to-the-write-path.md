---
id: CAS-100
title: Measure upload memory at three blob sizes
status: To Do
assignee: []
created_date: '2026-09-01'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'area:write-path'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
dependencies: []
references:
  - utils/ca-soak/scenarios/cards/s01_s02_huge_blob.py
priority: low
type: research
ordinal: 138000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Measure S01 upload memory at three blob sizes.

**Why.** The existing whole-server RSS verdict can hide the cost of the CAS write path.

**Goal.** Classify the growth and make the verdict specific to the write path, or explain the whole-server measure.

**Details.**
- S01 RSS growth during the upload was 0 at `ci` (512 MiB blob) and 2.228 GiB at `full` (8 GiB blob, 28%).
- The full-scale growth tracks the blob size, but two measurements do not establish a scaling law.
- The notes also record a conflicting `ci` result.
- The verdict is `growth < blob size` (`utils/ca-soak/scenarios/cards/s01_s02_huge_blob.py:150`), which only catches full materialization. `Memory` samples (139, 43% in undecomposed pool frames): 42% in `SerializationString::deserializeBinaryBulkWithSizeStream` under `MergeTreeReaderWide::readData` and 6% in `ColumnString::shrinkToFit` inside `MergeTask`, i.e. the merge's String reads.
- Only 7% was in the CAS write path (`publishBlob`, `PartWriteTxn`).
- Provenance: BACKLOG/performance.md#s01-rss-scales.
- Comparison point Altinity#2233 is closed.
- Verified 2026-09-26 against dd0ed2f263a.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 RSS growth is recorded for three blob sizes and classified as proportional, bounded or above the blob
- [ ] #2 The share of growth in CAS write-path frames is reported for each size
- [ ] #3 S01's verdict measures the write path, or the card documents why whole-server RSS is kept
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
First recorded: 2026-09-01 (9deed66b471, by 's01-rss-scales')

Merged from u19a-soak (Measure S01's upload RSS growth at three blob sizes and scope the verdict to the write path): Facts to add to CAS-100 (2026-06-28 measurements, after the streaming `putBlob` fix ccfa687c373):
The residual ~2x insert peak comes from generic insert block buffering, not from the CA path. A 2 GiB single-part CA insert peaked at 4.33 GiB with default settings for both 512 x 4 MiB and 32768 x 64 KiB rows. With `max_block_size=1024, min_insert_block_size_bytes=32MiB`, the same insert peaked at 358 MiB, which is O(block) and constant in part size.
Memory-profiler attribution at 1 GiB showed the peak in the test's `randomString` column. The ColumnString grew to a 2 GiB power-of-two capacity. The other large allocator was `WriteBufferFromS3::allocateBuffer` multipart churn: 63 x ~16 MiB, freed per part. No blob-sized String allocation remained.
Verdict idea from the source: run S01 with a small `max_block_size` and assert that peak stays bounded as the blob size grows. That is a regression guard that can go red, unlike `growth < blob size`.

Merged from u19c-soak (Measure S01's upload RSS growth at three blob sizes and scope the verdict to the write path): Earlier data point that contradicts the "0 at ci" figure: run 20260717T033430_S01_seed1 at ci scale (512 MiB blob, binary
`cdac5ce8409c`, 2026-07-17) recorded peak RSS growth of 531 MiB during the upload and failed the `growth < blob size` verdict.
At dev scale (64 MiB blob) growth was 51 MiB on 2026-07-11. Include ci in the three-size measurement and explain the spread.
Provenance: utils/ca-soak/scenarios/BACKLOG.md#S01-20260717T033430-1.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: s01_s02_huge_blob.py:143-146 still verdicts on whole-server RSS growth; no three-size record in the task. Changes: none. Would settle it: the three-size measurement (ci, dev, full) and write-path share.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 12–20 h + stand time.
Assessment: size S -> M, estimate 12–20 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Run a matched three-size matrix with a direct streaming-publication control and use it to calibrate the write-path verdict.
Finding: S01 mixes insert and merge at 8 GiB. A sampler waiting 2 s per pass can miss the entire 512 MiB run.
Remaining work: Keep AC1's comparable end-to-end RSS series, with repeated fresh runs on one binary and fixed row width, block/read settings, topology and multipart policy. Record the actual largest published payload, classify same-node deltas with coverage checks, and mark INSERT and merge windows separately. Use lightweight process sampling with confirmed in-window endpoints and bounded trace capture.
Links: CAS-96's bounded capture is reusable. CAS-218 shares S01 phase marking and sampler work, with a separate scratch verdict. Keep the matrix and harness change outside product stabilization. The old #2233 comparison is historical.
Owner questions: 1. For AC2, is phase-scoped allocation sample/byte share sufficient with a separately measured direct peak, or is exact live-byte attribution at peak required? The latter adds instrumentation work.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-100
---
<!-- COMMENTS:END -->
