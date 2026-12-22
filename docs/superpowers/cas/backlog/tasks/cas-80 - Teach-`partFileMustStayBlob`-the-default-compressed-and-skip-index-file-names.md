---
id: CAS-80
title: Route common index and mark files directly to blobs
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-22 12:13'
labels:
  - 'user-impact:medium'
  - 'area:write-path'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:medium'
  - 'estimate:1d'
  - 'ga-20261122:unproven'
  - 'ga-gate:G6'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedTransaction.cpp
  - docs/superpowers/cas/2031-triage.md#cas-014
priority: low
type: bug
ordinal: 105000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Some common index and mark files first take the inline buffer path.

**Example.** A large `primary.cidx` can use extra memory and a scratch write before spilling to a blob.

**Goal.** Route these known files directly to blobs and identify unknown names.

**Details.**
- `partFileMustStayBlob` (`R/ContentAddressedTransaction.cpp:67-75`) accepts `primary.idx`, `.bin`, `.mrk`/`.mrk2`/`.mrk3` and `.cmrk`/`.cmrk2`/`.cmrk3`.
  It misses `primary.cidx` (the default, `compress_primary_key = true`), `.mrk4`/`.cmrk4`, and skip-index `.idx`/`.idx2` files.
  Those go through `CaInlineWriteBuffer` and are buffered whole in memory before the 1 MiB spill cap applies: no single-large-file correctness or bloat defect, but avoidable memory and a double write for wide indexes.
  Unchanged since `c623713479f` on both branches.
  Fix: add the default names;
  log once when an unknown extension takes the buffered path.
  The size-based inline decision is the separate `CAS-16`.
- Provenance: BACKLOG/performance.md#part-file-suffix-allowlist-memory (2031-triage CAS-014);
  roadmap §3. Verified 2026-09-26 against 59494ebf366 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `primary.cidx`, `.mrk4`, `.cmrk4` and skip-index files are classified as blobs; a gtest lists every default MergeTree file name and its class
- [ ] #2 An unknown extension on the buffered path is logged once per name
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
First recorded: 2026-08-21 (693ed9cc5be, by 'part-file-suffix-allowlist-memory')

2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: ContentAddressedTransaction.cpp:73-87 partFileMustStayBlob still lacks primary.cidx, .mrk4/.cmrk4 and skip-index .idx/.idx2. Changes: none. Pointers stale: R/ContentAddressedTransaction.cpp:67-75 is now :73-87.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 6–8 h.
Assessment: size XS -> S, estimate 6–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Stream the missing primary, mark and standalone skip-index files through the existing CAS blob path, with routing and placement tests.
Finding: Blob routing misses compressed primary, Compact marks and skip indexes. A prefix-only fix misses hashed standalone indexes.
Remaining work: Match both primary names on basename, add both mark suffixes, and recognize standalone skip-index stems with the real prefix or hashed spelling plus `.idx`/`.idx2`. Retain the partition minmax, packed data and known eager-metadata cases. Use a three-way classification internally if needed to distinguish known inline candidates from unknown names.
Links: CAS-16 owns general size-based placement and read-cost measurement. CAS-257 owns aggregate-cap relief. No prerequisite to the narrow filename fix, which can land in one stabilization commit.
Owner questions: 1. Include `skp_idx.packed` in this change, or measure its inline/read tradeoff under CAS-16 first? 2. Should “once per name” mean once per mount with bounded tracking, or exactly once per process with a set that grows with distinct basenames?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-80
---

author: ga-review-20261122
created: 2026-11-22 10:34
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н4, gate G6: writes survive storage stalls).
What a user meets: Inline files are limited to 16 MiB per part (files up to 1 MiB are inlined; Compact marks and skip indexes go inline), so a large merge of a wide table may fail every time.
Trigger and evidence: Mechanism found by reading the code; the failure was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: Teaches `partFileMustStayBlob` the default compressed and skip-index file names. Other task of the item: CAS-257.
Needs: An experiment: count the inline bytes of the largest otel.demo parts; synthetic merge with 200 columns, 1e8 rows and skip indexes.
---

author: stabilization-20261122
created: 2026-11-22 12:49
---
Verified at 633c8b3bb1d (tmp/intents/stab/c80-part-file-routing/VERDICT.md): REAL BUT NOT REACHABLE IN ORDINARY USE. `partFileMustStayBlob` (ContentAddressedTransaction.cpp:73-87) does miss `primary.cidx`, `.mrk4` / `.cmrk4` and skip-index `.idx` / `.idx2`. But a single large file cannot fail a part: a file that misses the list is buffered and, above 1 MiB, spilled to a blob (ContentAddressedTransaction.cpp:1156-1197). Only the AGGREGATE cap of 16 MiB of inline files throws LIMIT_EXCEEDED (CasPartWriteTxn.cpp:59-60, 622-639), before any durable write; reaching it needs 16 or more inline files near 1 MiB each: at default settings the count gives about 7 MiB at most; reachable only with several text indexes, index packing disabled with 17 or more indexes, or many projections. Routing is a writer-side decision (readers switch on each manifest entry's stored placement), so the format is not involved. The actual cost of the gap: about one file of RAM plus a scratch write per standalone skip-index file. A 6-line routing fix exists but does not address the failure the task claims; the real fix for the aggregate cap is size-driven (CAS-16 / CAS-257).
---
<!-- COMMENTS:END -->
