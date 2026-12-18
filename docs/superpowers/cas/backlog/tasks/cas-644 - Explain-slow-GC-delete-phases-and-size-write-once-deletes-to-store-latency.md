---
id: CAS-644
title: Explain slow GC delete phases and size write-once deletes to store latency
status: To Do
assignee: []
created_date: '2026-12-18 20:14'
labels:
  - 'area:gc'
  - 'impact:operability'
  - 'complexity:medium'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'origin:soak'
dependencies: []
priority: low
type: research
ordinal: 747000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
On a pool of about 1000 blobs one GC round spent 31.8 s in `DeleteScheduledBlobs`, 6.7 s in `DeleteRemovedPartManifests` and 10.5 s in `DeleteFoldedRefObjects` (older builds name them `pending_deletes`, `manifest_deletes`, `ref_object_cleanup`; `docs/en/antalya/cas/operations/migration.md:499-505`). Source: phase 1 soak of the regression suite, 2026-12-17, `tmp/intro/night/MONITORING-OBSERVATIONS.md` items 9, 11, 14, 20. The old binary `20a939d7b91f` shows the same, so it predates the introspection series. Scenario S11 fails "GC round duration bounded" (36-38 s against 30 s) on both builds. Whether the time is store latency or waiting inside GC is unknown.

Request sizes, at `antalya-26.8` `8d82ccf86e4c` (`Gc/` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/`):
- Blob-body deletes (`DeleteScheduledBlobs`) adapt their request size to answer time since PR 3076 (`BlobChunkSize`, `Gc/CasGc.h:519`). The slowest phase above is this one.
- Write-once deletes use a fixed size, `bulkDeleteChunkKeys` = min(`gc_bulk_delete_chunk_keys`, default 1000, store limit) (`Gc/CasGc.cpp:658-663`): namespace janitor (`:518-523`), deletion intents (`:967-972`), manifests of removed parts (`:2285-2286`), folded ref objects (`:5758-5759`).
- On the blind round 6 stand GC kept sending 1000-key deletes that timed out at 5 s, 13,135 times on one server; rounds still ended `Ok` (`tmp/obs-eval/blind6/score/FINDINGS.md` item 2, G19). That stand's fault proxy was its bottleneck, so this is not confirmed on a real store.

Related: CAS-501 and CAS-29.10 (round time on large pools), CAS-643 (gauge of the slowest GC phase), CAS-639 (alerts).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 For each of the three phases, time is split into store request time and wait time on a named stand run (trace_log or per-phase counters)
- [ ] #2 If the store is the cause: write-once delete requests adapt their size to store latency as blob deletes do, shown by an A/B on the same stand
- [ ] #3 If waiting is the cause: the wait is named in code and a task is filed for it
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
