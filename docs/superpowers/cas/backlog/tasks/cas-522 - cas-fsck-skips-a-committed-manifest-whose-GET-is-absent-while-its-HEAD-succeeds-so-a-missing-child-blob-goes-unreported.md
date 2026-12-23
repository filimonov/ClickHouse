---
id: CAS-522
title: Report a manifest that cannot be read during fsck
status: Done
assignee: []
created_date: '2026-11-22 11:47'
updated_date: '2026-12-23 00:10'
labels:
  - 'user-impact:low'
  - bug
  - fsck
  - 'impact:data-safety'
  - 'ga-20261122:major'
dependencies: []
priority: low
ordinal: 627000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A check can report a clean pool even when it could not read a committed manifest. It then cannot check the blobs named by that manifest.

**Example.** `cas-fsck` receives an absent `GET` and a present `HEAD` for a manifest. It skips the manifest without recording `dangling` or `unchecked`.

**Goal.** Distinguish a stable missing manifest from an inconclusive concurrent garbage collection. Do not report a clean scan when named blobs were not checked.

**Details.**
- `SYSTEM CAS FSCK` uses the same code. At `a5dd1ab98da`, `Tools/CasFsck.cpp:1254-1257` continued without recording a finding; the blobs did not reach the head-checked set at `:1280`. The same branch remains at `Tools/CasFsck.cpp:1242-1268`.
- Review of the partial-scan fix, CAS-9, found this by code reading, not a run.
- It is not established which real store conditions produce this response for a committed manifest. Candidates were a restore-required body read, eventual consistency, or a body deleted between requests by concurrent GC. The last is benign and must stay quiet.
- The 2026-11-22 reachability study found no such schedule on a store meeting the bucket contract. A manifest is written before a ref names it and is only deleted. An inconsistent store or proxy might produce the response; see `tmp/intents/stab/c522-fsck-manifest-get-absent/SPEC.md` at `07c9aa85ee4`.
- Decide what the branch records: a hard finding for stable state, or the existing inconclusive outcome when concurrent GC explains it. Check the blobs or count them as not checked.
- Test a present-`HEAD`, absent-`GET` manifest naming a missing blob. The scan must not be clean.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-23, checked at 65159a3eefb0. Goal met. A manifest that is absent on `GET` but present on `HEAD` is read again, then its namespace counts as unchecked and the scan is not clean. Test: `CASFsck.ManifestThatStaysAbsentAtGetButPresentAtHeadLeavesItsNamespaceUnchecked`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: stabilization-20261122
created: 2026-11-22 12:23
---
Reachability established 2026-11-22 (spec in tmp/intents/stab/c522-fsck-manifest-get-absent/SPEC.md, citations at 07c9aa85ee4). The branch exists: the walk reads the manifest with GET (Tools/CasFsck.cpp:1230), sends a HEAD only when the GET misses (:1241), and '!head && manifestStillReferenced' skips a GET-absent / HEAD-present manifest with nothing recorded (:1254-1257). But NO protocol schedule reaches that state on a store that meets the bucket contract: a manifest is written once, before any ref names it, and is only ever deleted; a concurrent GC delete between the two requests leaves the GET present, and a delete before the GET makes the HEAD miss too. Only a store that breaks read-after-write, or a proxy answering 404 without a parsable body, produces it. So this is not a release blocker: it is an inconsistency (the server's manifest reader and GC treat a GET miss alone as missing, while fsck would call that pool clean). Proposed fix, about 10 lines, not implemented: send a GET miss through the existing ref re-resolve whatever HEAD answers and record 'dangling' if the ref still names the manifest. Priority lowered; blocker label replaced by major. Not observed anywhere.
---
<!-- COMMENTS:END -->
