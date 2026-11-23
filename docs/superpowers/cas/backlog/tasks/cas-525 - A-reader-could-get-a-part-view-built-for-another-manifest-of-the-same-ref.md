---
id: CAS-525
title: A reader could get a part view built for another manifest of the same ref
status: To Do
assignee: []
created_date: '2026-11-23 03:17'
labels:
  - bug
  - cas
dependencies: []
ordinal: 630000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Found by code review on 2026-11-23, not observed live. The single-flight map of in-flight cold part-folder view builds (Parts/PartFolderAccess.cpp) was keyed by namespace + ref only, while each reader arrives with its own resolved manifest id. A reader that resolved a NEWER manifest (after the ref was repointed) could join an in-flight build started by a reader that resolved the OLDER one and receive the older manifest's file list; nothing downstream compares the returned view's manifest with the caller's resolve on the SELECT path (the rewrite path in ContentAddressedTransaction.cpp does compare). Present since the single-flight was introduced (cherry-pick c770be91e83), i.e. before the stabilization work; a follower take-over added on 2026-11-23 widened the window. FIXED on the working branch by d6f875f5ffe (the in-flight identity includes the manifest id; retained-view lookup shared with the retry loop). The view cache (hits are checked against the manifest id) and the decode cache (keyed by manifest id) do not have the defect. Not verified: whether GC still guarantees the replaced manifest's bodies for such a reader; how often a ref is repointed in practice (which statements repoint). Left open for: a reachability statement and, if reachable from ordinary statements, a note for the 26.6 line (the fix is small).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
