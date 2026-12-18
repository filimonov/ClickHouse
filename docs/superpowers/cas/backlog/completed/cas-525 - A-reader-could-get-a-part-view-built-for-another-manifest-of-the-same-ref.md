---
id: CAS-525
title: A reader could get a part view built for another manifest of the same ref
status: Done
assignee: []
created_date: '2026-11-23 03:17'
updated_date: '2026-11-24 20:18'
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

## Comments

<!-- COMMENTS:BEGIN -->
author: study-20261123
created: 2026-11-23 03:58
---
Reachability study 2026-11-23 (tmp/intents/c525/STUDY.md): NOT reachable from ordinary statements. The only repoint primitive is repointRef (Parts/PartFolderAccess.cpp:745), called only from publishStaging (ContentAddressedTransaction.cpp:594) when a transaction writes or unlinks a file in an already committed part: reached by experimental BEGIN TRANSACTION (txn_version.txt), by recovery of a missing checksums.txt / columns.txt (CHECK TABLE), and by ATTACH of a detached part (which no query reads). TTL, comments, RENAME COLUMN, mutations, lightweight DELETE and OPTIMIZE all produce new part names. Secondary path: drop and re-create of the same part name (a re-fetch) with the reader mid-build across both. The manifests of one ref differ only in metadata files stored inline; data, mark and index blobs are carried forward unchanged, so a mismatched reader sees one consistent older file list and reads identical .bin / .mrk blobs: no wrong-rows path found. The stale view is not retained for later readers (the cache hit compares manifest ids and rebuilds). Worst outcome: a stale-but-consistent file list for the few queries that joined one build; in the drop-and-recreate variant possibly a typed exception. antalya-26.6 has the same ref-only single-flight (up/antalya-26.6 at dfd54edc79e, PartFolderAccess.cpp:248). Freeze criteria: not met (not severe, not broad): no 26.6 port. Fixed on 26.8 by d6f875f5ffe.
---

author: Claude
created: 2026-11-24 20:18
---
Delivered in PR 2941, merged into antalya-26.8 on 2026-11-24 as 5d403850d26 (commit 7ce535b2bc3 'Load a cold part view under each query's own memory limit'). The in-flight identity of a cold view build includes the resolved manifest id, so builds coalesce per ref and manifest and never across manifests. The reachability study of 2026-11-23 stays: not reachable from ordinary statements.
---
<!-- COMMENTS:END -->
