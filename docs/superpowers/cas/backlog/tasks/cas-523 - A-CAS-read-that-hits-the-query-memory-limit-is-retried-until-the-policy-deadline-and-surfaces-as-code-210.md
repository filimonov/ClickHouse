---
id: CAS-523
title: Stop retrying memory-limit errors on remaining CAS reads
status: To Do
assignee: []
created_date: '2026-11-23 00:30'
updated_date: '2026-11-27 00:29'
labels:
  - 'user-impact:medium'
  - bug
  - cas
  - ga-blocker-candidate
dependencies: []
ordinal: 628000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Some CAS reads retry a query memory-limit error until the request window ends. The query can then receive a network error instead of the memory error.

**Example.** Namespace-file, mountpoint and ref-resolution reads can still retry `MEMORY_LIMIT_EXCEEDED` rather than return code `241` promptly.

**Goal.** Preserve the query memory error on these reads. Check the inner S3 retry loop on read-only mounts too.

**Details.**
- On 2026-11-23, CI at https://github.com/Altinity/ClickHouse/pull/2941, job `Stateless tests (arm_binary, cas s3 storage, parallel)`, ran `04023_rollup_totals_memory_limit`. With `max_memory_usage = 1000000`, it expected `MEMORY_LIMIT_EXCEEDED`.
- A cold manifest read raised `Code: 241 Query memory limit exceeded` in `ReadBufferFromS3`. The CAS engine reissued it 53 times until the old policy deadline and returned `Code: 210 ... CAS write could not be committed (read of cas/manifests/.../000001.zst: gave up at the policy deadline after 53 attempt(s)); retrying later (NETWORK_ERROR)`.
- PR 2941 fixed that observed cold-manifest case. The fixed policy deadline was replaced by a per-request window. Read give-ups no longer use the false write wording. `Backend/CasRequests.cpp` has an opt-in `OnMemoryLimit` mode; other reads still need review.
- `ReadBufferFromS3::processException` already refuses `CANNOT_ALLOCATE_MEMORY` and `S3_OBJECT_CHANGED_DURING_READ`, but not `241`. Shared-code changes should go upstream first; CAS-side classification can be fixed in CAS code.
- This was not shown to be caused by the stabilization series. Its only `ReadBufferFromS3.cpp` change was on the success path. A cold manifest cache made the observed case rare.
- The earlier review had not checked `QUERY_WAS_CANCELLED` or query `TIMEOUT_EXCEEDED`. PR 2970 addresses cancellation between retries; see the note below.
- CAS-341 overlaps the remaining retry classification and error reporting work; the read-only mount's inner retry needs explicit coverage.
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
2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 answers this task's "not checked" point: after a failed attempt a killed or timed-out query's retry is not sent, and the call ends with that attempt's own exception (`Backend/CasOwner.h`). Query-level `MEMORY_LIMIT_EXCEEDED` is not a stop and is still retried to the end of the request window on the namespace-file, mountpoint and ref-resolution reads.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: impl-20261123
created: 2026-11-23 02:03
---
Fixed by eb18c3d4048 (branch work/antalya-26.8/cas-blob-intents): the manifest GET of a cold CachedForLoad part-folder view build now propagates MEMORY_LIMIT_EXCEEDED (241) from an admitted attempt without re-issuing it, through an explicit default-off OnMemoryLimit read mode (not a Retry field, not the shared classifier). Writes, settlement reads, fsck, janitor and GC are unchanged. Still outside it: other reads keep retrying 241 until the request window ends, namely namespace-file and mountpoint reads through Pool/CasPlainObjects.cpp and the ref resolution before the view build; and a read give-up still says 'CAS write could not be committed'.
---

author: review-20261123
created: 2026-11-23 02:06
---
Code review of eb18c3d4048 (tmp/intents/codex/review-523.out), still open after that commit: on a READ-ONLY S3 mount the backend keeps the default S3 retry profile (openPoolView), so ReadBufferFromS3::processException retries MEMORY_LIMIT_EXCEEDED inside the read buffer and can issue more GETs before the CAS engine sees the exception; the CAS-side opt-in does not reach that inner loop (the in-memory backend tests bypass it). Needs either the read-only view's backend to use the same retry profile as a writable mount (check why it does not), or the upstream change (processException should refuse 241 as it refuses CANNOT_ALLOCATE_MEMORY).
---

author: review-20261123
created: 2026-11-23 03:20
---
Accepted limitation after d6f875f5ffe (review tmp/intents/codex/review-523-fix2.out): after a leader's memory-limit failure, a follower paused between missing the retained view and taking the in-flight mutex re-reads the manifest although a sibling has meanwhile rebuilt and retained the view: one extra manifest GET in a three-way race, not a wrong result. Closing it needs 'publish before retire' plus a re-check when a retry claims leadership.
---

author: Claude
created: 2026-11-24 20:18
---
Partly delivered in PR 2941, merged into antalya-26.8 on 2026-11-24 as 5d403850d26 (commit 7ce535b2bc3 'Load a cold part view under each query's own memory limit'; the earlier notes name it eb18c3d4048 and d6f875f5ffe before the series was rebuilt). The observed case is fixed: a cold manifest read that hits the query memory limit fails at once with 241, and a waiting query builds the view under its own limit. Commit c442bb925ae drops the false 'write' wording for read give-ups. Remains, as recorded above: namespace-file, mountpoint and ref-resolution reads still retry 241 to the window end, and a read-only mount keeps the S3 inner retry. Status unchanged until the owner decides whether those are in scope.
---
<!-- COMMENTS:END -->
