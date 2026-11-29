---
id: CAS-537
title: Capture evidence that GC keeps up in soak runs
status: To Do
assignee: []
created_date: '2026-11-24 15:39'
labels:
  - 'user-impact:none'
dependencies: []
ordinal: 642000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Capture request logs and measurable evidence in soak and S3 runs.

**Why.** Without these records, a run cannot reliably show whether garbage collection keeps up.

**Goal.** Preserve the logs, measure their cost, and record the evidence needed for a cleanup verdict.

**Details.** The following requests and observations date from 2026-11-24. The current workspace already enables the read setting in `utils/ca-soak/configs/profiling.xml:24`; verify the stand configuration and remaining items separately.

Owner 2026-11-24: enable read logging for our soaks. Setting enable_blob_storage_log_for_read_operations (default off; needs enable_blob_storage_log): logs every GetObject of ReadBufferFromS3; CAS reads go through readObject with the common read settings, so set it in the default profile (utils/ca-soak/configs/profiling.xml). HEAD and LIST are never logged. Not verified: that the background GC thread takes the profile value.
To do:
- (1) the setting in the soak profile and in the S3 measurement stands;
- (2) dump system.blob_storage_log and system.cas_log into the run directory before teardown; the S3 stands trimmed cas_log partitions and dumped neither, so the 2026-11-24 phase study had no per-request observation;
- (3) measure the size of blob_storage_log with reads over 2 h; the 12 h profile may need ten-minute partitions and the janitor, as cas_log has;
- (4) the harness's summary field 'objects deleted' reads 0 while phases delete: take it from phase rows;
- (5) witnesses still missing for a 'keeps up' verdict: unapplied ref backlog against successful appends on both writers, at least two consecutive complete folds with body deletions inside the load, a named eligible body confirmed absent;
- (6) cas-fsck at the end of the drain stopped in 'walking refs' after 893.6 s on both S3 stands (most likely the stand's --timeout 900): give it a longer deadline or run --partial and record the exit status;
- (7) run stands one at a time or on separate hosts: two parallel stands share latency.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
