---
id: CAS-337
title: >-
  Run per-key manifest and root/ref deletes (phases 15 and 17) on the GC I/O
  pool when the store has no batch delete
status: To Do
assignee: []
created_date: '2026-10-01 12:20'
updated_date: '2026-11-22 00:57'
labels:
  - gc
  - performance
  - 'area:gc'
  - 'complexity:medium'
  - 'risk:high'
  - 'confidence:solid'
  - 'impact:cost'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:2w'
dependencies: []
priority: high
type: enhancement
ordinal: 430000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Measured 2026-10-01 on the CAS-29.9 A/B stand (RustFS, support_batch_delete=false, tc netem 20 ms, 20k dropped parts; report docs/superpowers/reports/2026-10-01-cas-29-9-janitor-ab/README.md, raw tmp/gc-cuts-stand/value/m1-m4-*.json): the round after the DROP takes 1074 s on base and branch alike. fold_ref_intake is 287 s; the rest (~770 s) is 30 000 CASManifestDelete + 5 000 CASRootDelete issued one key per request, serially (DiskS3DeleteObjects 35 000 at ~22 ms each). At 0 ms the same round is 22 s. On S3 with batch delete the same work is 35 requests. The janitor (CAS-29.9) already runs its per-key jobs on the GC I/O pool up to gc_io_concurrency in flight with the same soft budget; phases 15 and 17 should use the same mechanism (NamespaceJanitor job window, stop flag, authority latch), so a no-batch store (GCS) pays RTT/16 instead of RTT per key. Keep the write-once cohort semantics (no per-key precondition) and the leak-and-advance rule.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Phase 15 and phase 17 per-key deletes run as jobs on the GC I/O pool, at most gc_io_concurrency in flight, under the round deadline
- [ ] #2 A/B on the no-batch 20 ms stand: the post-DROP round for 20k parts drops from ~1074 s to the fold_ref_intake cost plus 35k x 22 ms / 16 (about 350 s), batch-store numbers unchanged
- [ ] #3 Unit tests for the window, stop flag and authority latch on these two families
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
2026-10-05: draft PR #2483 adds `Gc::removeWriteOnceOnIoPool` (split write-once keys across the GC I/O pool, one `removeChunkWriteOnceOrOneByOne` per job, leak-only failures) for the namespace janitor. Phases 15 and 17 can reuse it; their per-cohort accounting and `authorityHolds` read are not covered by it.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 Gc/CasGc.cpp: Gc::removeWriteOnceOnIoPool exists (line 472, used by the janitor at 432); the per-cohort path near line 4384 still calls removeChunkWriteOnceOrOneByOne chunk by chunk (544-594), not on the I/O pool. Changes: area set to gc; size unset -> medium (M): reuse the janitor helper, plus cohort accounting, authorityHolds and A/B; risk set to high; confidence set to solid; impact:cost; type unset -> enhancement: faster existing delete phases. Size: M. Pointers stale: phase numbers 15 and 17 may have moved; helper is now Gc::removeWriteOnceOnIoPool, PR #2483 is merged. Would settle it: Confirm phases 15 and 17 are still the callers at CasGc.cpp:4384 after the phase renumbering, and the 20 ms no-batch A/B number after the change.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 4–6 d for dispatch.
Assessment: size M, estimate 4–6 d (bucket 2w), complexity high, risk high, certainty high.
Recommendation: schedule: Add bounded no-batch dispatch with unchanged cohort authority and failure visibility, and link hard deadline delivery to CAS-29.10.
Finding: Both no-batch cohorts still delete serially. The janitor queues a page and has no shared round deadline.
Remaining work: Add bounded singleton dispatch in `Gc/CasGc.cpp`, using the existing pool/callback/join pattern. Select the known singleton capability before dispatch and leave supported batch calls on the existing path. For a previously unknown capability keep the existing explicit unsupported-result contract, with no retries through another route on transport, authorization or ambiguous errors.
Links: CAS-29.9 supplies the janitor executor example. CAS-29.10 owns a shared deadline, CAS-29.8/CAS-447 own licence safeguards, CAS-29.6 owns ref cleanup enumeration and CAS-321.8 can host the benchmark. CAS-284 concerns conditional blob deletes.
Owner questions: 1. Can bounded no-batch dispatch ship before the shared deadline, or must the two ship together? 2. Should qualification and delivery cover both Antalya lines, or only 26.8 intent?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-337
---
<!-- COMMENTS:END -->
