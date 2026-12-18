---
id: CAS-486
title: "Bound CAS transport attempts through their final request"
status: Done
assignee: []
created_date: '2026-11-13 22:02'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:medium'
  - 'area:lease'
  - 'area:backend'
  - 'origin:review'
  - 'impact:data-loss'
  - 'needs:decision'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:duplicate'
  - 'deep-20261122:merge'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:2-3d'
  - 'ga-20261122:unproven'
  - 'ga-gate:G1'
dependencies: []
priority: high
ordinal: 591000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A CAS request can continue beyond the time used to admit it under a mount lease.

**Example.** A conditional multipart completion can arrive after a successor reclaims the lease.

**Goal.** Bound every admitted request or otherwise protect its final conditional write.

**Details.**
- The mount fence admits a request when its attempt envelope (`attempt_timeout_ms` + two connect caps, 7 s by default) plus the safety margin fits before the lease deadline, and the lease handover argument assumes an admitted request ends inside that envelope.
- The transport does not enforce it. Found by the codex review of the self-fence spec (master/tmp/prbundle/wave2/review/sf-r1-codex.out, findings 1 and 2), code at 802077e5c1a: (1) `CA/Backend/CasObjectStorageBackend.cpp:814` forces single-part uploads only for generation-token stores; on ETag stores a mutable object above the multipart threshold (the ref catalog) is written by `WriteBufferFromS3` as create, parts and a conditional complete (`src/IO/WriteBufferFromS3.cpp:409`, `:203`, `:708`), none of which asks the fence again; (2) `src/IO/S3/PocoHTTPClient.cpp:557-744` follows redirects in a loop and `src/IO/S3/Client.cpp:749` repeats a request for credentials, signing region and endpoint changes outside the SDK retry strategy, so `SingleAttemptRetryStrategy` does not make one call one request; send and receive timeouts are per socket operation, not per transfer. Effect today: a write admitted shortly before the lease deadline can send its final conditional request after the successor's reclaim (the observation threshold gives about 11 s of slack past the deadline).
- The R4 case of tmp/prbundle/wave2/lease-inventory.md (catalog Live -> Removing) is the named damage.
- Not established: whether a real store produces redirects or a catalog above the multipart threshold in practice; the size of the catalog object against `s3_min_upload_part_size`.
- Directions: an absolute deadline per backend call passed to the transport; forced single-part for every conditional CAS write; or a fence check before the multipart completion.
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
2026-11-30: closed as a duplicate of CAS-343; all details moved there.

2026-11-13: DUPLICATE in substance of CAS-343 (per-attempt wall-clock deadline; redirects, client-internal repeats, trickling responses, throttler, credential fetch: High, open since 2026-10-02) and CAS-188 (region redirect re-sign). The controller filed this without searching the backlog first. The only new item here is the multipart case: `conditionalWriteSettings` forces a single PUT only on generation-token stores (`CA/Backend/CasObjectStorageBackend.cpp:810-814`), so on an ETag store a conditional write above `max_single_part_upload_size` (default 32 MiB; CAS mutable objects are kilobytes, so this needs a misconfigured limit or a huge catalog) runs as create, parts, conditional complete without a fence check in between. Fix for that item alone: force single-part for every conditional CAS write (one line). Close this task when the multipart item is moved under CAS-343.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Backend/CasObjectStorageBackend.cpp:~815-822 conditionalWriteSettings forces s3_force_single_part_upload only when native_token_type == Dialect::Generation, so ETag-store conditional writes can still go multipart past the fence; no per-call absolute deadline added. Changes: impact:data-loss; label needs:decision. Pointers stale: CasObjectStorageBackend.cpp:814 (now ~:817). Owner question: Which direction: absolute per-call deadline in the transport, forced single-part for every conditional CAS write, or a fence check before multipart completion?
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> duplicate (high), CHANGED: CAS-343 owns the same attempt deadline and already cites the multipart case. Carry the multipart and catalog checks into its acceptance criteria.
Size: unset -> M (label updated). Estimate: 1–2 d + 2–4 h within CAS-343.
Assessment: size M, estimate 1–2 d (bucket 2-3d), complexity high, risk high, certainty high.
Recommendation: merge into CAS-343: Give conditional multipart and its settlement a named regression in the transport deadline work. (merge target: CAS-343; no status or dependency changed, the merge is for the owner)
Finding: CAS-343 owns the deadline. Multipart still needs a regression, and the GCS force flag changes ETag capacity.
Remaining work: In CAS-343, pass one absolute control-attempt deadline from pre-dispatch admission through `TransportAccess` and the S3 buffer/client to each physical request, including create, parts, completion and redirects. Recheck authority before the irreversible completion and preserve exact-key settlement and bounded cleanup. Prefer keeping supported ETag multipart with a deadline.
Links: CAS-343 unifies the fix and CAS-188 overlaps its region control. CAS-405.2/405.6 concern logical request windows, and CAS-341 concerns terminal stop propagation.
Owner questions: 1. Under CAS-343, keep deadline-aware ETag multipart or qualify a separate single-PUT cap with explicit failure above it? 2. Require both a client return deadline and a last-send bound in the first patch, or deliver the last-send bound first?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-486
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н2, gate G1: no silent wrong result or data loss).
What a user meets: A request already sent can be applied by the store after the lease is lost and a successor has taken over (catalog on `DROP`, `_files/`, the access probe, exact deletes).
Trigger and evidence: Mechanism found by reading the code; data loss was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: The attempt envelope is not an end-to-end transport deadline (multipart on ETag stores, redirects). Other tasks of the item: CAS-343, CAS-385, CAS-370, CAS-454, CAS-456, CAS-371.
Needs: An experiment: a proxy delays a sent request beyond the lease, a successor takes over, the request is released, then `cas-fsck` must show no `dangling`. Owner decision: whether store-side protection is needed.
---
<!-- COMMENTS:END -->
