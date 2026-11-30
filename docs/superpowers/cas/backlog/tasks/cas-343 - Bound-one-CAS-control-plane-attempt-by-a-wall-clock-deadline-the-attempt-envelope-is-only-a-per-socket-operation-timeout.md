---
id: CAS-343
title: 'Bound CAS control-plane attempts, including conditional multipart completion, by a wall-clock deadline'
status: To Do
assignee: []
created_date: '2026-10-02 05:58'
updated_date: '2026-11-27 00:30'
labels:
  - 'user-impact:high'
  - 'area:mounts'
  - 'area:requests'
  - 'risk:high'
  - 'confidence:solid'
  - 'needs:repro'
  - 'origin:review'
  - 'origin:noclock-audit'
  - 'impact:data-loss'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'complexity:large'
  - 'difficulty:high'
  - 'estimate:2w'
  - 'ga-20261122:unproven'
  - 'ga-gate:G1'
milestone: m-8
dependencies: []
priority: high
type: bug
ordinal: 436000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** One CAS control request can run longer than the time reserved for it. A stalled request can delay an operation and may outlive the server's authority to write.

**Example.** A response that sends one byte every 4 s can keep a request alive without a whole-attempt deadline. This is a code-reading scenario, not a reproduced data-loss incident.

**Goal.** Bound each control-plane attempt across all of its transport phases, including the create, parts and conditional completion of a multipart upload on an ETag store. Establish separately what the bound guarantees about client return, the last send, and late application by the store.

**Details.**
- Lease arithmetic reserves two envelopes plus the margin before admitting a write. An envelope is `cas_attempt_timeout_ms + 2 × connect cap`, 7 s by default. The intent is to leave no request in flight when authority ends.
- `PocoHTTPClient` turns the request timeout into socket send and receive timeouts. Each `recv` or `send` restarts the relevant operation timeout (`SocketImpl::receiveBytes`, `sendBytes`). The reviewed `PocoHTTPClient`, AWS SDK path, `S3::Client`, CAS backend, and CAS request engine had no whole-attempt deadline. `CasOperation::fits` checks before issuing an attempt, not during it.
- Code review at `e1c38ca7478` found these worst cases; nothing was run: one stalled phase takes 7 s and fits the envelope; phases near their timeouts can take 12 s for a `GET` with a stalled body or 17 s or more for a `PUT` with `Expect: 100-continue`; a trickle of one byte every 4 s is unbounded.
- One attempt can issue up to 11 requests through `307` redirects (`s3_max_redirects`) or the `S3::Client::doRequest` loop. It can also re-sign for a region, probe `HeadBucket`, or reconnect after a failed first write. Client-side `s3_max_get_rps` and `s3_max_put_rps` throttlers are off by default but unbounded. Signing credentials from STS, web identity, or a GCP OAuth token are also outside the envelope.
- A conditional write can remain in flight after its lease deadline and after another observer may fence the slot. The simple stalls stay within the reserve plus the observer's margin by a small amount; the trickle, redirects, throttler, and credentials do not. A late store application and data loss remain unproven.
- The proposed design sets one absolute deadline in the CAS backend around the call (`now + envelope`). `PocoHTTPClient` checks it at each request start. `Poco::Net::HTTPSession` clamps connect, send, and receive timeouts to the time left and throws when time expires. The session travels with the response, covering the body read. Shared code in `base/poco` and `src/IO/S3` needs an ownership decision.
- Request retry policy now uses per-request `request_window_ms`, rather than a frozen 90 s policy deadline. A window limits starting further attempts; it does not by itself bound an in-flight attempt. Catalog updates have a 100-decision or submission cap and read before retry.
- Blob upload cancellation is now checked during uploads for query and background stops. This does not establish a deadline for every in-flight control-plane request. The 2026-11-27 note describes the older observed behavior and must be read in that scope.
- Pre-existing finding from `docs/superpowers/specs/2026-10-02-cas-mount-lease-settings-ux-notes.md`, open question 2. Study: `tmp/issue-2431/ux/q2-request-deadline.md` has the phase table with files, functions, and lines.

- From CAS-486 (merged 2026-11-30):
  - The mount fence admits a request when its attempt envelope (`attempt_timeout_ms` + two connect caps, 7 s by default) plus the safety margin fits before the lease deadline. The lease handover argument assumes an admitted request ends inside that envelope. The transport does not enforce it.
  - Found by the codex review of the self-fence spec (`master/tmp/prbundle/wave2/review/sf-r1-codex.out`, findings 1 and 2), code at `802077e5c1a`.
  - Finding 1: `CA/Backend/CasObjectStorageBackend.cpp:814` forces single-part uploads only for generation-token stores (`:810-814`; on 2026-11-21 about `:815-822`, `:817`). On ETag stores a mutable object above the multipart threshold (the ref catalog) is written by `WriteBufferFromS3` as create, parts and a conditional complete (`src/IO/WriteBufferFromS3.cpp:409`, `:203`, `:708`). None of these asks the fence again.
  - Finding 2: `src/IO/S3/PocoHTTPClient.cpp:557-744` follows redirects in a loop, and `src/IO/S3/Client.cpp:749` repeats a request for credentials, signing region and endpoint changes outside the SDK retry strategy. So `SingleAttemptRetryStrategy` does not make one call one request. Send and receive timeouts are per socket operation, not per transfer.
  - Effect today: a write admitted shortly before the lease deadline can send its final conditional request after the successor's reclaim. The observation threshold gives about 11 s of slack past the deadline.
  - Named damage: the R4 case of `master/tmp/prbundle/wave2/lease-inventory.md` (catalog Live -> Removing).
  - Not established: whether a real store produces redirects or a catalog above the multipart threshold in practice, and the size of the catalog object against `s3_min_upload_part_size`.
  - Multipart threshold: `conditionalWriteSettings` forces a single PUT only on generation-token stores, so a conditional write above `max_single_part_upload_size` (default 32 MiB) runs as create, parts, conditional complete with no fence check in between. CAS mutable objects are kilobytes, so this needs a misconfigured limit or a huge catalog.
  - Directions: an absolute deadline per backend call passed to the transport; forced single-part for every conditional CAS write (one line; fix for the multipart item alone); or a fence check before the multipart completion.
  - Deep study 2026-11-22 of CAS-486 (size M, 1-2 d + 2-4 h within this task, risk high, certainty high): pass one absolute control-attempt deadline from pre-dispatch admission through `TransportAccess` and the S3 buffer and client to each physical request, including create, parts, completion and redirects. Recheck authority before the irreversible completion. Keep exact-key settlement and bounded cleanup. Prefer keeping supported ETag multipart with a deadline. The GCS force flag changes ETag capacity.
  - Owner questions from CAS-486: (1) keep deadline-aware ETag multipart, or qualify a separate single-PUT cap with explicit failure above it? (2) Require both a client return deadline and a last-send bound in the first patch, or deliver the last-send bound first?
  - Related: CAS-188 (region redirect re-sign) overlaps the region control. CAS-405.2 and CAS-405.6 concern logical request windows. CAS-341 concerns terminal stop propagation. Other tasks of GA item Н2: CAS-385, CAS-370, CAS-454, CAS-456, CAS-371. Full notes: `docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md`, section CAS-486.
  - CAS-486 had priority high, labels `impact:data-loss`, `needs:decision`, and GA gate G1 (unproven); the GA review needs an experiment: a proxy delays a sent request beyond the lease, a successor takes over, the request is released, then `cas-fsck` must show no `dangling`; plus an owner decision on whether store-side protection is needed.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A test with a scripted HTTP server that trickles a response: one control-plane attempt ends with a timeout within the envelope
- [ ] #2 A test for a PUT with Expect: 100-continue whose phases each stall just under their timeout: the attempt ends within the envelope
- [ ] #3 Redirects, the region re-sign, the doRequest loop and a credential fetch inside one attempt are bounded by the same deadline, or refused for the single-attempt client
- [ ] #4 A client-side throttler cannot delay a control-plane attempt past its deadline
- [ ] #5 No change for the ordinary S3 client when no deadline is set
- [ ] #6 A conditional multipart completion on an ETag store is bounded by the attempt deadline, or the write is forced single-part, with a named regression test
- [ ] #7 The fence or authority is rechecked before the irreversible multipart completion; exact-key settlement and bounded cleanup are kept
- [ ] #8 The size of the catalog object against `s3_min_upload_part_size` and whether a real store produces redirects are established or recorded as unknown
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
2026-10-02: the study behind this task is in `docs/superpowers/cas/2026-10-02-mount-lease-settings-studies.md` (section Q2, phase table with file, function and line per claim); the consequence for the write reserve and the settings is in `docs/superpowers/specs/2026-10-02-cas-mount-lease-settings-ux-notes.md` (Answers). A companion audit there (Q1) found that the second envelope of the write reserve is not needed for safety by itself but is today's only slack against an attempt that overruns its envelope: do not reduce the reserve before this task lands.

2026-10-08: deferred by the owner. The transport wall-clock deadline (series item 17b) is not being done now; `cas_request_deadline_ms` does not exist.

2026-10-12 noclock audit (docs/superpowers/cas/2026-10-12-late-request-audit/objects/transport.md): unbounded within one attempt today — trickling response, `100-continue` + slow body, conditional multipart writes (`FoldSeal`/`GcOutcomes` up to 256 MiB, ≤18 requests under one 16 s reserve), two redirect loops of up to 11 resends (`Client::doRequest`, Poco 307), reconnect-and-rewrite in `HTTPClientSession::write`; no `SO_LINGER{1,0}` or `TCP_USER_TIMEOUT` anywhere, so the kernel sends buffered bytes after abort. Design: `mount_fence.deadline_boot_ms` already exists; hook via `IHTTPSessionDataHooks::atStart` (check before every send, clamp timeout, linger+user-timeout at the boundary), combined hook because `PooledConnection::sendRequest` overwrites hooks; ~170 lines in `src/`, nothing in `base/poco`. Counter `CASTransportSendAfterDeadline` first, then abort. Would let us drop `E` as the reserve unit and both `validateCasRequestBudget` inequalities (keep `P + M < L`); writes until ~27 s instead of 14 s. Open: thread-local scope misses parallel `publish`/`stream`; clamped timeout vs `SSL_write`; Linux-only `TCP_USER_TIMEOUT`.

2026-11-13: re-found independently by the codex review of the self-fence spec (master/tmp/prbundle/wave2/review/sf-r1-codex.out, findings 1-2); see CAS-486 for one case not listed here: a conditional write that goes multipart on an ETag store (`CasObjectStorageBackend.cpp:810-814` forces single-part only for generation-token stores). The self-fence design (docs/superpowers/specs/2026-11-13-cas-mount-self-fence-short-wait-design.md) no longer depends on the envelope: its marker is certified by an observed zero of in-flight mount-plane mutations.

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 makes this task also the owner of stop latency during a stall. A query's stop and a background owner's stop are checked only between attempts; an attempt in flight is never interrupted, and there is no bound on how long a call takes to return after a stop (`docs/en/antalya/cas/operations/troubleshooting.md#stopping-cas-work`). The 26.6 s from `KILL QUERY` to the end of a stalled query (CAS-524 measurement) is the length of one such attempt.

Merged from CAS-486 (2026-11-30):

2026-11-13: CAS-486 was a DUPLICATE in substance of CAS-343 (per-attempt wall-clock deadline; redirects, client-internal repeats, trickling responses, throttler, credential fetch: High, open since 2026-10-02) and CAS-188 (region redirect re-sign). The controller filed it without searching the backlog first. The only new item there is the multipart case described under Details. The fix for that item alone is to force single-part for every conditional CAS write (one line). CAS-486 was to close once the multipart item moved under CAS-343.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep finds no cas_request_deadline_ms and no SendAfterDeadline counter in src; task notes record the owner deferred the transport deadline 2026-10-08 and the 2026-10-12 audit found the attempt unbounded. Changes: impact:data-loss.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M -> L (label updated). Estimate: 7–10 d.
Assessment: size M -> L, estimate 7–10 d (bucket 2w), complexity high, risk high, certainty high.
Recommendation: needs owner decision: Reopen the deferred transport work with separate acceptance criteria for client return time, last send, and late application by the store.
Finding: Socket timeouts do not bound the CAS attempt. DNS retries, redirects, credentials and ETag multipart share no deadline.
Remaining work: Pass one absolute monotonic deadline per control attempt through the actual backend/SDK dispatch and response session. Clamp it to the applicable outer policy/authority budget in a consistent clock domain. Check before every physical resend and after prerequisites consume time. Use remaining budget for connect, TLS, send/receive and full metadata body consumption.
Links: Merge CAS-486's multipart case into this task and share the region control with CAS-188. This is a prerequisite for reconsidering a smaller reserve, alongside the late-application proof.
Owner questions: 1. Should the next increment guarantee both timely return and a last-send bound, or ship last-send enforcement first and track cancellable prerequisite waits separately? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-343
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н2, gate G1: no silent wrong result or data loss).
What a user meets: A request already sent can be applied by the store after the lease is lost and a successor has taken over (catalog on `DROP`, `_files/`, the access probe, exact deletes).
Trigger and evidence: Mechanism found by reading the code; data loss was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: Bounds one control-plane attempt by a wall-clock deadline. Other tasks of the item: CAS-486, CAS-385, CAS-370, CAS-454, CAS-456, CAS-371.
Needs: An experiment: a proxy delays a sent request beyond the lease, a successor takes over, the request is released, then `cas-fsck` must show no `dangling`. Owner decision: whether store-side protection is needed.
---
<!-- COMMENTS:END -->
