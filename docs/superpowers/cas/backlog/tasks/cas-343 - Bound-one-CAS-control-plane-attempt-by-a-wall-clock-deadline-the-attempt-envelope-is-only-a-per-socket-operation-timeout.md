---
id: CAS-343
title: 'Bound CAS control-plane attempts by a wall-clock deadline'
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

**Goal.** Bound each control-plane attempt across all of its transport phases. Establish separately what the bound guarantees about client return, the last send, and late application by the store.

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
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A test with a scripted HTTP server that trickles a response: one control-plane attempt ends with a timeout within the envelope
- [ ] #2 A test for a PUT with Expect: 100-continue whose phases each stall just under their timeout: the attempt ends within the envelope
- [ ] #3 Redirects, the region re-sign, the doRequest loop and a credential fetch inside one attempt are bounded by the same deadline, or refused for the single-attempt client
- [ ] #4 A client-side throttler cannot delay a control-plane attempt past its deadline
- [ ] #5 No change for the ordinary S3 client when no deadline is set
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
