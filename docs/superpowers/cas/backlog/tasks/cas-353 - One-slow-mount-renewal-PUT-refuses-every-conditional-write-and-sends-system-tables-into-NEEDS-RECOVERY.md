---
id: CAS-353
title: Clarify lease write refusals after slow renewals
status: To Do
assignee: []
created_date: '2026-10-08 20:51'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:low'
  - 'area:lease'
  - 'area:ux'
  - 'confidence:solid'
  - 'origin:ci'
  - 'theme:ci-stabilization'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:medium'
  - 'risk:low'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
  - 'stab-20261201:skipped'
dependencies: []
priority: medium
type: bug
ordinal: 447000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A delayed lease renewal can refuse writes and report a misleading deadline. The current default has more slack than the original incident.

**Example.** The 2026-10-08 run rejected `CREATE TABLE` with `gave up at the lease deadline after zero attempt(s)` while lease time remained.

**Goal.** Verify the short-stall guarantee and make the refusal explain the write reserve.

**Details.**
- With the historical defaults (TTL 30 s, period 10 s, write reserve 2 x 7 s + 2 s), the slack between a due renewal and the write cutoff is 4 s.
  On PR #2513 (asan cas-s3 2/2, 2026-10-08 18:54:57) all S3 traffic on the server stalled for about 6.5 s.
  The renewer was blocked in `WriteBufferFromS3::finalizeImpl` for 7 consecutive `trace_log` samples (18:54:57.29 to 18:55:03.27).
  Conditional writes were refused from 18:55:00.76 to 18:55:03.5: test `CREATE TABLE` (`03595_parallel_replicas_join_remote`) failed with "gave up at the lease deadline after zero attempt(s)" (Code 210, 18:55:02.168), a `DROP` was deferred (18:55:02.348), and two system-log ref tables went to `NEEDS RECOVERY` (18:55:01.047, 18:55:01.050).
  The same class shows on #2512 1/2 at 18:03:04.185 (`CasWriteRetryLater`, no PR 4 code).
  The message says "lease deadline" while about 14 s of lease remain, which misleads the reader.

- Evidence for the deferred series items 17b/18 (admission by request deadline): with TTL 30 s, period 10 s and a 16 s reserve the slack is 4 s; the renewal itself was blocked 6 s in `WriteBufferFromS3::finalizeImpl` -> `TaskTracker::waitAll` (S3 stall), no observer frame; same refusal on #2512 which lacks PR 4.

- Options: widen the slack (renew earlier, or reserve one envelope for the renewal's own lane), or change the message to name the write reserve rather than the deadline.
  Related: docs/superpowers/specs/2026-10-02-cas-mount-lease-settings-ux-notes.md, #2431.

- Evidence: tmp/lease-series/rca/ci-rca-2513-2510.md (Item 1); PR https://github.com/Altinity/ClickHouse/pull/2513 and https://github.com/Altinity/ClickHouse/pull/2512.

- Update 2026-11-21: The default mount lease TTL is now 40 s (feb86da1f4a, ContentAddressedSettings.cpp:80), so the defaults leave about 14 s between a due renewal and the write cutoff instead of the 4 s described above; a single stalled renewal PUT shorter than the 10 s period no longer refuses writes under defaults.
  The message remains; mount-time logging and documentation are present (`CasRequestBudget.cpp:102-110`, `mounts-and-leases.md`).
  Verify the short-stall guarantee (AC#1).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Writes are not refused by a single renewal PUT that takes less than the renewal period
- [ ] #2 The reserve/slack relation is printed at mount (series PR 9b) and documented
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
2026-11-30 review: The older note that renewal has no request window predates the per-request window change. Verify the current renewal path before relying on that claim. The mount log reports `write_reserve_ms` and `renewal_slack_ms` in `Backend/CasRequestBudget.cpp:102-110`.

2026-11-11 defaults review: reproduced on the stand: every PUT delayed 6 s for 60 s gives 58 INSERT errors from 16 s at 30/10 (`def_slowput6`) and none at 120/40 or 120/10 (`l120_slowput6`, `rec_slowput6`); a 3 s delay gives none at 30/10. The 4 s slack is the cause; a 120 s lease with a 10 s renew period makes the slack 94 s. Report: docs/superpowers/reports/2026-11-11-cas-defaults-review.md on branch cas-297-defaults-review (worktree ~/workspace/ClickHouse/cas-297-defaults); run data master/tmp/cas297/runs; binary PR 2805 @41d4a78eeb9.

2026-11-13: PR https://github.com/Altinity/ClickHouse/pull/2831 (branch head a3967637843, draft, not merged). Commits b528b234dca "Default the CAS mount lease to 120 s" and 9dbc97f3e19 "Print the write reserve and the renewal slack at mount" cover: #1 with 120 s lease and 10 s renew period the slack between a due renewal and the write cutoff is 94 s, so a renewal `PUT` shorter than that does not refuse writes; #2 `write_reserve_ms` and `renewal_slack_ms` are in the mount request budget log line, documented in `mounts-and-leases.md`. Still open: #1 for a renewal `PUT` slower than 94 s, because background renewal retries with `Retry::untilDefinitive` and no request window bounds it (no owner named). The 120 s default is under an open decision (CAS-480): CI of the head shows a restart after a hard kill waits about 131 s (36.5 s at 30 s), and a mixed-build pool needs the lease pinned to 30 s (CAS-475). The default may be reverted or pinned in tests, which would restore the 4 s slack. CI run https://github.com/Altinity/ClickHouse/actions/runs/43379266824. Evidence on the head tree: `CAS*` gtests 3052 passed (release) and 3056 (ASan), 59 of 59 `*_cas_*` stateless tests.

2026-11-17: Merged 2026-11-17 as 0aa837e942e into antalya-26.8 (https://github.com/Altinity/ClickHouse/pull/2831). Partly delivered; the task stays open. `9dbc97f3e19` prints the reserve and the slack at mount. With the 40 s default (`feb86da1f4a`) a renewal PUT shorter than 14 s does not refuse writes (4 s at 30 s). A renewal PUT slower than that is still unbounded by a request window.

2026-11-17: The default mount lease is 40 s since PR 2831 (https://github.com/Altinity/ClickHouse/pull/2831, merged as 0aa837e942e) commit feb86da1f4a (30 s -> 120 s -> 40 s). Earlier notes that name 120 s no longer describe the default. At 40 s a restart after a kill waits about 47 s and the write window in a store outage is 14 s.

2026-12-01, stabilization batch 1: not taken as a small fix. Criterion 2 is already done; criterion 1 is a verification, not an edit; a wording change touches five test assertions and runbooks and needs the owner's text. Evidence: tmp/stab/batch-01/DOSSIER.md.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: AC2: `Backend/CasRequestBudget.cpp:102-110` logs `write_reserve_ms` and `renewal_slack_ms` at mount; documented in `docs/en/antalya/cas/architecture/mounts-and-leases.md:213`. Defaults 40 s / 10 s (`ContentAddressedSettings.cpp:81-82`) give 14 s slack. Left: Message still says "gave up at the lease deadline" (`CasRequests.cpp:759`, `CasRefCatalog.cpp:259`); no test that a sub-period renewal stall refuses nothing (AC1); a renewal slower than the slack is unbounded. Priority high -> medium: the main defect is fixed or has a workaround.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (4cbc68ece4ed). Covered for plain object writes, not for ref log appends. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`. The task stays open for the part named in the note above.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: cas-pr1 commit feb86da1f4a 'Default the CAS mount lease to 40 s'; ContentAddressedSettings.cpp:80-81,:94 now ttl 40000, period 10000, margin 2000, so the default slack is about 14 s, not 4 s; grep for a printed write-reserve line at mount finds none. Changes: description: Update paragraph appended. Pointers stale: TTL 30 s and 4 s slack in the description (default is now 40 s). Would settle it: whether the 'lease deadline' refusal message was reworded and whether the reserve/slack relation is printed at mount (AC#2) on current code.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: M -> S (label updated). Estimate: 5–8 h + CI.
Assessment: size M -> S, estimate 5–8 h (bucket 1d), complexity medium, risk medium -> low, certainty high.
Recommendation: rewrite the task: Count the mount log and docs as delivered on 26.8, verify the nominal short-stall guarantee, and scope the error text and any 26.6 port explicitly.
Finding: Mount reserve/slack log and docs shipped. Lease refusal wording and a current 40/10 short-stall regression remain open.
Remaining work: Use wording such as “insufficient lease time for the write or its settlement” for `Deadline/Lease` without changing the retryable error type, policy-deadline wording, or reported sent status. If distinct expiry telemetry is required, carry a typed reason from admission and the lease-bound checks instead of inferring it from the attempt count.
Links: CAS-405.3 and CAS-480 delivered the 40/10 default choice. CAS-405.2 owns bounded waiting, CAS-343 owns the attempt landing argument before any reserve reduction, and CAS-407 covers renewal plumbing. Message/test updates fit one stabilization commit.
Owner questions: 1. Is AC1 limited to a timely, successfully confirmed sub-period renewal under 26.8 defaults, or should it cover scheduler lateness and ambiguous outcomes via CAS-405.2? 2. Should 26.6 receive diagnostics alone, or also a reviewed default change?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-353
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: None needed.
Consequences: A delayed lease renewal surfaces as a generic error; the task changes diagnostics and possibly a default.
Exposure: Store stalls.
Fix: Message and test change; a 26.6 default change needs its own release decision.
Effect on this task: The 26.6 diagnostics and default change are dropped; the task continues for 26.8.
---
<!-- COMMENTS:END -->
