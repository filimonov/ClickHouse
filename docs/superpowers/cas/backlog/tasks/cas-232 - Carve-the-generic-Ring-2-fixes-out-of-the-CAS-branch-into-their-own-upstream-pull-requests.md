---
id: CAS-232
title: Reconcile shared fork fixes with upstream
status: To Do
assignee: []
created_date: '2026-07-12'
updated_date: '2026-12-22 12:13'
labels:
  - 'user-impact:none'
  - 'area:upstream'
  - 'complexity:large'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:review'
  - 'upstream:not-found'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:medium'
  - 'estimate:more'
milestone: m-5
dependencies: []
references:
  - docs/superpowers/cas/umbrella-roadmap.md
priority: low
type: upstream
ordinal: 295000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Review the shared fixes carried by the CAS fork against upstream.

**Why.** Keeping equivalent changes in both trees increases maintenance work during upgrades.

**Goal.** Record each item’s upstream equivalent, remaining gap or fork-only reason.

**Details.**
- The 2026-11-22 deep study reports upstream equivalents for conditional writes, GCS create-if-absent and several standalone fixes.
  The historical claim below that upstream has none is no longer current; compare behavior before proposing each PR.

- Historical report: The fork carries generic fixes in shared ClickHouse code that CAS needed but that are not CAS-specific.
  Each one is a permanent merge-conflict surface on every upstream sync until it lands upstream. Roadmap §6 lists them.
  Groups: the S3 conditional-write stack (subtask), the standalone generic fixes (subtask), and the `clickhouse-disks --query` exit-code change (CAS-61, already a task). Non-blocking for the first deployment.
  Upstream/master (`f614faa054d`) has none of them: no `GOOG4Signer`, no `GCSConditionalDialect`, no `isPreconditionFailedError`, no `DEFAULT_EXPECT_CONTINUE_MIN_BYTES`, no `ThreadStatus::parent_thread_group` member.

- Historical report: Provenance: BACKLOG/docs-and-cleanup.md#refactor-group-g; importer: parent CAS-61 under this task (CAS-61 lists #refactor-group-g as a dependency).
  Verified 2026-09-26 against 6eb16e1cc56 (cas-gc-rebuild), 8d62c314ec1 (altinity/antalya-26.6) and upstream/master f614faa054d.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Every item of the roadmap §6 carve list has an upstream pull request or a recorded reason to keep it fork-only
- [ ] #2 After the merged pull requests are synced, the fork's diff to upstream no longer contains those hunks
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
First recorded: 2026-07-12 (e1e76106f40, by 'Group G')

2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: umbrella over CAS-232.1, CAS-232.2 and CAS-61, all still open; GOOG4Signer.h and GCSConditionalDialect.h still exist in src/IO/S3 here; public searches for S3 conditional-write and GCS ifGenerationMatch PRs returned nothing. Changes: none. Links: parent of CAS-232.1 and CAS-232.2; related CAS-61. Would settle it: upstream Client.cpp contains 'PreconditionFailed' (2 hits), so the 412 predicate may be partly upstream: needs a read before the carve. Upstream: not-found.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: upstream already implements generic conditional writes, GCS create-if-absent and several standalone fixes.
Size: L (unchanged). Estimate: 8–15 working days + review.
Assessment: size L, estimate 8–15 working days (bucket more), complexity high, risk low -> medium, certainty high.
Recommendation: rewrite the task: Give each roadmap item an evidence-backed disposition and send only the remaining shared behavior gaps through separate upstream reviews.
Finding: Upstream has conditional writes and GOOG4 create-if-absent. Remaining transport, generation and file-view gaps need a new checklist.
Remaining work: Replace AC1 with a roadmap matrix listing each equivalent commit, surviving proposed PR or fork-only reason. Keep the zero-default 100-continue transport test in `gtest_aws_s3_client.cpp` and add an early final 412 with a body-read counter and a 100-then-success case. Land the structured 412 guard with the AWS/RustFS/false-positive cases in CAS-231.
Links: CAS-232.1 and CAS-232.2 are children. CAS-231 precedes the classifier carve-out. CAS-61 is a coordinated decision and CAS-59 owns the 26.6 status bug. CAS-53 and CAS-76 are adjacent shared S3 fixes with distinct acceptance.
Owner questions: 1. Should the broader generation-aware HMAC/OAuth dialect be proposed upstream or kept fork-only while upstream's create-if-absent path is reused where compatible? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-232
---
<!-- COMMENTS:END -->
