---
id: CAS-1.4
title: Correct the mount lease checks in operator guidance
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:none'
  - 'area:docs'
  - 'area:observability'
  - 'complexity:trivial'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1h'
milestone: m-7
dependencies: []
references:
  - docs/en/antalya/cas/operations/migration.md
  - docs/en/antalya/cas/operations/troubleshooting.md
documentation:
  - docs/en/antalya/cas/architecture/mounts-and-leases.md
parent_task_id: CAS-1
priority: low
type: docs
ordinal: 5000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Older guidance confused garbage collection health with mount lease renewal.

**Example.** It suggested checking `last_success_age_seconds` before `SYSTEM CAS DROP POOL MEMBER` and while checking renewal.

**Goal.** Operators use the correct signals for renewal and member removal.

**Details.**
- GC-health columns are `NULL` on every peer row by design (`docs/en/antalya/cas/architecture/mounts-and-leases.md:270`). GC success and lease renewal are unrelated clocks.
- The old `operations/migration.md:206` named the victim's `last_success_age_seconds`; it no longer does. The victim's row never carries it. The earlier suggestion to use `state` and `expires_at` alone was incomplete: removal requires a terminal slot.
- The old `operations/troubleshooting.md:20` suggested `last_success_age_seconds` not climbing as renewal evidence. It now checks `system.cas_mounts.expires_at` moving forward.
- Prose-only; batch with the deferred docs pass. Provenance: `BACKLOG/operability-and-introspection.md#gc-health-zero-is-ambiguous` item 4; verified 2026-09-26 against `aefe80eba98` (`cas-gc-rebuild`). The 2026-11-21 update considered only AC #2 outstanding.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `migration.md` requires a terminal slot and does not use GC-health columns as liveness evidence
- [ ] #2 `troubleshooting.md` checks lease renewal through `expires_at` moving forward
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
2026-11-30 review: closed, the old guidance is gone; `operations/troubleshooting.md:20,34` and `operations/migration.md:446-453` use expiry for renewal and a terminal slot for removal.

First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `expires_at` is 2026-06-28 (2243419abe5); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: rewrite (high). Evidence: cas-pr1 docs/en/antalya/cas/operations/migration.md has no last_success_age_seconds any more; troubleshooting.md:20 still says 'last_success_age_seconds not climbing' as lease-renewal evidence. Changes: description: Update paragraph appended. Size: XS. Pointers stale: migration.md:206 no longer mentions last_success_age_seconds; the troubleshooting line is now :20 inside the 'Writes slow down' row.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: XS (unchanged). Estimate: 25–45 min.
Assessment: size XS, estimate 25–45 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Remove the GC age from the lease-renewal check and align the migration acceptance wording with the shipped terminal-slot rule.
Finding: Both lines still use GC age as renewal evidence. Migration correctly requires a terminal slot and omits expiry.
Remaining work: In troubleshooting, ask operators to sample `expires_at` twice for the affected `disk` and `server_root_id` and look for it advancing within the same `writer_epoch`. Remove the GC age and its NULL aside. Revise AC #1 to match the migration paragraph. Any mention of `expires_at` there should say that advancing expiry indicates activity and that a stagnant or past timestamp cannot authorize removal.
Links: Child of CAS-1. CAS-1.1 delivered NULL and omission semantics, with coverage in `tests/queries/0_stateless/05484_cas_mounts_gc_success_age_null.sh:34–47`. CAS-1.2, CAS-1.3 and CAS-4 do not gate the correction. Fits one stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-1.4
---
<!-- COMMENTS:END -->
