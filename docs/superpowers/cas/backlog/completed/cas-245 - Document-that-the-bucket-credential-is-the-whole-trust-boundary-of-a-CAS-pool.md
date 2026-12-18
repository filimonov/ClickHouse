---
id: CAS-245
title: Document that the bucket credential is the whole trust boundary of a CAS pool
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:none'
  - 'area:docs'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:half-day'
  - 'ga-20261122:blocker'
  - 'ga-gate:G7'
milestone: m-0
dependencies: []
references:
  - docs/en/antalya/cas/bucket-requirements.md
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasServerRoot.cpp
documentation:
  - docs/en/antalya/cas/bucket-requirements.md
priority: medium
type: docs
ordinal: 310000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Document who can change a CAS pool and what they can do.

**Why.** Operators must protect pool credentials to prevent unauthorized changes or deletion.

**Goal.** Explain the trust boundary and safe credential grants.

**Details.**
- The earlier review found zero hits for "trust boundary" under `docs/en/antalya/cas/`. The section now exists in `bucket-requirements.md`.
- The protocol does not authenticate control-object writers (`CA/Pool/CasServerRoot.cpp`). A credential holder can retire a member, fence writes or claim a mount slot.
- Keep untrusted roles from writing the prefix. Give backup, log-shipping and analytics roles only the read access they need. Protect the credential like cluster administrator access.
- Provenance: `BACKLOG/docs-and-cleanup.md#pool-trust-boundary-undocumented` (2031-triage CAS-027); verified 2026-09-26 against 6eb16e1cc56.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `bucket-requirements.md` or `index.md` has a trust-boundary section with the three rules
- [ ] #2 The section lists the destructive actions a credential holder can take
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
2026-11-30 review: closed, `docs/en/antalya/cas/bucket-requirements.md:128` documents the boundary, rules and destructive actions.

First recorded: 2026-08-21 (47c403ae0ab, by 'pool-trust-boundary-undocumented')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep for trust boundary/model under cas-pr1 docs/en/antalya/cas finds only read-path.md:70 (cache) and design-history; no pool trust section. Changes: none.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 2–3 h.
Assessment: size S, estimate 2–3 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Put the write-credential rules beside the object-store requirements, where operators provision the pool.
Finding: Both release lines omit the pool write-credential boundary. SQL decommission privilege protects only the SQL path.
Remaining work: Add an anchored “Pool trust boundary” section to `bucket-requirements.md`, with a link from the prefix guidance in `index.md`. Reserve writes and deletes within each pool prefix for mutually trusted principals, grant backup, log-shipping and analytics readers only the pool read/list rights they require, and protect pool mutation credentials like cluster administrator credentials.
Links: No prerequisite or unblocked task. CAS-243 is a natural companion in the same page and stabilization commit. CAS-108 covers SQL admission separately.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-245
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б8, gate G7: documented limits and refused unsupported setups).
What a user meets: The docs do not forbid bucket rules that destroy a pool (expiration, Object Lock, storage-class transition, replication) and do not say that the bucket key is the whole trust boundary. An expiration rule deletes live bodies; Object Lock and class transitions break deletes and reads.
Trigger and evidence: `bucket-requirements.md` lists only versioning, soft delete and incomplete multipart uploads; it has no rule that write access to the prefix gives power over the whole pool. Evidence is from reading the docs and code, not an observed loss.
Workaround today: None; the user learns only after the loss. The fix is 3-5 h of text.
This task's part: Documents that the bucket credential is the whole trust boundary; half a day. Other task of the item: CAS-243.
Needs: Just the work.
---
<!-- COMMENTS:END -->
