---
id: CAS-563
title: Wait for committed parts in CAS stop tests
status: Done
assignee: []
created_date: '2026-11-27 00:35'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'origin:review'
  - 'confidence:contested'
  - 'complexity:small'
  - 'risk:low'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/AB-FINAL-REVIEW-r6-astra.md
  - tmp/intents/gaps/AB-FINAL-REVIEW-r6-sol.md
priority: low
type: chore
ordinal: 668000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Two integration checks may accept an event before the part is committed.

**Why.** That can let a persistence or cleanup regression pass.

**Goal.** Match the committed binding and complete manifest identity.

**Details.**

- Two checks in `tests/integration/test_cas_request_window/test.py` can accept an earlier event than the one they name:
- The implicit-rollback check accepts a precommit for the registered part and matches only epoch and build; the version-only precommit can carry the rolled-back CSN even if the final committed binding never lands.
- The temporary-table kill helper and its replacement wait accept any successful `_log` append before killing the writer; an epoch or precommit record can arrive before a committed part.
- Consequence: the tests can pass while missing the persistence or cleanup regression they name.
- The reviewers disagree: one round reports the rollback and target checks fixed, the next reports these two predicates still loose.
  Read the current helpers before changing them.
- Fix direction: decode the owner transition, require the committed binding of the target part, and match the full manifest identity including its ordinal.
- Reported in `tmp/intents/gaps/AB-FINAL-REVIEW-r6-astra.md` (backlog, two integration predicates); the opposite reading is in `AB-FINAL-REVIEW-r6-sol.md` (round-5 disposition, B12).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The rollback check passes only when the committed binding of the target part is in the trace
- [ ] #2 The temporary-table kill fires only after a committed part's record, matched by full manifest identity
- [ ] #3 The module passes twice in one session and once on an ASan server
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (`48b9f05341d2`, `0a131055a91f`). The module passed 75 of 75 on a release server and on an ASan server, and the three corrected cases passed twice in one session. The mutated server made the checks fail, as wanted. Set Done after merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->
