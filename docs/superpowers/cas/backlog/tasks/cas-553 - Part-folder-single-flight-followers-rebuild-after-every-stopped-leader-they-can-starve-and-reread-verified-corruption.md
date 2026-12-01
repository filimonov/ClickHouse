---
id: CAS-553
title: Prevent repeated part-view rebuilds after stopped leaders
status: To Do
assignee: []
created_date: '2026-11-27 00:33'
updated_date: '2026-12-01 04:07'
labels:
  - 'user-impact:low'
  - 'area:read-path'
  - 'origin:review'
  - 'confidence:plausible'
  - 'complexity:small'
  - 'risk:low'
  - 'stab-20261201:skipped'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/AB-FINAL-REVIEW-r4-sol.md
  - tmp/intents/gaps/AB-FINAL-REVIEW-r2-astra.md
priority: low
type: bug
ordinal: 658000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A live reader can repeatedly wait for stopped readers building the same part view.

**Example.** Repeatedly killed leaders can keep a follower waiting and rereading a corrupt manifest.

**Goal.** Bound follower handoffs and share established corruption errors.

**Details.**
- In `CachedPartFolderAccess` (`Parts/PartFolderAccess.cpp`) a cold-build leader whose owner stopped publishes `LeaderStopped` to its followers instead of its exception, and each follower loops to build again.
- Starvation: the failed leader removes the in-flight entry before the followers wake. A newly arriving reader can take the slot, be killed during a failed read and publish another `LeaderStopped` before the original follower rejoins. Under sustained turnover a live follower waits through any number of stopped leaders.
- Corruption: a leader that read and verified a manifest whose embedded ref is wrong, then stopped before publishing, hands its followers `LeaderStopped`, and they reread the same corrupt immutable object.

- Consequence: unbounded waiting for a live query under kill turnover, and repeated reads of a known-corrupt object.

- The cancellation path is new in PR 2970; the uncapped rejoin after a leader's memory-limit failure exists before it.

- Fix direction: publish an established decode or identity failure to followers, and reserve `LeaderStopped` for a read the stop actually cut short; after one stopped-leader handoff, a follower builds on its own.

- Reported in `tmp/intents/gaps/AB-FINAL-REVIEW-r4-sol.md` (backlog, manifest follower) and `AB-FINAL-REVIEW-r2-astra.md` (finding on followers rereading verified corruption).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A follower that has seen one `LeaderStopped` builds the view itself instead of waiting for another leader (gtest)
- [ ] #2 A leader that verified a corrupt manifest and then stopped hands its followers the corruption error, and they do not reread the object (gtest)
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-01: looked at for the stabilization batch 6 and not taken: the predicate would hand followers a stopped leader failure raised before the manifest was verified; needs failure provenance from the decode and identity-check sites. Details: tmp/stab/batch-06/SPEC.md (Dropped from the batch) and SPEC-REVIEW-r1-sol.md, SPEC-REVIEW-r2-sol.md.
<!-- SECTION:NOTES:END -->
