---
id: CAS-387
title: Measure whether a single ref-log sequence is still worth a format change
status: To Do
assignee: []
created_date: '2026-10-13 20:55'
updated_date: '2026-12-23 11:35'
labels:
  - 'user-impact:low'
  - 'area:ref-ledger'
  - 'touches:format'
  - 'touches:protocol'
  - 'risk:high'
  - 'confidence:plausible'
  - 'needs:decision'
  - 'origin:review'
  - 'impact:cost'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:epic'
  - 'difficulty:high'
  - 'estimate:more'
milestone: m-9
dependencies: []
priority: medium
type: enhancement
ordinal: 482000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Measure the remaining cost of the ref-log epoch chain and assess a single sequence per namespace life. A namespace life is one incarnation of a namespace.

**Why.** The older dense chain caused many object-store requests after idle periods. The current sparse chain already avoids one seal per skipped epoch.

**Goal.** Decide whether the remaining savings justify a new format and migration. Prove the coverage and compatibility rules before implementing it.

**Details.**
- Historical proposal and measurements follow. `CAS-487` has since shipped sparse generation 3 tombstones. Its first touch writes at most one tombstone, not N seals.
- Generation 3 checkpoints do not contain `committed_through`; the old read-ahead criterion needs a new bound.
- Historical design: the ref-log key (cas/ns/stream/<life>/_log/<epoch-hex16>-<seq-hex16>.zst) carries the writer epoch as a second coordinate. The ghost-writer fence does not need it: the mount lease's fence deadline silences a superseded writer before the successor mints an epoch, and the positional seal (a write-once create at the next absent slot, INV-1 one in-flight per table) catches the one PUT that can still land. Both work unchanged on one monotone sequence per life: seal at T+1, a create conflict means the ghost's PUT landed, adopt it and seal at T+2.
- What the epoch really provides is one fact: grants do not cross epochs, so every +1 of a build of writer epoch E lies between E's start and E's seal. The orphan sweep's rule (1) (CasOrphanManifestSweep.cpp manifestDeletionPremise) and the snapshot-based view (CAS-358) rest on it. Without the epoch in the key, the seal record carries the writer epoch it closes, and the coverage row (or _ckpt) carries the highest closed epoch per life; rule (1) becomes 'the seal closing E is at or below the cursor'. Builds, manifest keys and mount leases keep their writer epoch; only the log sequence drops it.
- The original dense-chain proposal would remove one seal per skipped numeric epoch per table at first touch (CAS-305; 3,876 seal-only epochs on the PR 2542 pool), the prev_epoch_seal back-chain and crossEpochFromSeal in all four readers (writer recovery CasRefLedger.cpp:797, fold intake CasGc.cpp:2440, sweep, fsck), the historical read-ahead overshoot past a seal (hintRefLogsWithinEpoch; 4.85M wasted GETs per week on otel.demo), the dense-epoch invariant and its hold grammar, the epoch-crossing hold shapes; the cursor becomes one integer and the hint bound min(T, C) has no exceptions. Under the former dense chain, table load after a long idle required one serial GET per seal-only epoch; the proposed scalar sequence would shrink it to snapshot plus tail.
- Transition options, on-store format frozen since 26.6.4: (a) format v2 for lives created after the upgrade, old lives read by the old walker until dropped, two walkers for the transition; (b) a pinned epoch constant in the existing key layout (keys unchanged, seal payload gains the closed writer epoch, writer recovery seals once at T+1 for such a life, cross logic inert) which bounds the diff but is still a record-format change; (c) rebirth of a life at first touch: the writer, having just recovered the table, publishes a v2 snapshot as the new genesis and the old chain becomes cleanup debris.
- Not a fix for the orphan sweep's second read of the ref history (CAS-358): that is the view source, independent of the key layout. Sequence: CAS-358 on the snapshot rule first (no format change), this task after the format-version decision. Direction (d) of CAS-305 is this task; the single-sequence model is in CAS-305's notes (2026-10-12).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A design spec decides between transition (a), (b) and (c) with the compatibility path for 26.6.4 readers and the migration of live lives
- [ ] #2 The seal record carries the writer epoch it closes; the sweep's rule (1) and the CAS-358 snapshot rule are restated on it and proven in the TLA+ ref-chain model
- [ ] #3 Measure current sparse-chain recovery and fold after N remounts; verify at most one tombstone on first touch
- [ ] #4 Remove `crossEpochFromSeal`, `prev_epoch_seal` and epoch-crossing hold reasons from new-format readers; define and test a current read-ahead bound
- [ ] #5 fsck, cas-inspect and the TLA+ models (ref-chain, fold clamp recovery, part-manifest core) follow the new key grammar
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
CAS-487 keeps the writer epoch in the log key, adds the `!next_epoch` chain link and bumps the header to generation 3. Its lazy tombstone already meets AC #3 (a first touch writes at most one tombstone, not one seal per skipped epoch). A later CAS-387 would be generation 4 on top of that.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: prev_epoch_seal / crossEpochFromSeal still present (46 occurrences under ContentAddressed/ on the checked branch); task notes say CAS-487 (generation 3) keeps the writer epoch in the key. Changes: impact:cost; impact:operability; type unset -> enhancement: improves an existing mechanism; design spec is AC1. Links: overlaps CAS-487 (lazy tombstone meets AC3); sequence after CAS-358; direction (d) of CAS-305. Would settle it: whether CAS-487 landed on this branch and changes the remaining scope. Owner question: Which transition: (a) format v2 for new lives, (b) pinned epoch constant, or (c) rebirth at first touch?
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: Sparse seals are already shipped on 26.8, and generation 3+ no longer has the committed frontier that the read-ahead criterion presumes.
Size: high -> XL (label updated). Estimate: 15–24 d split.
Assessment: size high -> XL, estimate 15–24 d (bucket more), complexity high, risk high, certainty high.
Recommendation: rewrite the task: Price a scalar-position protocol against today's sparse chain before committing to another format migration.
Finding: Sparse seals already skip idle epochs. Scalar positions still need new coverage proof, migration, and a revised hint criterion.
Remaining work: First measure residual cross-boundary GETs, cursor/hold complexity and cold load against the sparse baseline. If worth building, model a scalar position and explicit active/closed epoch in record and snapshot authority. Couple the highest proven closed epoch to the same adopted fold cursor so a clamped fold or interrupted rebuild cannot claim a future closure.
Links: CAS-305 direction (d), with its chief cost already covered by CAS-487. Follow CAS-358's snapshot proof as the task orders; CAS-391 supplies grant epoch validation. Coordinate read-ahead with CAS-359 and old-reader admission with CAS-117/490.
Owner questions: 1. After measuring residual cost on sparse chains, defer this protocol change or proceed with the next format generation? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-387
---
<!-- COMMENTS:END -->
