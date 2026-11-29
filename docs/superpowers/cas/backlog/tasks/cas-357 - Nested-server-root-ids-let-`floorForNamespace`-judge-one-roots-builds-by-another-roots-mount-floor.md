---
id: CAS-357
title: Prevent nested server roots from using another member’s GC floor
status: Done
assignee: []
created_date: '2026-10-12 09:50'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'area:mounts'
  - 'confidence:solid'
  - 'needs:decision'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:obsolete'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:obsolete'
  - 'deep-20261122:close-obsolete'
  - 'deep-20261122:certainty-high'
  - 'complexity:trivial'
  - 'difficulty:low'
  - 'risk:low'
  - 'estimate:1h'
milestone: m-8
dependencies:
  - CAS-157
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2542'
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasOrphanManifestSweep.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasServerRoot.h
priority: medium
type: bug
ordinal: 451000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A proposed lookup could have judged a nested server root by another member's garbage collection (GC) floor. That could allow a live blob to be deleted.

**Example.** If `a/b` mounted after the root listing, the proposed lookup could use the unrelated floor for `a`.

**Goal.** Prevent the unsafe lookup and nested mount IDs. Preserve this trace for future changes.

**Details.**
- The proposed listed-root lookup was abandoned. Current `mountLeaseForNamespace` reads each prefix directly (`CA/Gc/CasOrphanManifestSweep.cpp:49-69`).
- `validateServerRootId` rejects `/` before mounting (`CA/Pool/CasServerRoot.h:88-103`). This prevents new and existing slash-bearing IDs from mounting. Legacy objects may remain; `CAS-157` records the broader ownership concern.
- The proposed regression tests in #2 and #4 were not found. The specific omitted-listed-root premise is gone, so they are not required to close this abandoned change.

Historical analysis:

`floorForNamespace` (`Gc/CasOrphanManifestSweep.cpp`) resolves a namespace's mount floor by trying every `/`-prefix of the namespace, longest first, and taking the first mount body that answers. Server-root ids may contain `/`; `validateServerRootId` (`Pool/CasServerRoot.h`) and `serverRootSubtreeEmpty` (`Pool/CasServerRoot.cpp`) do not forbid one id being a `/`-prefix of another: `a` first, then `a/b`, is accepted (the reverse is refused because `a`'s owned prefix `a/` matches `a/b`'s catalog rows). When the longer root's mount is not consulted, the lookup falls through to the shorter root's mount and judges the namespace's builds against an unrelated `writer_epoch` / `min_active_build_sequence` (epochs are per server root), and `prefixEligibleUnder` reports a live build retired.

Reachability before PR #2542: only while `a/b` has no `/mount` body at GET time. A member that has written a ref log has a mount (writes are gated on it), and the key is deleted only by the decommission tail after the catalog holds no victim namespaces, so a live writer could not reach it from GC.

Widened by https://github.com/Altinity/ClickHouse/pull/2542 (CAS-359): the lookup tries only roots in the caller's LIST (`HeartbeatFloor::listed_srids` from phase 3). A member `a/b` that mounts after that LIST is skipped although its mount exists.

The dangerous path is the fold's dead-precommit check (`Gc/CasGc.cpp`, `prefixEligible` under `foldManifestEdges` returning absent-body): round R lists `{a}` at phase 3 (`a`: `writer_epoch 2`, `min_active 500`); `a/b` claims at `writer_epoch 1` after the LIST, creates `a/b/store/465/<uuid>@cas@`, writes `AddPrecommit` for build `{1, 3}` (e.g. a relink fetch sharing blobs with `a`) while the body is still uploading; phase 4's catalog read includes the namespace; the fold finds the body absent, `prefixEligible` skips `a/b/store/465`, `a/b/store`, `a/b` (unlisted), reads `a`'s mount, `1 < 2` → eligible → `CASGCDeadPrecommitSkipped`, the cursor advances past the log. `Promote` emits no edge, so the part's only `+1` is gone for good; when `a` later merges the shared part away, its `-1` condemns blobs `a/b` still references. Data loss.

Backstops that hold: the orphan sweep page (a namespace without a coverage row is retained as `NoCoverage`; a covered namespace implies an earlier, listed mount), `rebuildBaseline` (lists roots after `seen_ns` is formed), fsck (report label only), and every non-nested layout (an unlisted root gives `nullopt`, the fail-closed direction).

Pre-existing nesting hazards outside GC: `ownsNamespace` and decommission's `victim_namespace_prefix = srid + "/"` treat `a/b/...` as owned by `a`.

Fix options: (a) reject nested ids at the owner claim, both directions, in the emptiness check, and document it next to `cas_server_root_id`; closes the GC, decommission and `ownsNamespace` hazards. (b) never fall through past an unlisted longer prefix: restores the old GETs for every namespace, defeats the PR. (c) keep the listed-only lookup for the sweep page (backstopped by `NoCoverage`) and leave the fold's dead-precommit check on the probe-every-prefix lookup; it fires only on absent-body precommits, so its cost is negligible. Recommended: (c) in PR #2542 now, (a) as the durable fix.

Found in the review of PR #2542 on 2026-10-12 (head be3da0cd71f, base antalya-26.6 @ 0f732b6b697); independent ca-review confirmed the fold path and traced the blob-loss consequence.

The ban on nested ids was already proposed, not decided, in CAS-157 (2031-triage CAS-007, decommission side, filed 2026-08-21, still To Do with `needs:decision`). Option (a) above is CAS-157's second option; this task depends on it for the durable fix and keeps only the GC-side change (option (c)) for PR #2542.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A member whose id is a `/`-prefix or `/`-extension of an existing member is refused at mount, or the floor lookup never falls through past an unlisted longer prefix (decision recorded in the task)
- [ ] #2 A gtest with members `a` and `a/b` where `a/b` is absent from the caller's listing: the sweep retains `a/b`'s builds, the fold keeps the precommit edge, fsck does not report reclaimable-pre-precommit
- [ ] #3 The rule is documented in docs/en/antalya/cas/configuration.md next to `cas_server_root_id`
- [ ] #4 Failing-first gtest: fold over a namespace of srid `a/b` unlisted while `a` is listed, precommit with absent body: the barrier holds (no `CASGCDeadPrecommitSkipped`)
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
2026-11-30 review: closed, the listed-root lookup was abandoned and `validateServerRootId` rejects slash-bearing IDs (`Pool/CasServerRoot.h:88-103`); `mountLeaseForNamespace` probes prefixes directly (`Gc/CasOrphanManifestSweep.cpp:49-69`). Legacy orphaned data remains a separate concern.

2026-10-12: PR 2542 is not merged (CAS-359), so the listed-roots fall-through this task describes is not in the tree. Without the PR the fold's dead-precommit path reads `a/b`'s own mount, and the fall-through is reachable only after `DROP POOL MEMBER` (CAS-157). Priority lowered from Critical to Medium; the durable fix stays CAS-157's nesting ban. Keep this task as the record of the fold-path trace in case a listed-roots floor lookup is attempted again.

2026-10-14: partly addressed: new ids cannot nest (PR A https://github.com/Altinity/ClickHouse/pull/2566). Existing nested pools and the fsck part remain open.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: obsolete (high). Evidence: cas-pr1 Pool/CasServerRoot.h:84-101 validateServerRootId refuses any '/' in server_root_id (commit 43502bcc3e8 'refuse new nested server_root_id'), documented at docs/en/antalya/cas/configuration.md:92; option (a) of the task shipped, so one root can no longer be a prefix of another. Changes: none. Links: CAS-157 (same ban, decommission side) likely done by the same commit; AC#2 and AC#4 gtests for the unlisted-longer-prefix lookup were not looked for.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: obsolete -> obsolete (high), unchanged.
Size: S -> XS (label updated). Estimate: 20–30 min closure.
Assessment: size S -> XS, estimate 20–30 min (bucket 1h), complexity low, risk high -> low, certainty high.
Recommendation: close as obsolete: The listed-root lookup was dropped and both release lines prohibit mounting a slash-bearing member. (no obsolete status exists in this backlog: status unchanged, label only)
Finding: LIST-filtered floor lookup never shipped. Both release lines forbid slash-bearing mounts; raw legacy data retains prefix ambiguity.
Remaining work: Close the abandoned PR-specific task with AC2 and AC4 marked unexercised. If legacy nested layout support is reopened, require authoritative namespace ownership before using a different root's floor. Seed raw legacy slots in sweep/fold/fsck tests, cover both LIST omission with a valid exact mount and a genuinely absent child slot, and assert the held cursor, eventual positive edge, and exact debris label.
Links: CAS-157 shipped the admission rule in PR 2566. CAS-359 records the decision to drop PR 2542. CAS-358 is the chosen sweep-cost direction, independent of closing this task.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-357
---
<!-- COMMENTS:END -->
