---
id: CAS-371
title: "Detect access probe loss and retired root debris"
status: To Do
assignee: []
created_date: '2026-10-12 11:51'
updated_date: '2026-11-22 10:34'
labels:
  - 'user-impact:low'
  - 'area:mounts'
  - 'confidence:plausible'
  - 'origin:noclock-audit'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
  - 'ga-20261122:unproven'
  - 'ga-gate:G1'
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPlainObjects.cpp
  - docs/superpowers/cas/2026-10-12-late-request-audit/objects/roots.md
  - 'https://github.com/Altinity/ClickHouse/pull/2567'
priority: low
type: bug
ordinal: 465000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A delayed access-probe delete can make a replacement server fail startup.

**Example.** A late delete removes the replacement probe, and `IDisk::startup` throws an exception.

**Goal.** Give operators a distinct probe-loss diagnostic and report retired root debris.

**Details.**
- The requested criteria detect this risk; they do not prevent it. CAS-385 tracks the late-apply residual.
- Earlier task title:  Stop a late access-probe delete under `roots/<srid>/` failing a same-srid successor's startup.
- Historical task description and proposals follow. Dates, measurements and code claims refer to the time stated; current corrections are above.
- Only disk-root paths land in `roots/<srid>/`; the real writer is upstream `IDisk::checkAccess` (`clickhouse_access_check_<ServerUUID>`, always `test`). On S3 the body never changes, so `If-Match` is blind (ETag ABA): a zombie's late delete removes the successor's fresh probe and its `IDisk::startup` throws (RS4; next restart works). Late creates leave debris that makes `serverRootSubtreeEmpty` false (RS1, RS14, RS16). No data loss. Fix: detector (~50 lines: leftover/foreign probes after claim, distinct error when the probe vanishes, re-LIST after decommission drain, `roots/` in fsck); epoch-scoped probe key if RS4 is ever seen (~25 lines). Details: docs/superpowers/cas/2026-10-12-late-request-audit/objects/roots.md. Found by the late-request audit of base `d76b59f9295` (`altinity/antalya-26.6-20261008`) on 2026-10-12; harm is inferred from code unless marked verified.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 probe vanishing right after write has a distinct error
- [ ] #2 fsck reports `roots/` debris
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
2026-10-14: PR C's rejoin (CAS-388.3) deletes the previous life's access-probe key. RS4 (a late delete of a successor's probe) remains and is listed in CAS-385.

2026-11-04: the PR #2567 audit (https://github.com/Altinity/ClickHouse/pull/2567#issuecomment-6362597801, Low) found the same ETag ABA from the decommission side: an in-flight drain delete under `roots/<srid>/` (`deleteListedPrefix` in `Tools/CasDecommission.cpp`) removes a rejoined member's object with identical bytes, e.g. its access probe. Pinned by `CASDecommission.InFlightDeleteAfterRejoinHitsOnlyIdenticalRootsBytes`. Kept out of #2567 by owner decision; fix options: refuse the late delete unless the slot still holds the admin's farewell, or an epoch-scoped key (format change).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: no probe-vanished detector or roots/ fsck check found (grep access_check in ContentAddressed shows only skip_access_check); the pinning test CASDecommission.InFlightDeleteAfterRejoinHitsOnlyIdenticalRootsBytes exists in gtest_cas_decommission.cpp. Changes: none. Links: RS4 listed in CAS-385; same ETag ABA from the decommission side (note 2026-11-04). Would settle it: direct read of fsck sources for a roots/ debris report.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> M (label updated). Estimate: 1.5–2.5 d for diagnostics.
Assessment: size XS -> M, estimate 1.5–2.5 d (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: rewrite the task: Make the current acceptance criteria diagnostic and track store-side prevention explicitly with CAS-385.
Finding: Rejoin clears the old UUID probe. The late-delete test bypasses disk startup, and fsck has no loose-root inventory.
Remaining work: Keep `IDisk`'s read integrity and offset checks. Add a narrow CAS probe diagnostic for a typed missing object after successful write, including disk/path and phase. Preserve auth, transport and content-mismatch exceptions. In `CasFsck`, add bounded, advisory inventory for confirmed retired-member root objects and exact probe candidates.
Links: CAS-388.3 delivered rejoin cleanup. CAS-385 owns the cross-life late-apply residual. CAS-357 overlaps nested-member attribution, CAS-437 covers process-local probe serialization, and CAS-279 overlaps narrow mountpoint read classification.
Owner questions: 1. Ship detection now and keep the accepted late-apply residual, or schedule probe identity isolation as well? 2. Should root advisories appear in detailed CLI output only, or also in the SQL summary?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-371
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: no normal workaround, broad exposure, understood and safe fix).
Workaround: Restart again.
Consequences: Server startup fails when a late delete from the previous process removes the access probe.
Exposure: Same-UUID restart on a store whose ETag repeats, with a delayed delete landing after restart.
Fix: Only diagnostics are proposed; prevention is unscoped.
Effect on this task: No 26.6 port; the task continues for 26.8.
---

author: ga-review-20261122
created: 2026-11-22 10:34
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н2, gate G1: no silent wrong result or data loss).
What a user meets: A request already sent can be applied by the store after the lease is lost and a successor has taken over (catalog on `DROP`, `_files/`, the access probe, exact deletes).
Trigger and evidence: Mechanism found by reading the code; data loss was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: Stops a late access-probe delete under `roots/<srid>/` from failing a same-srid successor's startup. Other tasks of the item: CAS-343, CAS-486, CAS-385, CAS-370, CAS-454, CAS-456.
Needs: An experiment: a proxy delays a sent request beyond the lease, a successor takes over, the request is released, then `cas-fsck` must show no `dangling`. Owner decision: whether store-side protection is needed.
---
<!-- COMMENTS:END -->
