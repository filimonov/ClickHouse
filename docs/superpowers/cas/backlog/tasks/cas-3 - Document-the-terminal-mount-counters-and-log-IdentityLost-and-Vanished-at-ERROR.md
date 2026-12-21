---
id: CAS-3
title: Make terminal CAS mount failures visible to operators
status: To Do
assignee: []
created_date: '2026-08-22'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:low'
  - 'area:observability'
  - 'area:docs'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - 'impact:operability'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'ga-20261122:major'
  - 'stab-20261201:partial'
  - 'stab-20261201:skipped'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasMountRuntime.cpp
  - src/Common/ProfileEvents.cpp
documentation:
  - docs/en/antalya/cas/operations/monitoring.md
priority: high
type: bug
ordinal: 9000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Terminal mount failures have counters but lack clear operator guidance. Their log severity can also miss an error-only alert.

**Example.** When a mount enters `IdentityLost`, it increments `CASIdentityLost` but logs at `WARNING`.

**Goal.** Document the terminal signals and their remedies. Make unexpected terminal states visible to the configured alerting policy.

**Details.**
- Current emitters remain at `CA/Pool/CasMountRuntime.cpp:1096-1098` and `:1169-1171`. Decide how an intentional `Vanished(forgotten)` should be logged or excluded from paging.
- Earlier finding: None of the seven terminal counters appears anywhere in `docs/`. `CASIdentityLost` and `CASDataRootVanished` mark states
the code calls TERMINAL, yet both are logged at `LOG_WARNING` (`CA/Pool/CasMountRuntime.cpp:971-972`, `:1045-1046`),
while the documented alerting example keys on ERROR (`CASMountExclusivityViolation`). The two signals that mean
"this mount is finished" are invisible in the docs and below the severity an operator is told to alert on.
Roadmap §3 "Alerts" needs these to exist before the first deployment.
- Provenance: BACKLOG/operability-and-introspection.md#terminal-counters-undocumented-and-warned (opus review M3, P2); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `operations/monitoring.md` lists every terminal counter with the state it marks and the operator action
- [ ] #2 Entering IdentityLost or Vanished logs at ERROR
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
First recorded: 2026-08-22 (f07a9ed680d, by 'terminal-counters-undocumented-and-warned')

2026-10-08: 9a is ready locally (branch `lease/antalya-26.6/pr09a-squash`) with the `lifecycle`, `is_local` and `listing_error` columns. Opens after https://github.com/Altinity/ClickHouse/pull/2517 merges.

2026-12-01, stabilization batch 1: taking the part that is clear (ERROR level for IdentityLost and Vanished(replaced), the monitoring docs). Left open here: severity of Vanished(forgotten) (many stateless tests end with FORGET; ERROR there may fail the server-log check) and which seven counters the task means. Evidence: tmp/stab/batch-01/DOSSIER.md.

2026-12-01, stabilization batch 1: dropped at the spec review. Criterion 2 asks ERROR for Vanished, and the level of Vanished(forgotten) needs the owner's decision (FORGET is routine); a partial commit would leave the criterion unmet. Found on the way: the task's seven counters are listed in opus-review-triage.md:1011-1015; use CASRequestFenceLostPostWrite for the retired name. Evidence: tmp/stab/batch-01/SPEC-REVIEW-r1-sol.md.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: `Pool/CasMountRuntime.cpp:1131` `LOG_WARNING` for `IdentityLost`; `enterVanished` (`:1139`) still logs WARNING; `grep IdentityLost\ | Vanished docs/en/antalya/cas/operations/monitoring.md` finds nothing (only `troubleshooting.md`, `debugging.md`, `metrics_and_events.md:65-66`). Left: Both AC; owner decision on `Vanished(forgotten)` severity (routine `FORGET`), per task note 2026-12-01. Priority critical -> high: no longer a release blocker by itself.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 CasMountRuntime.cpp:1091-1092 and :1164-1165 still LOG_WARNING for IdentityLost and Vanished; grep of docs/en/antalya/cas/operations/monitoring.md finds no CASIdentityLost / CASDataRootVanished. Changes: impact:operability; label quick-win. Pointers stale: CasMountRuntime.cpp:971-972 and :1045-1046 are now :1091 and :1164.
---

author: deep-grooming-20261122
created: 2026-11-22 00:56
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–7 h.
Assessment: size S, estimate 5–7 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Raise the two transition logs and document all seven original signals under their current names, with alert handling for planned FORGET.
Finding: Both terminal transitions warn. The monitoring guide still needs the seven-signal action map under current names.
Remaining work: Use `LOG_ERROR` at the two transition emitters, retaining the once-per-transition guards, message text and reason. Update the severity comment in `Pool/CasPool.cpp:1395`. Add the seven signals to the monitoring guide, reusing the stuck-removal diagnosis and tying cumulative counter deltas to `system.cas_mounts.lifecycle`, `lifecycle_reason`, `lifecycle_detail` and the server logs. Treat exclusivity as an immediate invariant alert.
Links: No implementation prerequisite. Local 26.6 has #2517 at `9e540342644` and HEAD has the renewal implementation at `eec06c40971`.
Owner questions: 1. Should a successful operator-requested `Vanished(forgotten)` log at error with a paging exclusion as written, or should it retain warning with AC2 explicitly limited to unexpected terminal states?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-3
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М1, gate G4: pool is operable and verifiable).
What a user meets: Operators cannot tell a stopped, a disabled and a blocked GC apart; the debt is counted in process memory and resets on restart; it is not visible which table holds deletes back.
Trigger and evidence: Reasoned from the study of the tasks; no observation is recorded for this item.
Workaround today: None recorded.
This task's part: Documents the terminal mount counters and logs `IdentityLost` and `Vanished` at ERROR; 5-7 h. Other tasks of the item: CAS-1, CAS-1.2, CAS-1.3, CAS-31, CAS-4.
Needs: Just the work.
---
<!-- COMMENTS:END -->
