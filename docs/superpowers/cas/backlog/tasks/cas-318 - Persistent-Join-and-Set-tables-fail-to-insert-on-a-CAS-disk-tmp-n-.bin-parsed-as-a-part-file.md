---
id: CAS-318
title: Allow persistent Join and Set tables on CAS
status: To Do
assignee: []
created_date: '2026-09-26 22:02'
updated_date: '2026-12-22 12:13'
labels:
  - 'user-impact:medium'
  - 'area:read-path'
  - 'area:write-path'
  - 'area:testing'
  - 'complexity:medium'
  - 'risk:medium'
  - 'confidence:solid'
  - 'origin:review'
  - 'needs:repro'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
  - 'ga-20261122:major'
dependencies: []
priority: medium
ordinal: 397000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Persistent `Join` and `Set` tables can reject inserts on a CAS disk.

**Example.** An insert into a persistent table returned `NOT_IMPLEMENTED` for `tmp/1.bin`.

**Goal.** Support table-level paths and verify these engines across restarts.

**Details.**
- Probe 2026-09-27 (docs/superpowers/reports/2026-09-27-cas-non-mergetree-engines-probe.md): INSERT into ENGINE = Join/Set with persistent = 1 and disk = 'cas' throws NOT_IMPLEMENTED 'Autocommit writes are not supported for content part files'. StorageSetOrJoinBase writes <table>/tmp/<n>.bin then replaceFile to <table>/<n>.bin (src/Storages/StorageSet.cpp:114,131,140); the CAS path parser takes the first component after the table uuid as the part component (Parts/PartPathParser.cpp:188-197), so tmp/1.bin is refused as a part file. The Log family (Log, TinyLog, StripeLog) works through the verbatim namespace-file mechanism and has no test either. Fix direction: only part-grammar names (and detached/, moving/) are part components; everything else under the table directory is a table-level path, nested or not. Same rule the table-files-as-refs design study assumes.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Persistent Join and Set on a CAS disk insert, read, survive a restart
- [ ] #2 Stateless test covering Log, TinyLog, StripeLog, Join and Set with disk = 'cas' (insert, restart, append, truncate, drop)
- [ ] #3 The part-component rule of the path parser is documented in docs/en/antalya/cas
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
2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: `Parts/PartPathParser.h:77` `isReservedTableSubdir` knows only `deduplication_logs` and `partition_exports`; `PartPathParser.cpp:187-198` still takes the first component after the UUID as the part, so `tmp/1.bin` is refused (`ContentAddressedTransaction.cpp:1299`). No stateless test for Log/TinyLog/StripeLog/Join/Set; no doc. Left: All three AC; deep study adds a restore guard fix. Priority high -> medium: the main defect is fixed or has a workaround.

2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Parts/PartPathParser.cpp:187-198 takes the first component after the table uuid as the part component unless isReservedTableSubdir (PartPathParser.h:77: only deduplication_logs and partition exports), so tmp/<n>.bin is still a part component; no Join/Set CAS test found. Changes: none. Pointers stale: PartPathParser.cpp:188-197 is now :187-198. Would settle it: a run of INSERT into a persistent Join/Set on the current branch (not run: no builds allowed).
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 2–3 days.
Assessment: size M, estimate 2–3 days (bucket 2-3d), complexity medium, risk medium, certainty high.
Recommendation: do now: Fix both the temporary-file route and the restore guard that would still lose persistence after a clean insert.
Finding: Fixing tmp routing alone still loses restart data because restore returns when the empty staging directory is absent.
Remaining work: Reserve the exact table-root `tmp` component for verbatim staging. Keep the true table identity and full tail consistent in file and directory operations, with explicit coverage of the non-Atomic `data/<db>/<table>` boundary if supported. Prefer this narrow rule over applying `looksLikePartDir` to every Atomic path.
Links: No blocking task found. CAS-95.2 and the closed table-files-as-refs study share the namespace-file path and mention CAS-318. The parser and restore fix can ship independently of either proposal.
Owner questions: 1. Should the supported regression matrix cover Atomic only, or also include Ordinary database paths for these engines?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-318
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: no normal workaround, understood and safe fix).
Workaround: Keep `Set` and `Join` tables on a non-CAS disk.
Consequences: Persistent `Set`/`Join` data on a CAS disk is lost after restart.
Exposure: Only `Set`/`Join` tables placed on a CAS disk.
Fix: Not written; 2-3 days touching path routing and restore.
Effect on this task: No 26.6 port; the task continues for 26.8.
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М6, gate G7: documented limits and refused unsupported setups).
What a user meets: Unsupported combinations are accepted and fail later: `encrypted` over CAS (issue #2213), `always_use_copy_instead_of_hardlinks` (the mutation repeats forever), persistent `Join`/`Set` tables (insert fails, rows vanish after restart), and the names `detached`/`moving`.
Trigger and evidence: Issue #2213 for the `encrypted` case; the others come from the task study.
Workaround today: None recorded.
This task's part: Persistent `Join` and `Set` tables fail to insert on a CAS disk (`tmp_n.bin` parsed as a part file); 2-3 d. Other tasks of the item: CAS-112, CAS-111, CAS-194, CAS-261.
Needs: Just the work.
---
<!-- COMMENTS:END -->
