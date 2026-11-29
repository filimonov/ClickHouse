---
id: CAS-56.4
title: Write safe recovery guidance for a damaged CAS object
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:low'
  - 'area:docs'
  - 'confidence:solid'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:high'
  - 'estimate:2-3d'
milestone: m-7
dependencies:
  - CAS-56.1
  - CAS-56.3
  - CAS-32
references:
  - docs/en/antalya/cas/operations/troubleshooting.md
  - docs/en/antalya/cas/operations/debugging.md
parent_task_id: CAS-56
priority: medium
type: docs
ordinal: 70000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Operators lack a complete runbook for damaged CAS control objects. Unsafe repair can make recovery worse.

**Example.** A damaged `_ckpt` can produce a `chain_broken` finding, but deleting it may remove required authority.

**Goal.** Give operators a tested, evidence-first recovery procedure and clear escalation options.

**Details.**
- `docs/en/antalya/cas/operations/` lacks a complete damaged-object section. The former `troubleshooting.md:22` covered only a dangling read.
- Explain suppressed rounds naming the namespace, the fsck row, and `CASRefNeedsRecovery`. Distinguish hard findings from incomplete coverage and transport outcomes. Preserve exact bytes, key and observed version; check the lane and GC phase.
- Correct the original claim that GC froze everything irreversible: suppression is scoped to the detecting pass. Do not claim there is no urgency.
- The original proposal said an absent `_ckpt` triggers cold recovery, a corrupt one does not, and recommended `DELETE` of a damaged derived object as a last resort. That deletion can remove required authority. Distinguish a missing mandatory checkpoint from legal absence before publication or after retirement; follow `CAS-32` for recovery.
- Explain the repair sequence and when backup/restore is needed. `DROP POOL MEMBER` is for dead members. Never hand-edit objects, hand-delete blob bodies or ref-log records, or restore bytes from an unofficial copy.
- `_pool_meta` is restore-only: `pool_id` is a random u128 minted at creation, not derivable. SQL backups cannot restore pool identity.
- Provenance: `BACKLOG/operability-and-introspection.md#damaged-object-repair` item 4 and `#pool-meta-bootstrap-blocks-dr-tools` (c); verified 2026-09-26 against `59494ebf366` (`cas-gc-rebuild`) and `0dbbd797792` (`altinity/antalya-26.6`). The repair steps depend on `fsck-repair-derived-objects` and requalification against the delivery branch.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 An anchored runbook under `docs/en/antalya/cas/operations/` covers the evidence, safety limits and recovery options above
- [ ] #2 Each command was run against a damaged pool in a test or soak scenario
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `_pool_meta` is 2026-06-02 (cafc256906e); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: debugging.md/troubleshooting.md in cas-pr1 have no damaged-object runbook section (only gc-bookkeeping-corrupt at debugging.md:113); depends on CAS-56.1, CAS-56.3, CAS-32 which are open. Changes: none. Would settle it: whether the repair commands (CAS-56.3, CAS-32) have landed; the section cannot be written before them.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the prescribed checkpoint deletion would remove required authority, and GC suppression is scoped to the detecting pass.
Size: S -> M (label updated). Estimate: 1–2 working days after tools.
Assessment: size S -> M, estimate 1–2 working days (bucket 2-3d), complexity medium, risk low -> high, certainty high.
Recommendation: rewrite the task: Replace the deletion and urgency language with an evidence-first runbook whose recovery commands follow CAS-32.
Finding: The deletion advice breaks live recovery. Suppression is pass-scoped, and SQL backups cannot restore pool identity.
Remaining work: Add an explicitly anchored damaged-control-object section to `operations/debugging.md` and a symptom row linking to it from `troubleshooting.md`. Describe symptoms, the hard finding versus coverage and transport outcomes, how to preserve exact bytes/key and observed version, and how to check the actual lane and GC phase. Distinguish a missing mandatory checkpoint from legal absence before publication or after retirement.
Links: CAS-56.1 and CAS-56.2 supply diagnosis, CAS-32 supplies recovery, and CAS-56.3 needs requalification on the delivery branch. This unblocks CAS-56. Coordinate STOP wording with CAS-54 and rebuild refusal wording with CAS-44.
Owner questions: 1. Should the runbook point operators to an approved, supported pool-object backup/restore workflow, or limit pool-object recovery to support escalation and document table-level restore into a clean pool?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-56.4
---
<!-- COMMENTS:END -->
