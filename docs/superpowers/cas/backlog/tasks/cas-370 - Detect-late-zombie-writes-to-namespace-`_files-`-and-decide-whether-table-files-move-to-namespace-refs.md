---
id: CAS-370
title: Detect late writes to table files after a lease takeover
status: To Do
assignee: []
created_date: '2026-10-12 11:51'
updated_date: '2026-12-22 12:13'
labels:
  - 'user-impact:low'
  - 'area:write-path'
  - 'area:fsck'
  - 'confidence:plausible'
  - 'needs:decision'
  - 'origin:noclock-audit'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:epic'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:1w'
  - 'ga-20261122:unproven'
  - 'ga-gate:G1'
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPlainObjects.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedTransaction.cpp
  - docs/superpowers/cas/2026-10-12-late-request-audit/objects/files.md
priority: medium
type: design
ordinal: 464000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A delayed object-store request may change table files after another server takes over.

**Example.** A delayed `ALTER` write could appear as a mutation after the successor restarts.

**Goal.** Measure advisory detection and decide whether table files need stronger protection.

**Details.**
- The proposed detector below is a historical option, not a proven design.
- Store timestamps and writer provenance must be captured; matching a mutation number is only a heuristic.
- Detection must be advisory and report ambiguous coverage.
- Historical account: `_files/<name>` keys are scoped by namespace life, so a same-srid zombie and its successor share them; `casPutObject`/`casRemoveObject` are fenced only by lease admission.
- Harm at the MergeTree level, silent until the successor's next restart: phantom mutation from a client-failed `ALTER` (F1), `tmp_mutation_k` name collisions via the per-process `insert_increment` (F5), `removeCurrent` deleting the successor's version after a pause before `HEAD` (F10), missed dedup (F7, F9).
- Needs a ≥ 16 s stall after admission.
- Upstream ordering: `MergeTreeSink::commitPart` writes the dedup log before the part commit, so a plain crash can silently drop a retried insert (F8).
- Historical account: Now: detector (~100–150 lines) — `_files` keys whose LastModified (store clock) is after the successor's takeover and whose ETag it did not write; fsck flags `mutation_N` equal to a part's min block.
- Later: store table files as namespace refs using `ManifestEntry.inline_bytes` (no new wire fields; ~400–700 lines; one-way pool flag plus import, 26.6.4 readers would not see them).
- Details: docs/superpowers/cas/2026-10-12-late-request-audit/objects/files.md.
- Found by the late-request audit of base `d76b59f9295` (`altinity/antalya-26.6-20261008`) on 2026-10-12; harm is inferred from code unless marked verified.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 detector and fsck check land
- [ ] #2 decision on files-as-refs recorded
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
2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: no zombie-write detector or fsck _files check found (no 'zombie' hit in Pool/CasPlainObjects.cpp or Tools/ of cas-pr1); the task text carries an open decision and no later note. Changes: none. Would settle it: owner choice between the detector-only step and the files-as-refs move; the second needs a new pool format version with a compatibility path, which decision-4 allows but does not grant. Owner question: Land the ~100-150 line detector plus fsck check now and defer files-as-refs, or commit to files-as-refs (new pool format version with a compatibility path, decision-4)?
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the same-life hazard remains, but the proposed detector needs provenance, and its mutation-number test is only a heuristic.
Size: L -> XL (label updated). Estimate: 3–5 d advisory + 7–12 d refs.
Assessment: size L -> XL, estimate 3–5 d (bucket 1w), complexity high, risk medium -> high, certainty high.
Recommendation: rewrite the task: Scope advisory detection as a measured first step and record the storage decision separately.
Finding: Same-life late writes remain possible. CAS discards store timestamps, and a mutation-number match proves no writer identity.
Remaining work: First prototype the advisory check on an exact takeover incarnation. Capture store time from a response or token-matched observation of the takeover write, preserve optional metadata through CAS, and correlate by physical life, key and token with successor writes, including writes pending settlement. Bound the observer's work and attribution memory. Emit explicit incomplete/ambiguous coverage and rate-limited evidence, never a deletion input.
Links: No formal dependencies. Coordinate the versioned path with CAS-117. CAS-64 is adjacent parser classification work and does not settle provenance. Separate bounded diagnostics may qualify for stabilization after the evidence contract is agreed.
Owner questions: 1. Is best-effort advisory coverage sufficient for this release, or should the next format revision prevent late writes through file refs? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-370
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н2, gate G1: no silent wrong result or data loss).
What a user meets: A request already sent can be applied by the store after the lease is lost and a successor has taken over (catalog on `DROP`, `_files/`, the access probe, exact deletes).
Trigger and evidence: Mechanism found by reading the code; data loss was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: Detects late zombie writes to the namespace `_files/` and decides whether table files move to namespace refs. Other tasks of the item: CAS-343, CAS-486, CAS-385, CAS-454, CAS-456, CAS-371.
Needs: An experiment: a proxy delays a sent request beyond the lease, a successor takes over, the request is released, then `cas-fsck` must show no `dangling`. Owner decision: whether store-side protection is needed.
---
<!-- COMMENTS:END -->
