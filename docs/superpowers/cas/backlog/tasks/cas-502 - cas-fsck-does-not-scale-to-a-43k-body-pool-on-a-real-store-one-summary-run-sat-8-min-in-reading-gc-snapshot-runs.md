---
id: CAS-502
title: Speed up fsck on pools with many objects
status: To Do
assignee: []
created_date: '2026-11-19 10:38'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:medium'
  - cas
  - fsck
  - performance
  - cloud
  - 'area:fsck'
  - 'complexity:medium'
  - 'impact:operability'
  - groomed-20261121
  - grooming-20261121-changed
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - 'confidence:solid'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2w'
  - 'ga-20261122:blocker'
  - 'ga-gate:G4'
dependencies: []
priority: high
type: bug
ordinal: 607000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The checker can take many minutes or hours on a real object store.

**Example.** On GCS, a summary scan remained in `reading gc snapshot runs` for over 8 minutes.

**Goal.** Find the slow phases and make large-pool scans practical.

**Details.**
- Historical task detail and provenance follow:

Real GCS, pool `ca_live_20260902_r1` (43,227 bodies, 43k manifests). (1) `cas-fsck --detail` checks stale edges over one connection, about 0.29 s per manifest: about 3.5 h for this pool (killed after 27 min). (2) `--verify-intents` verifies one intent at a time (about 200 ms each on GCS: 8.8k requests took 14.7 min on a smaller pool). (3) After 33 GC rounds a SUMMARY `cas-fsck --timeout 1800` sat more than 8 minutes on the line `reading gc snapshot runs — 36691 objects, 65536 pages` at 0.9 % CPU and was killed after 12 min 43 s; the same command before the GC rounds finished in 2 min 23 s (845 condemned rows; that phase line never printed). 65,536 pages for 36,691 objects looks like a cap or a power-of-two default; unknown whether it was waiting on the network or idle. To do: reproduce on a pool with tens of thousands of condemned rows (a local store with injected latency is enough), find where it waits, make the three passes concurrent on the tool's I/O pool. Evidence: `tmp/intents/cloud/round2/gcs/ca_live_20260902_r1/A6_fsck_after_gc.log`, `A4_fsck.log`. The pool itself was deleted after the run.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: Progress/tick lines and failure naming shipped (PR 2941, notes). The only bounded pool in `Tools/CasFsck.cpp` is `io_pool` for `removeLegacyMarkers` (`:2060`); retired-body HEAD, intent and manifest passes show no concurrency. Left: Bounded parallel reads for the serial HEAD/intent/manifest passes; time-based tick.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:09
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Tools/CasFsck.cpp:629 and :665 read gc state and seal under 'reading gc snapshot runs'; :715 reports progress every 65536 rows, so '65,536 pages' may be that counter, not a cap. Changes: area set to fsck; size unset -> medium (M): reproduce, then make three passes concurrent; impact:operability; type unset -> bug: fsck does not finish on a 43k-body pool. Size: M. Would settle it: reproduction on a pool with tens of thousands of condemned rows to find where the summary run waits.
---

author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21 (addendum): added risk:low, confidence:solid.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 4.5–7 d + stand.
Assessment: size M, estimate 4.5–7 d (bucket 2w), complexity medium, risk low -> medium, certainty high.
Recommendation: do now: Add phase progress and reproduce the summary delay, then parallelize the confirmed serial read paths with a bounded request budget.
Finding: The 65,536 pages label means rows. The silent serial HEAD and intent pass is a credible source of summary delay.
Remaining work: First emit phase starts, ends and elapsed-time progress with correct row, object, run and request units. Separate snapshot stream, retired body HEAD, pending intent validation/reread, manifest reads and verified intents. Reproduce both a fixed multi-shard seal over 65,536 rows and tens of thousands of present pending bodies under injected latency.
Links: Reuse CAS-501's large migrated-pool fixture. Coordinate incomplete verdicts with CAS-9 and live stale-edge validation with `tmp/intents/wave6/WAVE6.md:3`. The progress-label fix can be a small stabilization commit.
Owner questions: 1. Should a read cap initially be opt-in at one by default, or should the release select a bounded parallel default after GCS qualification?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-502
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б4, gate G4: pool is operable and verifiable).
What a user meets: `cas-fsck` on a real pool takes hours or does not reach a verdict, and a partial run exits with code 0.
Trigger and evidence: Observed (GCS 2026-11-19, 43,227 bodies): the summary took 2 min 23 s before GC, hung for 8+ min after GC and was killed at 12 min 43 s; `--detail` takes 0.29 s per manifest, about 3.5 h for 43k, killed at 27 min; `--verify-intents` took 14 min 43 s for 4,393 intents. In July: a 29 GiB pool, code 159 with no result after 731 s (CAS-140). Progress reporting by phase is already fixed; the speed is not.
Workaround today: Run `--namespace` and `--partial` in pieces; there is no overall verdict.
This task's part: Part 2 of the task: `cas-fsck` speed on a 43k-body pool, sized 2-3 d. Other tasks of the item: CAS-140, CAS-9, CAS-124.
Needs: Just the work.
---

author: measurement-20261122
created: 2026-11-22 18:03
---
Measurement 2026-11-22 (same stand and pool as the CAS-501 note; report tmp/intents/measure/l3/RESULT.md), read from the new per-phase progress lines. With no added delay: summary 22.9 s, --detail 22.8 s, --verify-intents 40.3 s; the dominant phase in every mode is the head-check of retired bodies: 17.2 s for 33k bodies (1,930 per second), then 'verifying blob intents' 17.8 s (1,870 per second). At an 80 ms round trip the head-check runs at 6.1 bodies per second, about 163 ms per body (two round trips each, serial): about 93 minutes for this pool's summary scan; 'walking refs' takes 161.7 s for 15 live refs (0.7 s locally); verify-intents 12.2 intents per second (about 39 min for 28k). So the scan time on a real store is the serial per-body HEAD: the candidate for bounded parallelism. Longest silent stretches at 80 ms: 161.7 s in 'walking refs', 40.8 s between head-check ticks, 163 s before the first intent tick: the ticks are by item count and too sparse at 160 ms per item (a time-based tick would help). A scan cut by --timeout 200 --partial exits 1 with TIMEOUT_EXCEEDED and a partial=1 summary line, and the soak harness records it as a skipped gate. Defect seen: the deadline error text names the NEXT phase, not the running one ('checking pending rows' during the head-check; 'reading blob intents' during 'verifying blob intents').
---

author: Claude
created: 2026-11-24 20:18
---
Partly delivered in PR 2941, merged into antalya-26.8 on 2026-11-24 as 5d403850d26: progress only. Commit c3edc7a7380 'Print start, tick and end lines per cas-fsck phase, with units' gives each request-heavy phase a start line, ticks by item count and an end line with count, unit and seconds. Commit ca228d7e1a4 makes a cut-short scan fail and names the running phase. Commit 0ffffdf9a49 stops a false error from a `_ckpt` GC just removed. Remains: bounded parallel reads for the serial retired-body `HEAD`, intent and manifest passes (the speed part), and a time-based tick.
---
<!-- COMMENTS:END -->
