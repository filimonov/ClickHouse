---
id: CAS-49
title: Update the historical GC review with the fix
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-23 00:50'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'area:docs'
  - 'complexity:trivial'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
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
  - 'estimate:1h'
dependencies: []
references:
  - docs/superpowers/cas/fable-review-triage.md
priority: low
type: docs
ordinal: 59000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Update the historical review of a GC worker lifetime bug.

**Why.** The review still presents the old use-after-free as open.

**Goal.** Record the fix and retain the historical analysis.

**Details.**
- `docs/superpowers/cas/fable-review-triage.md#b1` still describes the `~Gc`/`meta_pool` use-after-free as open; it was fixed by the `GcMetaWriter` extraction (`7a376f141d3`, 2026-08-24; `7f932d31352` on antalya-26.6), after the triage was written against `d26abf94dfc`. Add a closing note to the B1 section; the historical analysis stays.

- Provenance: BACKLOG/gc.md [gc-confirmed-meta-delete-etag-race] UAF note; the deferred docs pass is closed.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 fable-review-triage.md B1 carries a closing note naming `7a376f141d3` / `7f932d31352`
- [x] #2 Reference the etag-at-delete race and its resolution in CAS-30; it was previously described as open.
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

Identifier trace: the earliest docs mention of `meta_pool` is 2026-07-10 (2b205eb54e6); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep in docs/superpowers/cas/fable-review-triage.md for 7a376f141d3, 7f932d31352 and GcMetaWriter: no hits, so the B1 closing note is not written. Changes: label quick-win.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS (unchanged). Estimate: 35–50 min.
Assessment: size XS, estimate 35–50 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Add a dated closure to B1 and update acceptance criterion 2 to cite the separately resolved marker race.
Finding: B1 still needs a closure note. CAS-30 already closed through an adoption rule change, and intent HEAD removed the worker.
Remaining work: Add a dated note immediately below the B1 heading naming the extraction and release port, then link CAS-30 and state its shipped resolution and the intent-line removal. Preserve the historical analysis and snapshot label. A documentation link and diff review cover the edit. Existing product tests supply evidence for the historical note. Keep GC code and the on-store format outside this patch.
Links: CAS-30 is the separately completed protocol change. CAS-497 tracks a separate legacy marker leak observation. No predecessor or unblocker. Suitable for one stabilization documentation commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-49
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, `fable-review-triage.md` B1 has a closing note with both fix commits and the resolution in CAS-30.
<!-- SECTION:FINAL_SUMMARY:END -->
