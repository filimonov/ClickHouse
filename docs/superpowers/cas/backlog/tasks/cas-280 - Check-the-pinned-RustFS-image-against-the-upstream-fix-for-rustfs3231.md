---
id: CAS-280
title: "Qualify the pinned RustFS image for long soak runs"
status: To Do
assignee: []
created_date: '2026-07-13'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'area:tooling'
  - 'complexity:small'
  - 'confidence:plausible'
  - 'origin:soak'
  - 'impact:operability'
  - 'upstream:unverified'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:1d'
dependencies: []
references:
  - utils/ca-soak
  - 'https://github.com/rustfs/rustfs/issues/3231'
priority: low
type: task
ordinal: 347000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The soak image has not been qualified against an upstream RustFS issue.

**Why.** Earlier RustFS runs returned false 404s and retained overwritten versions under load.

**Goal.** Check the fix ancestry and run a merge-heavy soak before deciding what to do with the reaper.

**Details.**
- RustFS returned false 404s under load and kept overwritten versions (rustfs#3231), which capped merge-heavy full-scale runs and the 4 h chaos soak. The earlier review attributed protection to the clamp and destruction suppression; this is not a general guarantee of safety. Upstream reports it fixed, but the ca-soak configs previously pinned `rustfs/rustfs:1.0.0-rc.3` (ten pins under `utils/ca-soak`). The image has not been checked against the fix. There are now eleven pins, all `rustfs/rustfs:1.0.6`. The ~400x physical-footprint figure blamed on it holds only for many-tiny-object soaks; do not generalise it.
- Provenance: BACKLOG/formats-and-storage.md [F2 / rustfs#3231]; absorbs u06's dropped [physical-footprint amplification]. Verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild).
- Update 2026-11-21: The ten ca-soak pins at that date were already on rustfs/rustfs:1.0.6. Remaining scope: compare 1.0.6 with the fix for rustfs#3231, record it in RUN_HISTORY.md, run one full-scale merge-heavy soak on 1.0.6, retire or wire the orphan reaper accordingly.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The pinned version is compared with the version that carries the fix, and the result is recorded in `RUN_HISTORY.md`
- [ ] #2 If a fixed image exists, the pins move to it and one full-scale merge-heavy soak runs clean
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
First recorded: 2026-07-13 (45a6c8ee2b6, by 'F2 / rustfs#3231')

Merged from u19b-soak (merge into CAS-280): While the pinned RustFS still retains overwritten versions, long chaos soaks need the orphan reaper. Launched as `docker exec … orphan_reaper.sh` it dies on the first chaos RustFS restart, after which the leak grows until the disk watchdog stops the run. The fix recorded on 2026-07-09 (a host-side loop calling `orphan_reaper.sh <dir> --once` every 120 s) was applied by hand once and never wired: `utils/ca-soak/scripts/run_24h.sh` does not launch the reaper at all. If a fixed RustFS image removes the leak, retire the reaper instead.

2026-11-17 (historical; the ca-soak pins later moved to 1.0.6): https://github.com/Altinity/ClickHouse/pull/2876 (merged into antalya-26.8, 2026-11-17, by k-morozov) moves CI from RustFS 1.0.0-rc.3 to the stable 1.0.6: the CAS-over-S3 stateless tests and the RustFS-backed integration tests. Verified there: archive checksum, server start in the CI environment, object writes and reads, conditional delete with a matching and a mismatching ETag; the full suites were not run locally. Not covered by that PR and still open here: the pins under utils/ca-soak (cas-gc-rebuild) still name rustfs/rustfs:1.0.0-rc.3; whether 1.0.6 carries the fix for rustfs#3231 (false 404 under load, retained overwritten versions) is not checked; no full-scale merge-heavy soak has run on 1.0.6. Next step: move the ca-soak pins to 1.0.6, run the soak, record the result in RUN_HISTORY.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: utils/ca-soak (master tree): all 10 rustfs/rustfs: pins now read 1.0.6, not 1.0.0-rc.3. What remains is unchanged: whether 1.0.6 carries the fix for rustfs#3231 is not recorded anywhere, no full-scale merge-heavy soak on 1.0.6 is in RUN_HISTORY.md, and run_24h.sh still does not launch orphan_reaper (per task note).. Changes: impact:operability; description: Update paragraph appended. Pointers stale: Description says the ca-soak configs pin rc.3 (ten pins): they now pin 1.0.6. Task note of 2026-11-17 says the pins still name rc.3: also out of date.. Upstream: unverified.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: the upgrade shipped in the stand and 26.8 CI, while upstream ancestry and workload qualification are open.
Size: S (unchanged). Estimate: 4.5–7 h + soak.
Assessment: size S, estimate 4.5–7 h (bucket 1d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: qualify the pinned image on an isolated merge-heavy stand and use the result to decide the reaper's disposition.
Finding: All ten soak pins use 1.0.6. Fix ancestry and physical cleanup under load remain open. The age-based reaper needs proof.
Remaining work: Resolve the issue's exact upstream fix commit(s), verify inclusion in the source tag and map that release to the image digest. Record both pin and provenance in `scenarios/RUN_HISTORY.md`. Add a focused same-key overwrite regression using conditional PUT and exact HEAD/GET, with payloads on both sides of the historical inline threshold. Track physical bytes or retained incarnations after quiescence separately from S3-visible object counts.
Links: No hard task dependency. Reuse CAS-507 profile evidence and coordinate shared long-run capacity with CAS-221. CAS-497 exercised an independent cleanup issue on 1.0.6. A verified reaper retirement can be one small tooling commit after qualification.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-280
---
<!-- COMMENTS:END -->
