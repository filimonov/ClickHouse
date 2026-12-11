---
description: 'TLC results for the CAS pool lifecycle, FORGET protocol and conditional fence re-arm model.'
sidebar_label: 'CAS disk lifecycle TLA+ results'
sidebar_position: 20261211
slug: /superpowers/models/cas-disk-lifecycle-results
title: 'CAS disk lifecycle TLA+ results'
doc_type: 'reference'
---

# CAS disk lifecycle TLA+ results {#cas-disk-lifecycle-tla-results}

**Date:** 2026-12-11. **Verdict:** pass, every expectation met.

## What the fence generation layer checks {#fence-generation-layer}

A remount attempt trips the fence at step 0 and re-arms it at the end. A trip that lands in between
(an interference report, `forgetDisk`'s first trip, a renewal rescue) must not be undone by that
re-arm. Design: `docs/superpowers/specs/2026-12-11-cas-remount-rearm-keeps-later-trip-design.md`.

- `fgen` is the fence generation. Every trip and every re-arm bumps it.
- `RStep0` trips and records the generation it produced in `g0`. It is split from the loop check
  `RAttemptBegin`, because the C++ step 0 checks only `isVanished()`, not the terminal intent.
- `KTripInterference` trips in every state, inside an attempt too.
- `ConditionalRearm = TRUE`: `RReclaim` needs `lost /\ fgen = g0`; otherwise `RRearmRefused` ends the
  attempt and the worker retries. `FALSE` is the unconditional re-arm.
- `TripDuringAttemptSurvives == (tripped /\ rthread # "InAttempt") => lost`, where `tripped` records
  a trip after the current attempt's step 0.

## Run {#run}

```bash
TLC_JAVA_OPTS=-Xmx12g nice -n 10 docs/superpowers/models/run_disklifecycle.sh
```

TLC with the jar pinned by `tlc_temporal_gate.sh`, `-workers 1`. For a violation, the state counts
are at the point TLC stopped, not the full space.

| Config | Constants that differ from `main` | Expect | Result | States | Distinct | Depth | Seconds |
|---|---|---|---|---|---|---|---|
| `main` | none | green | green | 21,840 | 8,426 | 27 | 1 |
| `fence_cond` | `ConditionalRearm = TRUE`, `MaxInterference = 2` | green | green | 156,855 | 52,821 | 31 | 4 |
| `sab_uncondrearm` | `MaxGen = 2`, `MaxInterference = 1` | `TripDuringAttemptSurvives` | `TripDuringAttemptSurvives` | 421 | 194 | 7 | 0 |
| `sab_cond_notrip2` | `ConditionalRearm = TRUE`, `EnableTrip2 = FALSE`, `MaxInterference = 1` | `I1ForgetTerminal` | `I1ForgetTerminal` | 68,793 | 22,252 | 18 | 1 |
| `sab_notrip2` | `EnableTrip2 = FALSE` | `I1ForgetTerminal` | `I1ForgetTerminal` | 20,203 | 7,162 | 18 | 1 |
| `sab_unearnedfarewell` | `DrainGate = FALSE` | `I2EarnedFarewell` | `I2EarnedFarewell` | 6,971 | 2,680 | 12 | 0 |
| `sab_nogcselfexit` | `EnableGcSelfExit = FALSE` | temporal `GcExitsAfterVanished` | temporal `GcExitsAfterVanished` | 21,150 | 8,426 | 27 | 1 |
| `witness_refusedrearm` | `ConditionalRearm = TRUE`, `MaxInterference = 1` | `WNoRefusedThenRecovered` | `WNoRefusedThenRecovered` | 4,902 | 1,929 | 10 | 0 |
| `witness_joinwindowreclaim` | none | `WNoJoinWindowReclaim` | `WNoJoinWindowReclaim` | 12,715 | 4,606 | 14 | 1 |
| `witness_forgetdone` | none | `WForgetNeverDone` | `WForgetNeverDone` | 1,335 | 605 | 9 | 0 |
| `witness_racedreplaced` | none | `WNoRacedReplaced` | `WNoRacedReplaced` | 1,335 | 605 | 9 | 0 |

`main` sets `ConditionalRearm = FALSE`, `MaxGen = 6`, `MaxInterference = 0`, the unconditional re-arm
with no interference trips. `fence_cond` checks every invariant and property of `main` plus
`TripDuringAttemptSurvives` and `TrippedMatchesGeneration`.

## Counterexamples {#counterexamples}

`sab_uncondrearm`, the defect:

1. `KTrip`: the fence is lost, `fgen = 1`.
2. `RArm`, `RAttemptBegin`.
3. `RStep0`: `fgen = g0 = 2`.
4. `KTripInterference`: `fgen = 3`, `tripped`.
5. `RReclaim`: `lost = FALSE`, `Live`, the worker idle. The interference trip is gone.

`sab_cond_notrip2`, why trip#2 stays:

1. `KTrip`, `RArm`, `RAttemptBegin`: the worker passed the loop check.
2. `FStart`, `FCheckProceed`, `FIntent`, `FTrip1`: `fgen = 2`.
3. `RStep0`: `g0 = 3`, so FORGET's trip is older than step 0.
4. `RReclaim` succeeds: `Live`, `lost = FALSE`.
5. FORGET finishes with the fence open.

`witness_refusedrearm`: `KTrip`, `RArm`, `RAttemptBegin`, `RStep0` (`g0 = 2`), `KTrip` (`fgen = 3`),
`RRearmRefused`, `RAttemptBegin`, `RStep0` (`g0 = 4`), `RReclaim`: `Live`.

## Not modeled {#not-modeled}

- The fence word is one variable pair updated in one step, so the model cannot check the reader order
  (deadline first, then the word).
- A remount request is `lost`, as before: every trip lets `RArm` start the worker. A rescue trip with no
  scheduled remount is over-approximated.
- `KTrip` (renewal terminal result) is not gated on the worker parking the renewal driver, so it can land
  inside an attempt, which the C++ prevents.
- A trip after the re-arm compare-and-swap but before `noteRemounted` is not separate: `RReclaim` does both.
- The bounds: `KTrip` and `RAttemptBegin` need `fgen < MaxGen`; `KTripInterference` fires at most
  `MaxInterference` times.
