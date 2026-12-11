# CAS remount: the re-arm of the mount fence must not undo a later trip

Status: draft 3, 2026-12-11. Code references are of `9bd0ed0ef89b` (worktree
`/home/mfilimonov/workspace/ClickHouse/cas-pr3011-rework`, branch
`fix/antalya-26.8/cas-precommit-superseded-build`), where step 0 of every remount attempt already trips the
fence. Paths are relative to `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.
`R` = `Pool/CasMountRuntime.cpp`, `P` = `Pool/CasPool.cpp`, `L` = `Pool/CasRefLedger.cpp`.

## Decision {#decision}

A remount attempt re-arms the mount fence only if no trip landed since the attempt's own trip at step 0.

- The latch and the fence generation become one atomic word. Trip and re-arm are transitions of that word.
- The remount re-arm is one strong compare-and-swap from the exact value step 0 produced. A trip in between
  makes it fail; the fence stays closed.
- A refused re-arm ends the attempt as failed. The remount worker retries it.
- `forgetDisk` keeps its second trip after the worker join.

No new lock, setting, error code or on-store format.

## Defect {#defect}

`CasMountRuntime::armMountFence` (`R:227-242`) bumps `fence_generation`, then stores `mount_fence.lost = false`
unconditionally. Nothing orders a trip against a running attempt.

1. Attempt N: step 0 trips the fence (`P:1537`).
2. A flush classifies a conflict as foreign and calls `Pool::reportImpossibleInterference` (`L:4570-4597`,
   `L:4667-4694`; other sources `L:3147`, `L:3528`, `L:4324`). It trips and schedules a remount (`P:2023-2024`).
   It takes no `remount_mutex`. Quiescence detaches runtimes without joining flush leaders (`L:2242-2270`).
3. N's `armMountFence` (`P:1786`) reopens the latch; `noteRemounted` publishes `Live`.
4. Writes are admitted until attempt N+1 reaches step 0, though the interference policy asked for a closed
   mount (`Pool/CasPool.h:1004-1010`).

### Trip sites during an attempt {#trip-sites}

| Site | Can land after step 0, before the re-arm |
|---|---|
| `P:1537`, the attempt's own step 0 | Defines the boundary. Attempts are serialized by `remount_mutex` (`P:1517`). |
| `P:2023`, interference | Yes. |
| `P:1367`, `forgetDisk` first trip | Yes. |
| `P:1385`, `forgetDisk` second trip | No: after the worker join (`P:1377`). |
| `R:392`, terminal renewal result | No in practice: the worker parks the renewal driver before the attempt (`R:893-912`); a direct renewal is refused under background ownership (`R:419-422`). |
| `R:406`, terminal result while stopping | Yes while stopping. Not at startup. |
| `R:750`, worker start failure | No: workers are joined before this trip (`R:728-751`). |
| `R:859`, renewal-loop rescue | Yes: driver ownership can be returned before the throw (`R:662-667`, `R:842-859`). |
| `P:340`, public forwarder `Pool::tripMountLost` | Only if called; no other production caller. |

No trip is caused by a healthy attempt itself: `startRenewer` finishes without a result (`R:472-494`); the redo
runs as `RemountCall` and returns to `Parked` (`R:652-662`, `R:681-689`); a terminal redo fails the attempt before
the re-arm (`R:616-617`). So the conditional re-arm does not fail healthy attempts.

## Design {#design}

### One state word {#state-word}

`std::atomic<uint64_t> fence_state` replaces `mount_fence.lost` and `fence_generation`. Bit 0 is the latch
(`1` = lost). Bits 1-63 are the generation.

| Operation | Transition | Orders |
|---|---|---|
| trip | CAS loop: `(g, any)` to `(g + 1, lost)`; returns the new word | `acq_rel` success, `acquire` failure |
| first arm, `Pool::open` (`P:1063`) | CAS loop: `(g, any)` to `(g + 1, armed)` | same |
| remount re-arm | ONE `compare_exchange_strong`: `(g0, lost)` to `(g0 + 1, armed)`, `g0` from step 0; never refreshed or retried | same |
| `fenceGeneration` | `state >> 1` | `acquire` |
| latch | `state & 1` | `acquire` |

- The initial word stays permissive: generation 0, armed (`Pool/CasMountRuntime.h:140-143`, `:563-570`).
  The first arm runs before the pool is returned and before workers start (`P:637-658`, `P:1060-1077`), so it
  stays unconditional.
- The generation is incremented modulo 2^63. Equality comparisons could alias only after 2^63 transitions
  inside one admission: not reachable.
- Callers keep capturing a generation and validating it later (`Backend/CasRequests.cpp:396`, `:510`;
  `P:693-702`).

### Readers validate the word after the deadline {#reader-order}

The re-arm writes the new deadline, `server_uuid` and `writer_epoch` before its CAS (`R:229-231`). A refused CAS
leaves them written. A reader that loaded the old armed word, stalled across step 0, and then read the new
deadline would pass with a dead generation.

Rule for `mayMutate`, `admit` and `checkFenceOrThrow` (`R:103-107`, `R:151`, `R:161-175`): read the deadline
first, then load the word with `acquire` and check latch and generation. Step 0's trip precedes the deadline
store in program order, so a reader that sees the new deadline also sees the trip.

`setMountDeadline` (renewal) does not touch the word (`R:620-626`). Nothing reads `server_uuid` or
`writer_epoch` of the fence as authority while the latch is closed.

### Refused re-arm {#refused-rearm}

At "arm_fence" (`P:1784-1794`):

- CAS succeeds: `noteRemounted`, return true.
- CAS fails: do not publish `Live`. Log the outcome "re-arm refused: the fence was tripped during the attempt",
  return false.

What happens next:

- **Worker attempt.** On false the worker backs off (1 to 30 s) and retries without advancing
  `remount_handled_generation` (`R:877-891`, `R:919-948`). A trip with no scheduled remount (rescue, `R:859`)
  is therefore retried too. Stop or terminal intent ends the loop, with the fence closed.
- **Synchronous attempt** (no workers, tests): no automatic retry (`P:1069-1077`). The fence stays closed.
- **Left behind:** the published epoch, the parked renewer and the detached runtimes. All are safe for the next
  attempt: replacing the renewer is allowed from `Parked` (`R:452-458`); detached runtimes are marked superseded
  (`L:2262-2267`). The next claim may wait for the full token-stability observation, because this attempt's
  claim is durable (`Pool/CasServerRoot.cpp:1103-1137`, `:1228-1236`, `:1298-1317`).
- **Repeated trips or a persistent fault** retry indefinitely with capped backoff, as any failing attempt does.

### `forgetDisk` keeps the second trip {#forget}

The worker can pass its terminal check, then `forgetDisk` trips, then step 0 trips and captures the newer word.
The CAS then succeeds and reopens the fence. `isVanished` ignores the intent (`R:903-912`, `R:983-988`). The
existing regression drives this order (`src/Disks/tests/gtest_cas_forget.cpp:439-466`). The second trip at
`P:1385` stays required.

### Known residuals {#residuals}

- **Trip after a successful CAS, before `noteRemounted`.** Lifecycle can read `Live` with a closed fence
  (`P:1792-1794`, `R:1011-1042`). Admission is protected; the lifecycle row is wrong until the next attempt. With
  a rescue trip and no scheduled remount it stays wrong. Existing behaviour, not addressed here.
- **Rescue liveness.** The rescue exit ends the renewal thread for good (`R:849-862`). A later successful remount
  buys one TTL; periodic renewal does not come back. Existing behaviour, not addressed here.

## Unchanged {#unchanged}

- `CASMountLeaseLost` and remount events are counted as today.
- `arm_mount_fence_interposition_hook_for_test` keeps its place, now before the CAS.
- `Fence` (`Backend/CasFence.h`) and all users of `fenceGeneration` keep their interface.
- Persisted `CreatorFence::fence_generation` keeps its full-width codec (`Formats/CasRefCatalogFormat.cpp:160`,
  `:228`, `:266`). Catalog rows are compared as whole values across actors (`Formats/CasRefCatalogFormat.h:53-59`,
  `:73-81`; `Pool/CasRefCatalog.cpp:874-877`), so the stored number must keep its meaning: the generation still
  starts at 0 and grows by one per trip and per arm. Creator liveness uses the writer epoch, not this field
  (`L:1618`).

## Rejected {#rejected}

- **Serialize trips and the re-arm under `driver_mutex`.** Viable: interference callbacks run after their state
  locks are released, and `scheduleRemount` already takes `driver_mutex`. Rejected because
  `DriverLease::finish` trips while holding it (`R:374`), so it needs a locked and an unlocked trip, and every
  reader still sees two atomics.
- **Compare the generation, then store the latch.** A trip between the two is undone.
- **Open the latch, then re-check and close again.** Leaves an instant in which an admission passes after a trip.
- **Check only the remount-request generation.** Misses trips without a scheduled remount (`R:859`).

## Tests {#tests}

Unit tests, suite prefix `CAS`, no sleeps, every order forced by hooks:

1. Update `CASFenceGeneration` hook test (`src/Disks/tests/gtest_cas_fence_generation.cpp:190-225`): inside the
   hook the generation is still the lost step-0 generation; after the CAS it is `+1`.
2. `CASFenceGeneration.TripBeforeTheRearmCasKeepsTheFenceClosed` and
   `CASFenceGeneration.TripAfterTheRearmCasClosesTheFence`: one trip, one conditional re-arm, both orders forced.
   Both end lost. Generation delta: `+1` when the re-arm is refused, `+2` when it succeeds and the trip follows.
3. `CASFenceGeneration.ReaderThatSawTheNewDeadlineSeesTheTrip`: reader order deadline, clock, word; the
   injected clock callback (today called before the deadline read, `R:165-166`) moves between the deadline read
   and the word load and is the seam. Schedule: the fence is armed at generation `g`; the reader reads the
   deadline after step 0 and the refused re-arm wrote the new one; in the clock callback nothing else happens;
   the reader then loads the word and must see the trip and refuse. Under the old order (word first) the same
   schedule loads the armed word before step 0 and passes with the new deadline, so the test is red on it.
   `admit` uses the sampled deadline in its existing overflow-safe budget check and validates the word before
   returning `Ok`. `writesPausedSinceBootMs` (`R:190-199`) and `renewalLive` (`R:546-555`) only switch to the
   latch bit.
4. Pool level, real pool, fake clock: a one-shot interference report while attempt N is parked before the re-arm.
   Assert N returns false, `mountRequests().admit().admitted()` is false between attempts, and the worker recovers
   and ends writable without another `scheduleRemount`. The fixture at `src/Disks/tests/gtest_cas_pool.cpp:4314-4319`
   uses a fake callback and is not enough.
5. A trip with no scheduled remount during a worker attempt: the worker retries and recovers.
6. `forgetDisk` both orders: the trip lands after step 0 (re-arm refused); the trip lands before step 0 (re-arm
   succeeds, the second trip closes it). Extend `gtest_cas_forget.cpp:439-466`.
7. Stay green: `gtest_cas_fence_generation.cpp`, parked-redo success and failure (`gtest_cas_pool.cpp:4928-4996`,
   `:5321-5375`), `LeaseLossHasOneOperationalOwner`, `LiveForgetDoesNotCountOperationalLeaseLoss`,
   `CASForget.ForgetReLatchesFenceAfterAReclaimReachesArmMountFence`.

Gates: release `CAS*`, full ASan + UBSan `CAS*`, changed tests 200 repeats under CPU load.

## Model {#model}

No model checks a trip during a running attempt (`tmp/pr3011-ci/consult/tla-survey.md` in the master worktree).
`CaDiskLifecycle.tla` has the latch, the worker `InAttempt` and an ungated `KTrip`, but `RReclaim` reopens
unconditionally (`:194-199`). Extend it:

- generation `fgen`; every attempt's step 0 is its own action (`RStep0`, after the loop check `RAttemptBegin`),
  trips and records `g0`, so a retry compares against its own step 0; trips bump `fgen`;
- `KTripInterference`: closes the latch and requests a remount, enabled in every state;
- `RReclaim` enabled only when `fgen = g0` and the latch is lost; otherwise the attempt fails and the worker
  retries;
- invariant `TripDuringAttemptSurvives`: a trip after an attempt's step 0 leaves the latch closed when that
  attempt ends; the history flag resets at the next step 0, so a later attempt may reopen the fence;
- sabotage `SabUnconditionalRearm` (current behaviour) must violate it; a witness shows the trace is reachable.

`CaCasMountCore.tla` claims and opens in one step (`:625`, `:650-655`) and is not the base.

Result (`docs/superpowers/models/CaDiskLifecycle_RESULTS.md`): `CaDiskLifecycle_fence_cond.cfg` green with
liveness; `_sab_uncondrearm.cfg` violates `TripDuringAttemptSurvives` (step 0, interference trip, unconditional
re-arm); `_sab_cond_notrip2.cfg` violates `I1ForgetTerminal`, so the second `forgetDisk` trip stays required;
`_witness_refusedrearm.cfg` reaches a refused re-arm followed by a successful retry; every older config keeps
its verdict. Not modelled: reader order, the post-CAS lifecycle residual.
