# CAS GC baseline rebuild aligned with the regular round {#rebuild-aligned}

Code read in the worktree `cas-pr1` at `6ecbefac7c3d`. Nothing was built or run: every claim is from reading.
`CAS/` is `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. Short names: `Gc.cpp` = `CAS/Gc/CasGc.cpp`,
`Gc.h` = `CAS/Gc/CasGc.h`, `InDegree.cpp` = `CAS/Gc/CasBlobInDegree.cpp`, `Rules.cpp` = `CAS/Gc/CasIntentRules.cpp`,
`Sweep.cpp` = `CAS/Gc/CasOrphanManifestSweep.cpp`, `Janitor.cpp` = `CAS/Gc/CasNamespaceJanitor.cpp`,
`Reconciler.cpp` = `CAS/Gc/CatalogLifecycleReconciler.cpp`, `Sched.cpp` = `CAS/Gc/CasGcScheduler.cpp`,
`Ref.cpp` = `CAS/Pool/CasRefProtocol.cpp`, `Ckpt.cpp` = `CAS/Pool/CasRefCkpt.cpp`, `Pool.h` = `CAS/Pool/CasPool.h`,
`Seal.cpp` = `CAS/Formats/CasFoldSealFormat.cpp`, `State.cpp` = `CAS/Formats/CasGcStateFormat.cpp`.
It supersedes `docs/superpowers/specs/2026-12-05-cas-gc-rebuild-as-leader-round-design.md` where the two conflict.
The trigger, the refusal rules and the removal of the offline tool stay as that document states them.

## Decision {#decision}

- One implementation of GC. The rebuild stops being a round of its own. It becomes a reset of the baseline, followed
  by ordinary rounds.
- A life with no cursor is counted from its state, not from its first record: owners alive at a cut fixed at
  planning, one `+1` per owner. Every pool uses this path for every new table. The rebuild adds no second path.
- `SYSTEM CAS GC REBUILD` writes two objects: a fold seal that counts nothing (no runs, no condemned rows, the
  holds of the previous seal) and a `gc/state` that names it. Regular rounds then count each life.
- The reset is durable and the count is resumable: per life, across rounds, leaders and restarts. No time limit.
- A life that cannot be counted stays uncounted with a hold and a reason. The round continues. Nothing is refused.
- An uncounted life closes the frontier gate, so every delete of the round is off (8 sites, enumerated below).
- A lost or undecodable `gc/state` needs one conditional write that installs a normal state with a normal lease.
- Deleted at the last stage: `rebuildBaselineUnlogged` and its wrappers (about 965 lines), the `ReplayOwners`
  phase, `RebuildReport`, five event counters, the baseline guard, most of six test files.
- Failure asymmetry that drives each choice: a missing live edge deletes data on a later removal; an uncounted
  life only delays reclaim. Every unclear case leaves the life uncounted.
- Price: reclaim is off pool-wide from the reset until every life is counted, and the reset cannot be undone.

## What changes for an operator {#operator}

| | Today | After |
|---|---|---|
| Command | `SYSTEM CAS GC REBUILD [FORCE] <disk>`, answers `Queued` | Same |
| Who may run it | The lease holder; any server when `gc/state` is absent or undecodable | Same |
| What the tick does | Replays every life, writes a full baseline, one commit | Writes the reset seal and `gc/state`; counts nothing |
| When the baseline is complete | When that round commits | When a regular round reports `is_frontier_complete = 1` |
| Duration bound | `cas_gc_rebuild_time_budget_sec` (removed) | None; progress survives restarts |
| Unreadable manifest of a committed part | The rebuild refuses; the old state stays | The life is held; the reset stays; reclaim is off until repair |
| Deletes during the rebuild | None | None until every life is counted |
| Rows in `system.cas_gc_log` | One `Rebuild` round | One `Rebuild` round (the reset), then `Scheduled` rounds |
| Progress | Phase `ReplayOwners` | Round metrics `namespaces_uncounted`, `namespaces_first_counted` |
| `GCStateRebuild` row in `system.cas_log` | One, with replay counters | One, for the reset, without replay counters |

"Finished" is one check: the newest committed round after the `Rebuild` row has `namespaces_uncounted = 0` and
`is_frontier_complete = 1` (`Gc.cpp:4772`). A held life shows in `system.cas_gc` as any hold does, with its reason.

## The one intake for an uncounted life {#intake}

A life is uncounted when the adopted seal has no cursor for it: no row, or a row with cursor `0-0`.
Today such a life is walked from `{life_epoch, 1}` (`Gc.cpp:3365-3366`). The first count replaces that walk.

### Steps {#intake-steps}

1. Grounding. `chooseRecoveryGrounding` already runs for every life (`Gc.cpp:3320`). It gives the base
   (`checkpoint_snapshot_id`, or none) and `walk_from` (`Ckpt.cpp:44-55`). No usable `_ckpt` leaves the life
   unproven, as today (`Gc.cpp:3342-3361`).
2. Base. With a snapshot: `readCheckpointSnapshotBase`, 2 or 3 GETs (`Ref.cpp:1127-1209`). Without: empty state.
3. Cut. `planRefStops` starting at `walk_from` fixes the stop `S` by exact GETs before any manifest is read
   (`Gc.cpp:2304-2404`). The writer keeps appending; records above `S` are not chased.
4. Replay. Records in `(base, S]` are applied to a `RefReplayBuilder` (`Ref.cpp:697-736`). No manifest is read.
5. Releases in the tail (recommended, [question 1](#open-questions)). For each `RemoveCommitted` or
   `RemovePrecommit` in `(base, S]` whose manifest is not owned at `S`: `foldManifestEdges` with sign `-1`.
   It emits the removals and the manifest cleanup entry (`Gc.cpp:1825-1826`). A 404 is skipped silently
   (`Gc.cpp:1766-1768`): no `+1` for that part was ever merged, so nothing needs mirroring.
6. Owners. For each committed owner and each live precommit at `S`: `foldManifestEdges` with sign `+1`.
7. Seal. The life's deltas are staged whole; the cursor becomes the greatest applied id (`S`, or the base id when
   no record follows it). A terminal state records cleanup evidence, as the fold of that record does
   (`Gc.cpp:4191-4205`). The cursor and the deltas reach the seal through the single site the walk uses
   (`Gc.cpp:3763-3764`).

An empty life (no base, first key absent, no witness) is proven with cursor `0-0`, as today (`Gc.cpp:3435-3457`).

### Requests per life {#intake-requests}

`R = B + (T + 1) + O + X`

| Term | Meaning | Bound |
|---|---|---|
| `B` | Base objects | 0 without a snapshot, else 2 or 3 |
| `T + 1` | Records above the base, plus the absent key that ends the chain | Writers snapshot past 256 logs or 1 MiB (`Pool.h:303-304`); not a hard bound |
| `O` | Manifests of owners alive at `S` | Parts of the table |
| `X` | Manifests removed in the tail and unowned at `S` | `<= T` |

The `_ckpt` read is shared with `readCheckpointWitnesses` (`Gc.cpp:1830-1941`). An empty life costs 1 GET.
A new table without a snapshot costs what today's walk costs: the same logs and the same distinct manifests.

### Records above the cut {#above-cut}

The next round folds them as ordinary deltas from cursor `S`. Logs above `S` cannot have been cleaned:
`planRefCleanup` deletes only logs at or below the sealed cursor (`Ref.cpp:866-897`).

### Parts removed below the cut {#removed-below}

| Where the removal record is | Manifest | Blob bodies |
|---|---|---|
| In the tail `(base, S]`, manifest present | Cleanup entry from step 5; deleted after the commit by site 5 when the round is not suppressed | Step 5 touches them; at zero they get a row and follow the intent pipeline |
| In the tail, manifest already gone | Nothing to do | See the last two rows |
| Below the base | Orphan manifest sweep | The sweep's nomination retires each entry (`Sweep.cpp:1013-1023`); then the intent pipeline |
| Anywhere, round suppressed | The cleanup entry is not executed (`Gc.cpp:1568-1569`); the sweep takes it later | The row from step 5 is durable in the runs |

Orphan sweep rules for such a manifest, and their latency:

- The life needs a coverage row with no hold (`Sweep.cpp:459-483`). An uncounted life retains everything.
- For a life the catalog names, the sealed cursor must be in a strictly higher writer epoch than the build
  (`Sweep.cpp:495-500`). On a server that neither restarts nor remounts, this never becomes true.
- The build must be under the floor (`Sweep.cpp:537-549`). A life with no catalog row is gated by the floor only
  (`Sweep.cpp:806-819`).
- Then: one pass per `orphan_manifest_sweep_interval_sec` (3600), 1000 keys listed and 100 manifests deleted per
  round. 10,000 eligible manifests take 100 rounds: 100 minutes at `gc_interval_sec` 60.

Bodies that can stay unaccounted, enumerated:

| Case | Reachable by | Outcome |
|---|---|---|
| Part removed below the base, manifest present | A reset; a new life that passed 256 logs before its first count | Accounted when the sweep rules above hold |
| Row `pending` with an intent at the reset | A reset | The intent sweep adopts the orphan intent (`InDegree.cpp:831-868`) |
| Row without an intent at the reset, manifest gone | A reset | No object names the body. It leaks. Today's rebuild has the same class (`Gc.cpp:6460-6461`) |

A new life never reaches the last two rows: nothing deletes its manifests before its first count.
The sweep's row is written by the same commit that precedes the delete (`Gc.cpp:1643-1689`).

### All-or-nothing per life {#all-or-nothing}

A life is counted whole in one round or not at all. No partial cursor exists: the owner set at `S` has no order
a later round could resume from, and the writer's next snapshot can move the base above `S`.

| Aspect | Rule |
|---|---|
| Order | Lives with a cursor fold first; first counts run after them, so ordinary progress is not delayed |
| Time | The 30-minute slice (`Gc.h:574`) stops admitting new first counts. A started count runs to its end |
| Memory | A round stops admitting first counts once staged first-count deltas pass 8,000,000 (`Pool.h:173`), 512 MB at 64 B per delta (`InDegree.h:307`). A started life is never cut |
| Peak | Cap plus the largest life. A table of 10,000,000 edges adds 640 MB ([question 2](#open-questions)) |
| Resumability | Per life. A life not admitted keeps cursor `0-0` and a hold `IntakeSliceCut` at `walk_from` |
| Long log | The tail costs GETs, not memory. Its length follows the writer's snapshot policy, not the pool's age |
| Lease | Heartbeats keep followers off during a long count (`Gc.cpp:6904-6943`) |
| Moved base | No restart loop. `_ckpt` only moves forward (`Ckpt.cpp:128-132`), and only this leader deletes ref objects, after its commit. A base read that fails leaves the life uncounted |

### One behaviour when a life cannot be counted {#uncounted}

The life gets a row: cursor `0-0`, class `clamped`, a hold at `S` (or at `walk_from` when no cut was planned).
The seal grammar accepts it: a hold needs a canonical position and the class `clamped`, not a cursor
(`Seal.cpp:286-301`). The round continues. The next round retries. The hold clears when a count reaches its
position (`Gc.cpp:3825-3844`).

| Cause | Hold reason | Event |
|---|---|---|
| Manifest of a committed owner absent or undecodable | `ManifestBodyMissing` | `NamespaceFoldHold`, `ManifestMissing`, as the walk (`Gc.cpp:3712-3716`) |
| Manifest of a live precommit absent, build not proved dead | `ManifestBodyMissing` | `PrecommitManifestPending` (`Gc.cpp:3709-3711`) |
| Manifest of a precommit absent, build under the floor | None: the owner is skipped | `PrecommitSkip`, `WriterDead` (`Gc.cpp:3674-3689`) |
| Base or a tail record absent or undecodable | `BodyUndecodable` | As the walk |
| Slice or memory cap | `IntakeSliceCut` | As the walk (`Gc.cpp:3802-3803`) |

No new hold word: older readers reject unknown words. The dead-build rule is the regular one; today's rebuild
refuses there (`Gc.cpp:6380-6395`).

## Installing "no previous state" {#no-previous-state}

### Recommended: a durable reset, then regular rounds {#durable-reset}

`resetBaseline` runs in the tick of the command. It writes the reset seal at `(G, attempt)`, then commits
`gc/state` with `snap_generation = G`, `snap_attempt = attempt`, `round + 1`, both sweep cursors empty.
Under a lease `G = snap_generation + 1` and `attempt = lease.seq`, as a regular round numbers
(`Gc.cpp:2747-2753`). It clears the in-memory fold memo and queues (`Gc.cpp:6553-6556`). It reads no life.

The reset seal: no `blob_target_runs`, a zero `condemned_summary` per shard, and one row per held life of the
hold source with its hold and cursor `0-0`. Rows without a hold are omitted: no row means no cursor.
`validateFoldSealStructure` accepts this shape (`Seal.cpp:115-160`). The format does not change.

Why a partial baseline cannot delete a referenced blob. Discriminator: the equality
`frontier_proven == frontier_namespaces` over the catalog cut (`Gc.cpp:4324-4330`). The universe has a row for
every `Live` and `Removing` catalog entry (`Gc.cpp:273-283`). A life is proven only with a cursor. A cursor
exists only in a seal whose runs hold that life's `+1` set, and one `gc/state` write adopts both. So in a round
that is not suppressed, the in-degree of every blob includes every edge of every catalog life at that life's cut.

| Event in the window | What holds for a blob `X` that uncounted life `B` references |
|---|---|
| A round counts `A`, not `B` | Gate closed: sites 1 to 8 are off |
| `A` removes a part that shares `X` | `X` gets a row and an intent (`Rules.cpp:95-97`). `DeleteBody` needs an unsuppressed round (`Rules.cpp:142-147`) |
| A later round counts `B`; the frontier completes | `B`'s `+1` is merged before the decision. The row is not at zero: `Drop` (`Rules.cpp:103-110`) |
| Leader change | The new leader adopts the seal `gc/state` names. Counted means a cursor in that seal |
| Leader restart mid-round | Nothing adopted. Objects at `(G + 1, attempt)` are never named |
| Deposed leader, late commit | Loses the conditional write on `gc/state` |
| Deposed leader, late deletes | They rest on the parent it adopted. HEAD of `gc/state` at fold time (`Gc.cpp:4338-4369`); ref cleanup re-reads the lease per chunk (`Gc.cpp:4970-5016`). The reset adds no exposure and removes none |
| Life created in the window | `Live` row, no cursor: uncounted, gate closed |
| Life dropped in the window | The `Removing` row stays in the universe until its terminal record is counted. The catalog row is erased only with cleanup evidence and no hold (`Reconciler.cpp:104-108`) |
| Orphan manifest sweep | Not planned in a suppressed round (`Gc.cpp:4476`). No coverage row retains (`Sweep.cpp:459-462`) |
| Intent sweep | Its LIST does not run (`Gc.cpp:4445`). Nominations to a suppressed merge throw (`InDegree.cpp:487-488`) |
| Writer reuses `X` after an intent appears | The writer re-uploads. Cost: extra uploads and an orphan intent. No delete |

Lives born after a round's catalog cut are outside this argument. They rely on the writer-side intent protocol,
which this design does not touch.

What reclaim does in the window: nothing is deleted. Fresh transitions still write rows and intents.
Old generations stay until `pruneSupersededGenerations` runs unsuppressed (`Gc.cpp:5175-5176`).
After the first complete round, a body needs the usual further rounds: intent, then `pending`, then delete.

A round after the reset is not deferred while a life has a listed log: its cursor `0-0` is below the tail
(`Gc.cpp:229-237`). The base log is always listed, because cleanup deletes logs strictly below the checkpoint.

### Rejected: an empty parent in memory, one atomic round {#atomic-rejected}

The command's round would ignore the adopted parent and count every life before one commit.

| | Durable reset | Atomic round |
|---|---|---|
| Memory | Cap plus the largest life | All edges of the pool: 6.4 GB per 100,000,000 edges |
| Leader dies | Counted lives stay counted | Everything is repeated |
| One uncountable life | Held; the others are counted | Refuse (the old baseline keeps deleting), or commit a partial baseline: then it is the durable reset fused with its first round |
| Code in the round | None | `fold` takes a synthetic parent; the commit needs the lease-free shapes |
| Old baseline until success | Dropped at the reset | In force |

It fails toward a baseline the operator already distrusts, or toward running out of memory on the pool that
most needs the rebuild. The durable reset fails toward "no reclaim yet", which is visible and loses nothing.

## Lost or garbage `gc/state` {#lost-state}

What "choose the parent" needs when the state cannot be read: a hold source, a generation number above every
listed one, and one conditional write.

| `gc/state` | Hold source | `(G, attempt)` | The one write on `gc/state` |
|---|---|---|---|
| Readable, lease ours, `snap_generation > 0` | The adopted seal | `(snap_generation + 1, lease.seq)` | Replace on the leased token |
| Readable, `snap_generation = 0`, `gc/gen/` lists keys | Newest decodable listed seal (`newestFoldSealRef`, `Gc.cpp:1943-2074`) | `(max listed + 1, lease.seq)` | Replace on the leased token |
| Undecodable | Newest decodable listed seal | `(max listed + 1, 1)` | Replace on the garbage token; lease `{gc_id, 1}` |
| Absent | Newest decodable listed seal | `(max listed + 1, 1)` | Create; lease `{gc_id, 1}` |
| Newer format | None | None | Refused; never replaced: only `CORRUPTED_DATA` counts as undecodable (`Sched.cpp:241-242`) |

- The lease-free part is exactly one conditional write on `gc/state`. It installs a normal state with a normal
  lease. The next tick renews that lease and runs a regular round (`Gc.cpp:6886-6892`).
- One write-once object precedes it: the reset seal at an unused key. A state that names a missing seal is
  `CORRUPTED_DATA` at adoption (`Gc.cpp:2522-2531`), so the order is seal, then state.
- A state with `snap_generation = 0` would avoid the seal. It is rejected: it drops the holds, and generation 1
  would collide with listed objects (`InDegree.cpp:458-481`).
- Two servers at once: both write `(G, 1)`; `putDeterministicArtifact` accepts equal bytes and throws on
  different ones; one conditional write wins. The loser installs nothing.
- The listing here is a cold `LIST` in recovery, which is trusted.
- A regular round still refuses to create `gc/state` on a pool with GC history (`Gc.cpp:6866-6868`).

## The delete gate: enumeration of delete sites {#delete-gate}

Method: an untruncated grep for `remove*(`, `delete*(` and `deletePrefixWholesale(` over the 13 `.cpp` files
of `CAS/Gc/`, then every caller of each hit. 11 primitive calls, 8 sites in a round, 2 sites outside the gate.

The gate value is `suppress_destructive = suppressed_by_intake || parent_unconfirmed` (`Gc.cpp:4371`).
`suppressed_by_intake` is true on any anomaly, any carried hold, an incomplete frontier or a stop
(`Gc.cpp:4324-4330`). An uncounted life is never in `frontier_proven`, and it carries a hold.

| # | Deletes | Primitive | Reached from | Gate |
|---|---|---|---|---|
| 1 | Bodies of `pending` rows | `Gc.cpp:671` | `redeleteBlobs`, `Gc.cpp:1204` | `Gc.cpp:1194-1195`; `Rules.cpp:142` |
| 2 | Blob intents | `Gc.cpp:590`, `:599` | `sendIntentDeletes`, `Gc.cpp:1299` | `Gc.cpp:1297`; `Rules.cpp:108`, `:119`, `:132` |
| 3 | Superseded generations | `Gc.cpp:5146`, `:5150` | `pruneSupersededGenerations`, `Gc.cpp:5242` | `Gc.cpp:5175-5176` |
| 4 | Runs the new seal moved off | `Gc.cpp:5146`, `:5150` | `Gc.cpp:1533` | `Gc.cpp:1511-1512` |
| 5 | Manifests of removed parts | `Gc.cpp:590`, `:599` | `removeCohortWriteOnce`, `Gc.cpp:1591` | `Gc.cpp:1568-1569` |
| 6 | Orphan manifests | `Gc.cpp:1651` | `Gc.cpp:1643-1689` | None at the site. Planning only: `Gc.cpp:4476` |
| 7 | Objects of dead lives | `Janitor.cpp:193`; `Gc.cpp:126`, `:141` | `runNamespaceJanitor`, `Gc.cpp:1709`, `:1064` | `Janitor.cpp:114`, `:150` |
| 8 | Covered ref logs and snapshots | `Gc.cpp:590`, `:599` | `cleanupRefObjects`, `Gc.cpp:5095` | `Gc.cpp:4937-4938` |

Outside the gate:

| # | Deletes | Where | Why an uncounted life cannot pass |
|---|---|---|---|
| 9 | Catalog rows of `Removing` lives; stalled `Creating` rows | `Reconciler.cpp:174`, `:65`; runs before the fold (`Gc.cpp:963-978`) | Per life: needs cleanup evidence and no hold in the adopted row (`Reconciler.cpp:104-108`). An uncounted life has no evidence. A `Creating` life owns no edges |
| 10 | Unowned manifests of a namespace being decommissioned | `Sweep.cpp:677` | Not a GC round. It runs under the caller's mount lease and is unchanged |

Result: 7 of the 8 round sites test the gate at or inside the site. Site 6 is covered only because its input is
empty unless planning ran. This design adds the same test at the site, so the table needs no argument.
`Janitor.cpp:34` is the janitor's remover for a caller without an IO pool; it sits behind the same two lines.
Writer-side deletes (`CAS/Pool/CasPartWriteTxn.cpp:1390`, a build's own staged manifests) are not GC.

## What is deleted {#deleted}

| Kind | Removed | Replaced by |
|---|---|---|
| Functions | `rebuildBaseline`, `runRebuildRound`, `rebuildBaselineLogged`, `rebuildBaselineUnlogged` (`Gc.cpp:5779-6564`); `RebuildAsRound` (`Gc.h:864`); `rebuildRoundVerdict` (`Gc.cpp:7057`); `CasGcScheduler::rebuildRound` (`Sched.cpp:298-307`) | `resetBaseline`; the first count inside `fold` |
| Mechanisms | Replay restart loop (`Gc.cpp:6319-6339`); per-flush lease renewal and edge flush (`Gc.cpp:6228-6281`); generation-0 health check (`Gc.cpp:6155-6196`); refusal on an unreadable manifest (`Gc.cpp:6362-6395`) | The cap between lives; the uncounted hold |
| Guard | Baseline guard (`Gc.cpp:3281-3291`). It fires only without a usable `_ckpt`, where the life is left unproven anyway | `CheckpointUnusable` (`Gc.cpp:3342-3361`) |
| Types | `RebuildReport` (`Gc.h:124-150`); `GcPhase::ReplayOwners` (`CAS/Gc/CasGcPhaseNames.h:33`); `setRebuildEdgeBudgetForTest` (`Gc.h:752`) | `RoundReport`; phase of the regular intake |
| Event counters | `namespaces_read`, `refs_committed`, `precommits_live`, `blob_references`, `gc_shards` of `GCStateRebuild` (`Gc.cpp:5797-5853`) | Round metrics `namespaces_first_counted`, `namespaces_uncounted`, `first_count_edges` |
| Tests | Replay-specific cases in `src/Disks/tests/gtest_cas_gc_rebuild*.cpp` and `gtest_cas_rebuild_condemn_nothing.cpp` (6 files, 6,682 lines, 108 tests) | See [Tests](#tests) |
| Docs | Replay text in `docs/en/antalya/cas/architecture/garbage-collection.md`, `operations/debugging.md`, `operations/migration.md`, `operations/monitoring.md`, `configuration.md` | The reset, the finished check, the hold table |

Kept: `queueRebuild` and its refusals (`Sched.cpp:221-271`), `Trigger::Rebuild`, one `GCStateRebuild` row with
`gc_generation`, `is_forced`, `is_baseline_absent`, `adopted_seal_generation`, `newestFoldSealRef`,
`gcGenerationsListed`, the bootstrap refusal. `rebuild_edge_budget` stays as the memory cap of first counts.

What remains special to the rebuild: the trigger, and `resetBaseline` (hold source, number, seal, one
conditional write, in-memory resets, one event row). Estimated 120 to 150 lines.

## Effects on the regular round {#regular-round}

| Effect | Detail |
|---|---|
| New lives | Counted from state. Without a snapshot the edge set, the rows and the manifest cleanup equal today's walk, given step 5 |
| First-round cost | `R` above. Equal to the walk for a life without a snapshot; lower with one (`T <= 256` nominal instead of the whole log) |
| Parts removed before the first count | Tail: reclaimed in the round. Below the base: the orphan sweep, with the epoch rule. Only a life that passed 256 logs or 1 MiB before its first count has a base |
| Without step 5 | Every new table leaves the parts it merged away before its first round to the sweep, which waits for a restart or remount |
| Events | `ManifestActivate` for owners at the cut; `ManifestRelease` for tail releases. A part added and removed below the cut has no `ManifestActivate` |
| Holds on a life with cursor `0-0` | Re-evaluated from state each round; a part removed since no longer holds the life |
| Hot-path risk | The first count runs for every new table. A defect there is a missing edge on a live table. The pins below exist for this |

Suites that pin unchanged behaviour: `gtest_cas_gc_frontier_gate.cpp`, `gtest_cas_gc_hold_grammar.cpp`,
`gtest_cas_gc_intents.cpp`, `gtest_cas_gc_round_defer.cpp`, `gtest_cas_orphan_manifest_sweep_schedule_gc.cpp`,
`gtest_cas_namespace_janitor.cpp`. Request goldens of first rounds change and are re-recorded once, at stage 1.

## Compatibility {#compatibility}

No stored format changes. The reset seal and the uncounted row use fields and words that exist at 26.6.4.

| Case | Result |
|---|---|
| Older server reads the reset seal or a partial baseline | Decodes. It is an ordinary seal |
| Older leader takes the lease in the window; a life with its whole log present | Its walk from `{life_epoch, 1}` gives the same edge set. Edges are a set keyed by blob and source, so a second count adds nothing |
| Older leader; a life whose early logs were cleaned | Hold `GapBelowWitness` (`Gc.cpp:3435-3457`): no deletes, no progress on that life. A newer leader clears it when its count passes the position |
| Older leader; a life counted by a newer one | Ordinary delta fold from the cursor |
| Older server gets the command | It runs its own rebuild. The result is a full baseline in the same formats |
| Server without the bootstrap refusal sees an absent `gc/state` first | It creates a generation-0 state; the reset's create conflicts. Run the command again with `FORCE`: the hold source is then the newest listed seal |
| Downgrade in the window | Nothing is deleted wrongly. Reclaim can stay off until a newer server leads |

Statements for the docs: finish the rebuild before a downgrade (`namespaces_uncounted = 0`); run the command on
the newest version in the pool; upgrade every server before recovering an absent `gc/state`.

## Tests {#tests}

Predictions the stages must confirm. A failed prediction stops the stage.

| # | Prediction |
|---|---|
| P1 | First round on a pool with no GC history: the adopted edge set equals the one `rebuildBaseline` writes on a copy |
| P2 | A life with its whole log and no snapshot: run objects are byte-identical between today's walk and the first count |
| P3 | With one life held uncounted and `pending` rows at zero in the parent: zero delete requests over 5 rounds |
| P4 | GETs per first count equal `B + T + 1 + O + X` on a pinned pool |

Unit pins (gtest, `CAS*`):

1. First count of a life with a snapshot and cleaned logs: every owner's edges present; cursor at the cut.
2. A record appended during the count folds in the next round and is not counted twice.
3. Part removed in the tail: removals emitted, manifest deleted after an unsuppressed commit, body condemned.
4. Part removed in the tail with the manifest gone: skipped; no hold.
5. Committed owner's manifest absent: hold `ManifestBodyMissing`, cursor `0-0`, round commits, other lives counted.
6. Precommit of a dead build with no manifest: skipped. Live precommit with no manifest: held.
7. Memory cap: three lives, cap below two of them; one round counts one, the next rounds the others.
8. P3, per site: one test for each of sites 1 to 8, each with one life uncounted.
9. Site 6 with a planted nomination and a suppressed round: no delete (the new test at the site).
10. Reset under a lease: holds carried, rows without holds dropped, summaries zero, no runs.
11. Reset over garbage and over an absent state: one conditional write; two servers install one state.
12. Leader change and restart in the window: counted lives keep their cursors; no delete before completion;
    the round after the reset is not deferred.
13. Life created and life dropped in the window.
14. An older leader's hold `GapBelowWitness` on an uncounted life clears on the first count.

The differential test: build one pool (several lives; snapshots; cleaned logs; a precommit; a held life; a
removed part), clone the backend. Run `rebuildBaseline(true)` on one copy. Run `resetBaseline` and regular rounds
until `namespaces_uncounted = 0` on the other. Compare the sets of `(blob, source)` edges, the holds, and the
cursors of quiescent lives. It runs with `gc_shards` 1 and 4. It is deleted with the old code at the last stage.

Integration test, one, within 30 s: two servers, inserts on both; `SYSTEM CAS GC REBUILD FORCE` on the leader;
wait for `namespaces_uncounted = 0`; drop a table; assert its bodies are gone after the following rounds and both
tables read back. It replaces `test_gc_rebuild_force_on_a_pool_with_gc_history` in
`tests/integration/test_cas_cross_table_copy_gc`. `05826_cas_gc_rebuild_queued` and `05011_cas_gc_rebuild_access`
stay as they are.

Soak card S59 (`utils/ca-soak/scenarios/cards/s59_gc_rebuild_under_load.py`):

- "The rebuild round finished `Ok`" becomes: the reset round is `Ok` and a later round has `namespaces_uncounted = 0`.
- The `GCStateRebuild` counter verdict becomes a check of `namespaces_first_counted` summed over the window.
- The reclaim wait starts at the first complete round, not at the reset.
- The large table is dropped twice in separate runs: after its first count (reclaim by the fold) and before it
  (reclaim by step 5 or by the sweep; the run records which).
- New verdict: zero delete requests between the reset and the first complete round.

## Stages {#stages}

Each stage is green on the `CAS*` gtests and shippable alone.

| # | Change | Equivalence pin | Days |
|---|---|---|---|
| 0 | Test oracle: dump of adopted edges, holds and cursors; pool clone; goldens of today's first rounds | None changes | 1.5 |
| 1 | First count in `fold` for lives with cursor `0-0`; uncounted hold; cap between lives; gate test at site 6; baseline guard removed | P1, P2, P4; pins 1 to 9; goldens re-recorded once | 5 |
| 2 | `resetBaseline`, reachable from tests only; the command still runs the old rebuild | The differential test; pins 10 to 14 | 3 |
| 3 | The command calls `resetBaseline`; round metrics; docs; integration test; S59 | The differential test still passes against the old code | 3 |
| 4 | Delete the old rebuild, its types, counters and replay-specific tests; delete the differential test | Suites of [Effects](#regular-round) unchanged | 2.5 |

Total 15 days. The old rebuild stays until stage 4, which starts only after the differential test passed at
stages 2 and 3.

## Options rejected {#rejected}

**An atomic round with an in-memory empty parent.** See [the comparison](#atomic-rejected). It needs all edges
in memory, repeats everything after a failure, and with "hold and continue" it becomes the durable reset anyway.

**Keep the walk from the first record for new lives; use the state count only after a reset.** Two intakes, and
the state count would run only in the rare case. A defect in it would surface during recovery of a damaged pool.

**Refuse the reset when a life cannot be counted.** It needs the full count before the reset, which is the old
rebuild. It also leaves a distrusted baseline deleting.

**A partial cursor inside one life.** The owner set at a cut cannot be reproduced in a later round once the
writer snapshots above the cut. It would need a new durable object.

**Ground a new life at its first record when the whole log is present.** It sees every removal of a new life
with a snapshot. It adds a second grounding rule for a case that needs 256 logs in one GC interval.

**Carry the old condemned rows through the reset.** Rows and edges live in the same runs, and the edges are what
the operator distrusts. Rows with intents come back through the intent sweep.

## Open questions for the owner {#open-questions}

1. **Releases in the tail (step 5).** Recommended: yes. Without it, parts removed before a life's first count
   wait for the orphan sweep, and for a live table that needs a writer-epoch change. Yes: about 40 lines, pins
   3, 4 and P2 as byte equality. No: step 5 and those pins go; the docs state the leak until restart; P2 weakens
   to edge-set equality.
2. **One life larger than the memory cap.** Recommended: count it whole and record the peak; 64 B per edge.
   If it must be bounded: an intermediate merge inside a round (today's flush, `Gc.cpp:6228-6281`) moves into
   the regular fold. That is 2 to 3 more days and a second merge shape on the hot path.
3. **No way back after the reset.** Today an unreadable committed manifest makes the rebuild refuse and the old
   state stays. After: the reset is committed, the life is held, reclaim is off pool-wide until the part is
   repaired or dropped. Recommended: accept; the event names the manifest. If not accepted, the atomic round is
   the only alternative.
4. **The finished signal.** Recommended: two round metrics (`namespaces_uncounted`, `namespaces_first_counted`)
   and one `GCStateRebuild` row for the reset. Alternative: no new metric, `is_frontier_complete` only; then
   progress during a long rebuild is not visible.

## Not verified {#not-verified}

- Nothing was built or run. P1 to P4 are predictions.
- Probe count of `planRefStops` per writer-epoch crossing; the formula counts one end probe.
- Whether a terminal ref state can still hold owners. Today's rebuild counts them the same way.
- How `retry_count` and `next_retry_round` of a carried hold delay a retry. They ride unchanged, as today.
- Add paths other than `PartWriteTxn` writing the manifest before the record (`CAS/Pool/CasPartWriteTxn.cpp:819-820`).
- Whether the seal body is free of the writer's identity; if not, two lease-free servers differ and one throws.
- Seal and state decoding in binaries older than `6ecbefac7c3d`; only this revision's readers were read.
- Column sets of `system.cas_gc` and `system.cas_gc_log`; the metric names are proposals.
- Orphan sweep latency was computed from defaults, not measured. The floor rule was not traced to the mount lease.
- Peak memory of a first count beyond 64 B per staged delta: vector growth and merge buffers.
- The concurrent change that fixes the replay end per life and removes `cas_gc_rebuild_time_budget_sec` was
  taken as done and not read.
- Intent adoption after a reset rests on reading `adoptOrphan`, not on a trace of the intent sweep.

Corrections to `cas-pr1/tmp/rebuild-as-regular-round-study.md`:

- "Removed parts go to the orphan sweep" understates the price. For a cataloged life the sweep needs a strictly
  higher writer epoch (`Sweep.cpp:495-500`); the latency is not bounded by the sweep interval.
- It did not enumerate delete sites. Site 6 has no gate of its own.
- It listed `_ckpt` monotonicity and the seal row with a hold and no cursor as unread. Both hold
  (`Ckpt.cpp:128-132`, `Seal.cpp:286-301`).
- "An old leader after the reset is safe and stuck" is too coarse. It counts lives whose whole log exists and is
  stuck only on lives with cleaned logs.
