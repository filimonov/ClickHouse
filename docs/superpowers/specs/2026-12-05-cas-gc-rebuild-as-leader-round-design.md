# CAS GC baseline rebuild as a round of the GC leader {#rebuild-as-leader-round}

Code read at `work/antalya-26.8/cas-observability`, `711e58161f25`. Nothing was built or run: every claim is from reading.
`CAS/` is `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. `Gc.cpp` is `CAS/Gc/CasGc.cpp`,
`InDegree.cpp` is `CAS/Gc/CasBlobInDegree.cpp`, `Ref.cpp` / `Ref.h` are `CAS/Pool/CasRefProtocol.*`, `Sweep.cpp` is
`CAS/Gc/CasOrphanManifestSweep.cpp`, `Sched.cpp` is `CAS/Gc/CasGcScheduler.cpp`, `Storage.cpp` is
`CAS/ContentAddressedMetadataStorage.cpp`, `State.cpp` is `CAS/Formats/CasGcStateFormat.cpp`.
It replaces the admission, lease and CLI parts of `docs/superpowers/specs/2026-12-05-cas-exclusive-gc-rebuild-design.md`.

## Decision {#decision}

- The rebuild runs as one special round of the pool's GC scheduler, on a running pool, with writers live.
- Trigger: `SYSTEM CAS GC REBUILD [FORCE] <disk>` only. It queues an in-memory request on the server whose scheduler
  holds the GC lease. The loop runs it as its next round. Any other server refuses and names the lease owner.
- No durable request, no automatic run after a `CORRUPTED_DATA` verdict, no steal.
- Shared with a regular round: the stable identity, the lease, the heartbeat, the catalog drain, the mount check,
  the seal and state formats, the statistics object, one conditional commit, `system.cas_gc`, `system.cas_gc_log`.
- Own: the owner replay per life and the flush per 8,000,000 edges. Each flush runs under a `lease.seq` the round
  reserved by a lease renewal. `seq` is never rewound. The give-back goes.
- The round sends no delete and drops every condemned row. Regular rounds do not run on the pool meanwhile.
- Not resumable. A stopped round leaves the old baseline adopted and unadopted objects that the prune removes.
- Unreadable or absent `gc/state`: no lease exists. The round runs without one and writes `gc/state` once, at its
  commit, conditional on the garbage object's token, or as a create when the object is absent.
- `clickhouse-disks cas-gc-rebuild` is removed. The statistics baseline does not use this round.

**Failure asymmetry.** A baseline that misses one live edge loses data when another edge of that blob is removed
(`InDegree.cpp:883-884`, `:959`, `:990-996`). An extra edge leaks space. A refused or stopped round costs minutes.
So every unclear case refuses or over-protects, and the round never deletes.

| Owner point (2026-12-05) | Verdict | Decisive code |
|---|---|---|
| 1. "Works as the first GC run on a pool where GC never ran" | holds with a condition: same result contract, another mechanism; the cut must be the chain end | `Gc.cpp:3346-3347` against `Gc.cpp:6111-6112` |
| 2. "Lost or unreadable `gc/state`: the ordinary round fails, the special round runs next" | holds for garbage; does not hold for an absent object after a server restart | `Gc.cpp:6653`; `Gc.cpp:6642-6650` |
| 3. "An old leader cannot run it and runs ordinary rounds" | holds | `Gc.cpp:6321-6328`; `State.cpp:40-64` |

## What the first round of a leader does {#first-round}

Pool with data, no `gc/state`, a `Gc` that never observed the object.

| Step | Behaviour | Code |
|---|---|---|
| Lease | creates `gc/state`: lease `{gc_id, 1}`, `gc_shards` from the config, generation 0 | `Gc.cpp:6642-6650` |
| Catalog drain | no-op at generation 0 | `Gc.cpp:6797-6801` |
| Universe | every `Live` and `Removing` catalog row; `Creating` has no row | `Gc.cpp:264-274` |
| Parent | no seal is read as an empty parent only at generation 0 | `Gc.cpp:2503-2512`, `:5686-5695` |
| Cursor | `{}` for every life; first key `{life_epoch, 1}` from `_ckpt` | `Gc.cpp:3253-3254`, `:3346-3347` |
| Intake | exact keys in successor order from record 1; no snapshot is read for state | `Gc.cpp:2776-2798` |
| Edges | `AddPrecommit` +1, `RemovePrecommit` and `RemoveCommitted` -1, `Promote` and `Move` nothing | `Ref.cpp:796-810` |
| Unfinished part without a manifest | hold at that record, or skip when its build is provably dead | `Gc.cpp:3645-3670` |
| Unowned manifest | no edge; the orphan sweep starts in this round | `CAS/Gc/CasOrphanManifestSweepSchedule.cpp:20` |
| Condemns | a blob the merge touched that ends at zero edges: a candidate row and an intent | `InDegree.cpp:883-884` |
| Deletes | none: a body delete needs a `pending` row of an adopted parent | `Gc.cpp:1140-1142`, `:1172-1192` |
| Budget | the walk is cut after 30 min; cursors advance per folded record; the next round continues | `CAS/Gc/CasGc.h:565`, `Gc.cpp:2825` |
| Commit | generation 1 at attempt `lease.seq` | `Gc.cpp:2728-2734`, `:1425` |

**On a pool with history this path is closed.** GC cleanup deleted the records below each snapshot base. The walk
reads `{life_epoch, 1}` absent, finds a witness above it and holds the life (`Gc.cpp:3416-3438`, `:3020-3041`). Without
a checkpoint it throws (`Gc.cpp:3262-3272`). Any hold suppresses every delete of the round (`Gc.cpp:4310-4311`).
So a rebuild cannot be "the first round again". It needs a base other than record 1.

## Differences from the first round, on a pool with history {#differences}

The rebuild replays owner state per life with `recoverRefTableDetailedFromAuthority` (`Gc.cpp:6111-6112`) and emits
+1 for every committed ref and unfinished part at the replay end X (`Gc.cpp:6125-6128`, `:6138-6171`). The cursor is X
(`Gc.cpp:6120`). The next regular fold continues above X.

| № | Difference | Covered by an assumption already relied on | Own argument or test |
|---|---|---|---|
| D1 | Base is the `_ckpt` snapshot plus the chain, not record 1 | Mount recovery uses the same builder (`Ref.h:522-529`). The orphan sweep runs the same replay inside regular rounds, with writers live, and deletes manifests on its result (`Sweep.cpp:276-279`). `cas-fsck` compares it with the runs (`CAS/Tools/CasFsck.cpp:489`) | none |
| D2 | **The cut must be the chain end, never the snapshot id** | none | Own argument. Earlier rounds folded past the snapshot and deleted the manifests of parts removed there (`Gc.cpp:1471-1473`). A cut at the snapshot names them as committed and refuses with `DATA LOSS` (`Gc.cpp:6143-6149`). Without the prior seal the old cursor is unknown; the chain end is the only cut known to be at or above it. Test 9 |
| D3 | A snapshot published during the replay moves `_ckpt` | The sweep and `cas-fsck` re-read `_ckpt` and recover again, 3 times (`Ref.h:849`, `Sweep.cpp:276-295`) | Per-life retry, [below](#per-life-retry). Test 8 |
| D4 | Pending rows and intents of earlier rounds | Rows are dropped; each intent becomes an orphan. A regular round adopts an orphan only at zero edges after a `HEAD`, as a candidate (`InDegree.cpp:886-887`, `:831-868`). A writer that meets the intent republishes under a new token (`blob-protocol.md:72-81`) | Leak only: a row with no intent yet. Test 11 |
| D5 | Deletes a deposed leader already sent | Exact-token deletes decided on that leader's own cut (`Gc.cpp:1140-1147`); a writer's `HEAD` follows its durable unfinished part (`CAS/Pool/CasPartWriteTxn.cpp:362-369`). Every lease steal has this race | none |
| D6 | Ref-log cleanup of a deposed leader during the replay | A chain end counts only under an unchanged `_ckpt` token (`Ref.h:797-801`, `Ref.cpp:1286-1291`) | none |
| D7 | Holds | Carried verbatim (`Gc.cpp:6180-6188`). A hold at or below X clears at the next round by the ordinary rule (`Gc.cpp:3792-3805`): the writer's own state covered the position | Lost `gc/state`: [residual](#lost-state) |
| D8 | `Removing` rows | A replay that ends at the removal record writes the cleanup evidence a fold writes (`Gc.cpp:6192-6195`, `:4172-4186`) | `RebuildFinishesTheRemovalOfADroppedTable` (`gtest_cas_gc_rebuild.cpp:1492`) |
| D9 | Parts removed between the old cursor and X | Their manifests stay unowned; the orphan sweep retires the exact edges, a retirement is a touch (`InDegree.cpp:987-996`) | `RebuildLeavesNoResidueOfADroppedTableUnderTheMountedRoot` (`:1560`) |
| D10 | Sweep cursors | Reset to the first-round values (`Gc.cpp:6317-6320`) | none |
| D11 | Debris under `gc/gen/` | A key is `(generation, attempt)`; divergent bytes at one key throw before adoption | Attempts from `lease.seq`, [below](#lease-attempts). Test 3 |
| D12 | Unowned manifest of a live build | The first round counts nothing; the rebuild adds +1 unless the build is provably dead (`Gc.cpp:6204-6256`). Safe direction | Leak: an edge of a manifest its writer later deletes |
| D13 | **Memory of the leader's own `Gc`** | A leader change already meets a stale memo: it is used only at an equal cursor (`CAS/Gc/CasGc.h:1335-1336`) | New with this design. Reset `ref_fold_memo`, both resume positions and `rounds_since_last_fold_` (`CasGc.h:1361-1365`) at the commit. Test 10 |
| D14 | Unfinished part whose manifest is unreadable | The first round holds the life. The rebuild cannot: the record is below X and its promote emits no edge (`Ref.cpp:805-808`) | Keep the refusal (`Gc.cpp:6161-6169`); the round fails and the next request retries |

**Live edges.** The enumeration of the spike (E1-E7, B1-B4, G1-G4) was re-read at this head. No row loses an edge.
The moved lines: E3 `Ref.cpp:1274-1291`, `Gc.cpp:3253-3254`; E4 `Gc.cpp:266-267`, `:3346-3347`; E6 the round is the
leader, and only the leader erases rows; G1 `Gc.cpp:6659-6665` and the commit at `:6321-6328`.

**What breaks the argument.** A `GET` of a durable ref log or catalog answers absent. Two writers append to one life.
The replayed owner set at X differs from the sum of the edge deltas through X. Mount recovery and every regular fold
rest on the same three.

### Per-life retry {#per-life-retry}

Today a moved base fails the whole run (`Gc.cpp:6113-6115`), and `_ckpt` is sampled once for all lives
(`Gc.cpp:5969`), so the window is the whole round.

- On `nullopt`, re-read `_ckpt` of that life and recover it again, at most `kRefReadOnlyRecoveryMaxRestarts` times.
- The catalog row stays the one of the frozen cut. Only a later catalog cut could name another life (`Sweep.cpp:265-266`).
- After the last restart the round fails with a retry-later error. No edge of the failed life was routed yet:
  `route_deltas` runs after both owner loops (`Gc.cpp:6172`).

## The special round {#special-round}

| Phase | Regular round | Special round |
|---|---|---|
| `AcquireLease` | `acquireOrRenewLease`, steal allowed in the loop | same call, never steals; a declined lease drops the request |
| Heartbeat | `onLeaseAcquired`, then the heartbeat thread (`Sched.cpp:188-193`, `:745-776`) | same |
| `ReconcileNamespaceCatalog` | `drainCompletedRemoving` (`Gc.cpp:931-935`) | same (`Gc.cpp:5952-5955`) |
| `CheckMountLeases` | `computeHeartbeatFloor` with the leader's sightings (`Gc.cpp:953`) | same call, moved to the start; the call at `Gc.cpp:6291` goes |
| Owners | fold of ref-log deltas | replay per life, owned manifests, unowned manifests: the loop of `rebuildBaselineUnlogged`, `Gc.cpp:6086-6256` |
| Runs | one attempt, `lease.seq` | one attempt per flush, each a reserved `lease.seq` |
| `WriteFoldSeal` | rows, holds, cursors | holds carried, cursors at X, empty summaries (`Gc.cpp:6298-6307`) |
| `WritePoolStatistics` | reduced shards counted, others carried | every shard counted or a known zero; `forgetStatistics` at `Gc.cpp:6332` goes |
| Deletes, prune, janitor, ref cleanup | yes | none |
| `CommitRound` | conditional replace | same, plus the cursor resets of `Gc.cpp:6317-6320` |
| Log | `RoundStart`, phase rows, `RoundFinish` | same rows with trigger `Rebuild`; the `GCStateRebuild` event stays (`Gc.cpp:5704-5752`) |

- **Stays of `rebuildBaselineUnlogged`:** the health read, the hold source, the per-life loop, the unowned pass, the
  flush lambdas, the seal assembly, the refusals of committed and unfinished owners.
- **Goes:** the one-shot identity (`Storage.cpp:732-736`), `giveBackRebuildLease` and `claimed_never_held`
  (`Gc.cpp:5932-5946`, `:6739-6771`), the per-shard attempt counter (`Gc.cpp:6045`, `:6057`), the dead
  `max_fence_round` (`Gc.cpp:6083`).
- **Bounded by pool size, not resumable, no count budget.** A prefix of the owner set is not a baseline
  (`Ref.h:892-894`), and progress has no durable home without a new object. The round honours the scheduler's stop
  signal and then commits nothing. See [duration](#duration).

## Trigger and command {#trigger}

| Option | Verdict |
|---|---|
| Request in memory on the leader; refuse elsewhere | **Recommended.** One execution path: the loop's own `Gc`, mutex and heartbeat |
| Durable request | Rejected. A field in `gc/state` is dropped by an old leader's next renewal, which re-encodes known fields only (`State.cpp:40-64`). A new object is a new kind with its own cleanup. No measured need |
| Automatic on a `CORRUPTED_DATA` verdict | Rejected. It replaces deletion authority with no human and erases the rows and holds that explain the verdict: a fallback that hides the bug |
| Synchronous in the query thread, as `runOneRoundNow` (`Sched.cpp:525-533`) | Rejected. The round lasts minutes to hours; a client timeout would stop it |

| Command meets | Answer |
|---|---|
| GC disabled or scheduler stopped on this server | refuse; names `SYSTEM CAS GC START` |
| Readable state, no `FORCE` | refuse: `gc/state is readable; FORCE replaces a readable baseline` |
| Lease owner is this scheduler's `gc_id`, or the lease was never held | queue, wake the loop (`Sched.cpp:177-186`), return one row with status `Queued` |
| Lease owner is another identity | refuse; print the owner id, and the server root when the adopted statistics head carries that id (`Gc.cpp:1133-1134`) |
| `gc/state` absent or undecodable | queue: no leader exists, see [lost state](#lost-state) |
| `gc/state` of a newer format | refuse; never replaced (`Gc.cpp:5794-5798`) |

- The outcome is the `RoundFinish` row and the `GCStateRebuild` event. Progress is the live phase in `system.cas_gc`.
- The request does not survive a restart. A request whose tick finds the lease gone is dropped with a refusal row.
- Today "no `FORCE`" also runs when a run object is missing (`Gc.cpp:5849-5851`). That probe moves into the round;
  the command then needs `FORCE`. [Open point 5](#open-points).

## Lease, attempts, commit {#lease-attempts}

- **Lease.** The round starts with the loop's own renewal (`Gc.cpp:6659-6665`). Followers see `seq` and `gc/hb` move
  and do not steal (`Gc.cpp:6693-6718`).
- **Attempts.** Before each flush the round renews the lease and uses the new `seq` as the attempt. A regular fold
  uses `lease.seq` too (`Gc.cpp:2734`), so no later round can mint the same `(generation, attempt)`.
  Cost: one conditional write per flush. A declined renewal ends the round at once, not at the commit.
- **Generation.** `snap_generation + 1`, as a regular fold (`Gc.cpp:2728`), when the state is readable. Today's
  "above every listed generation" (`Gc.cpp:6036`) stays only for a lost state. Reason: an unadopted seal of a stopped
  round then never sits above later adopted generations, where a later lost-state search would prefer it
  (`Gc.cpp:1977-1984`, `:2090-2091`).
- **Commit.** One conditional replace on the token of the round's last renewal (`Gc.cpp:6321-6328`). A conflict
  installs nothing and is a `RoundFinish` with status `Conflict`.
- **No give-back:** the lease stays with the scheduler. **Debris:** runs, a seal and a statistics object under unadopted attempts go with the wholesale prune
  (`Gc.cpp:5147`), as the debris of any failed round.

## Unreadable or lost `gc/state` {#lost-state}

| State of `gc/state` | Ordinary round today | Fails closed |
|---|---|---|
| Garbage | `decodeGenerationFourGcState` throws `CORRUPTED_DATA` in the lease step, on every server, every tick | yes (`Gc.cpp:6653`) |
| Absent; this `Gc` saw it before | throws `vanished after being observed` | yes (`Gc.cpp:6637-6640`) |
| Absent; server started after the loss | **creates a fresh generation-0 state and commits a round.** Each trimmed life is held at `{life_epoch, 1}`, so no delete runs | by suppression, not by failure (`Gc.cpp:6642-6650`, `:3416-3438`) |
| Newer format | throws `UNKNOWN_FORMAT_VERSION` | yes |

**Exclusion without a lease.**

1. Read the object: bytes and token T. A decode error other than `CORRUPTED_DATA` is rethrown.
2. Write nothing to `gc/state` until the commit. A stopped round therefore leaves the garbage, and every regular
   round keeps throwing.
3. Generation: one above every listed one. Attempts: the flush count from 1, as today. No round can write this
   generation: every round throws before its fold (`Gc.cpp:858`).
4. Commit: a conditional replace on T, or a create when the object was absent. The state carries the lease
   `{gc_id, last attempt}`.

| Case | Result |
|---|---|
| Two servers run it at once | Both write the same keys. Writers are live, so the bytes differ: the second writer of a run key throws (`InDegree.cpp:458-470`). Otherwise one commit wins on T. At most one baseline |
| A stopped run | garbage unchanged; runs under `gc/gen/<G>/`; the next run lists G and takes G + 1 |
| A server bootstraps an absent state during the run | the create at the commit conflicts; nothing installed; the state is now readable and the lease path applies |

**Holds** come from the newest seal a cold `LIST` shows (`Gc.cpp:5876-5913`, `:1928-2057`). The prefix is cold here:
no round can write under `gc/gen/` while `gc/state` is unreadable.
**Residual (CAS-44).** The newest seal can be one its leader never committed. A hold that seal cleared on a wrong
read is lost; a blob named only above the vanished record can then be condemned. It needs a store that hid a durable
record, a lost state, and such a seal, together.

**The third table row needs a fix to make point 2 true.** Refuse the bootstrap when a `LIST` of `gc/gen/` returns
any key: `gc/state is absent on a pool with GC history; run SYSTEM CAS GC REBUILD`. A `LIST` that omits keys
bootstraps as today, so the check errs to the current behaviour. An old-version server still bootstraps; after that
the state is readable and the bootstrap seal, not the old lineage, supplies the holds. Same residual class.

While `gc/state` is garbage, `DROP TABLE` also fails: the removal decodes it for the round number
(`CAS/Pool/CasRefLedger.cpp:6072-6074`).

## Old-version servers {#old-versions}

26.8 at `9455f4d53323` has the same lease rules: `Gc.cpp:6146`, `:6160`, `:6177` at that commit.

| Event | Old server does | Result |
|---|---|---|
| Follower during a special round | reads `seq` and `gc/hb` moving | declines |
| The special leader stalls for two ticks | steals with `seq + 1`, folds from the old adopted baseline at generation `snap + 1`, attempt above every reserved one | an ordinary round; the special round's commit conflicts; its objects are debris |
| After a finished special round | reads a state and a seal with existing fields only; the seal is what its own rebuild writes | ordinary rounds |
| Old server leads; the command runs on a new server | nothing | refusal. Stop GC on the old server; a new server's loop takes the frozen lease after two ticks; run again |
| The command runs on an old server | its own one-shot rebuild | refused on a held lease, as today; cannot be changed |
| Garbage state | throws in the same decoder | no round, no delete |

No format changes. The round log trigger and two phase names are system-table values, not stored objects.

## Duration, memory, what else runs {#duration}

Example of the offline design: 1,000 tables, 400,000 manifests, 10 million edges, 55 chain records per table.
Assumed, not measured: 15 ms per `GET`, 50 ms per `LIST` page, `cas_gc_io_concurrency` 48.

| Part | Requests | Time |
|---|---|---|
| Ref chains, serial at this head (`Gc.cpp:5768-5769`) | 55,000 `GET` | 14 min |
| Manifests, read ahead | 400,000 `GET` | 2 min |
| `LIST` pages, flushes, checkpoints | about 1,500 pages, 2 flushes | 3 min |
| Total | | about 19 min |

- **Memory:** `min(edges, gc_shards × 8,000,000) × 64` bytes of deltas (`CAS/Pool/CasPool.h:173`), one key per owned
  manifest, at most one read-ahead window of bodies. 640 MB plus about 60 MB here.
- **Regular GC:** none on the leader; followers decline. No body, intent, manifest or ref-log delete, and no fencing
  after the round's first phase, until the commit. Ref logs and garbage accumulate for the round's duration.
- **Writers:** unaffected. No write path reads the lease; reuse by `HEAD` and the intent `GET` are unchanged.
- **A life whose writer appends faster than the serial replay reads** never ends its walk (`Ref.h:909-912`).
  With a readable prior seal the replay may stop at any record at or above the parent cursor: D2 permits that cut.
  Not built until measured.

## Statistics baseline {#statistics}

Do not use this round for it. It replaces deletion authority and restarts every pending deletion, on every upgraded
pool. A shard is uncounted only because a round carried its run unread (`Gc.cpp:4640-4649`, `:4694-4699`).
A regular round can reduce one uncounted shard with an empty delta: it reads and rewrites that run and counts it.
Same authority, no row dropped. This is a separate small task of the statistics stage. The special round still
writes a complete statistics object, as a side effect.

## The offline tool {#offline-tool}

**Remove `clickhouse-disks cas-gc-rebuild`.** It requires a read-only disk and refuses on any held lease
(`programs/disks/CommandCaGcRebuild.cpp:47-55`), so it never ran on a pool with history. A thin caller would be a
second identity without a scheduler or heartbeat and would need the whole exclusive admission as its own path.
No case was found that only an offline run repairs: a mount does not read `gc/state`, so a server starts over a damaged GC plane. Readers outside GC and tools: the
table removal (`CasRefLedger.cpp:6073`) and the uncalled `Pool::currentGcRound` (`CAS/Pool/CasPool.cpp:2134`).
The admission helper (`CAS/Tools/CasExclusiveAdmission.*`) stays for `cas-migrate-pool`.

## Tasks {#tasks}

| Task | Effect | Text change |
|---|---|---|
| CAS-506 | closed | Goal becomes "rebuild as a round of the GC leader on a running pool". Scope items 1 and 2 are reversed: the SQL command stays, the CLI command goes. Record the decision of 2026-12-05 over those of 2026-11-19 and 2026-11-22 |
| CAS-144 | closed | Criterion 1 is the [differences](#differences) table; criterion 2 is tests 6 to 9. Drop "the SQL command holds the live GC lease": it minted an identity |
| CAS-142 | closed | Criterion 2 is met by `7d4163762b86` plus the round rows; criterion 3 by attempts from `lease.seq` with no give-back |
| CAS-141 | closed | Criterion 1 by the commit on the garbage token; criterion 3 by `7d4163762b86`; "under exclusive admission" goes |
| CAS-44 | open | Add the bootstrap case to the description; the residual is unchanged |
| CAS-145 | re-scoped | One card, [below](#tests); no hand-edited `gc/state` |

## Tests {#tests}

| № | gtest | Red before |
|---|---|---|
| 1 | `CASGcScheduler.RebuildRequestRunsAsTheNextRound` | no entry point; the command builds a one-shot `Gc` (`Storage.cpp:732`) |
| 2 | `CASGCRebuildRound.NonLeaderRefusesAndWritesNothing` | the refusal names no owner |
| 3 | `CASGCRebuildRound.AttemptsComeFromTheLeaseSequence`: edge budget 1, lose the commit, then a round by another `Gc` commits | flushes count from 1 (`Gc.cpp:6057`); the later round throws on a divergent run |
| 4 | `CASGCRebuildRound.FollowerDoesNotStealDuringALongRound` | no heartbeat and a frozen `seq`: the second tick steals |
| 5 | `CASGCRebuildRound.DeposedLeaderInstallsNoBaselineAndKeepsSeq` | replaces `RefusedRebuildGivesBackItsLeaseClaim` (`gtest_cas_gc_rebuild.cpp:1059`), which asserts the rewind |
| 6 | `...RecordAppendedAfterItsLifeWasReplayedFoldsNextRound`; a blob shared with a removed part survives three rounds | pin, green today by reading |
| 7 | `...LifeBornAfterTheCatalogCutFoldsFromItsFirstRecord`; `...CreatingLifeAtTheCut` | pin |
| 8 | `...SnapshotDuringReplayRetriesThatLifeOnly`; a fourth move fails the round | inverts `RebuildFailsWhenTheBaseMoves` (`:983`) |
| 9 | `...PartRemovedAndItsManifestDeletedBeforeTheRebuild`: the snapshot is older than the removal | pin for D2 |
| 10 | `...SameGcFoldsAfterItsOwnRebuild`: memo and resume positions set before, a writer appends after | pin for D13 |
| 11 | `...PendingRowWithIntentIsReclaimed`; `...ReferencedAgainIsNotDeleted` | pin for D4 |
| 12 | `...GarbageStateIsReplacedOnItsToken`; a round by another `Gc` then commits | `CORRUPTED_DATA` from the lease step (`Gc.cpp:6653`) |
| 13 | `...TwoRunsOverGarbageInstallOneBaseline`; `...StoppedRunOverGarbageLeavesTheGarbage` | new path |
| 14 | `CASGCBootstrap.AbsentStateOnAPoolWithGenerationsRefuses` | a fresh `Gc` creates the state (`Gc.cpp:6642-6650`) |
| 15 | `CASGCPoolStatistics.RebuildRoundWritesACompleteObject` | inverts `RebuildLeavesStatisticsUnknown` (`gtest_cas_gc_pool_statistics.cpp:931`) |

Kept: `NewerStateVersionIsNotUndecodable` (`:786`), `HealthyStateRequiresForce` (`:235`), the refusal and hold tests.
Deleted with the give-back: `:1101`, `:1220`, `:1271`, `:1294`. Race tests use a `GET` hook on one key; milliseconds each.

**Integration, one test, 30 s.** Two servers on one pool, `cas_gc_interval_sec` 1.
1. Insert on both; wait for a finished round; read the leader from `system.cas_gc`: 5 s.
2. On the follower the command refuses and names the leader: 2 s.
3. On the leader, with an insert loop running on the follower: the command returns `Queued`; wait for a
   `RoundFinish` row with trigger `Rebuild` and status `Ok`: 10 s.
4. Wait for one regular `RoundFinish` with `Ok`; `SYSTEM CAS FSCK` is clean on both; row hashes are equal: 10 s.
It replaces `test_gc_rebuild_force_on_a_pool_with_gc_history` in `tests/integration/test_cas_cross_table_copy_gc`.

**Soak card.** Two or more servers under inserts, merges, drops and moves between tables. An operator runs
`SYSTEM CAS GC REBUILD FORCE` on the leader at random moments, also across `SYSTEM CAS GC STOP` and `START` on another
server and across a restart of the leader in mid-round. Run to the GC fixpoint. Report against a control pool:
lost blobs (must be 0), `stale-edge`, `unaccounted`, orphan manifests, waiting intents, round duration.

## Work split {#work-split}

| № | Commit | Product files | Days |
|---|---|---|---|
| 1 | Scheduler request, the round wrapper with shared phases, the command's answers, trigger and phase names | `Sched.cpp`, `CasGcScheduler.h`, `Gc.cpp`, `CasGc.h`, `Storage.cpp`, `InterpreterSystemQuery.cpp` | 2.5 |
| 2 | Attempts from `lease.seq`, generation rule, no give-back | `Gc.cpp`, `CasGc.h` | 1.5 |
| 3 | Per-life retry on a moved base | `Gc.cpp` | 0.5 |
| 4 | Memory reset at the commit; statistics object | `Gc.cpp` | 1 |
| 5 | Lost state: run without a lease, commit on the token; bootstrap refusal | `Gc.cpp` | 2 |
| 6 | Pins 6, 7, 9, 10, 11 | tests only | 1.5 |
| 7 | Remove the CLI command; docs | `programs/disks/`, `garbage-collection.md`, `debugging.md`, `configuration.md`, `monitoring.md`, `system.mdx` | 1 |
| 8 | Integration test | tests only | 1 |
| 9 | Soak card | card in the `master` worktree | 3 and a stand |

11 days plus the card. Commits 2, 3 and 6 stand alone; 4 and 5 need 1. Gates per commit, on the exact tree: the
`CAS*` gtest gate, ASan for the touched suites, the fast test, the style check, the touched integration suites.

## Open points for the owner {#open-points}

| № | Question | Recommendation |
|---|---|---|
| 1 | Refuse the GC bootstrap over an absent `gc/state` when `gc/gen/` lists a key? Without it point 2 is false after a restart, and the old lineage's holds are abandoned silently | yes; 0.5 day inside commit 5 |
| 2 | Remove the CLI command in this change, or after the soak card proved the online round? | in this change: the command never worked on a pool with history |
| 3 | Statistics baseline by a regular round that reduces one uncounted shard, not by this round? | yes; separate task |
| 4 | Queued request with a `Queued` answer, or a query that waits for the round? | queued; a waiting form can be added on top |
| 5 | Without `FORCE`: accept only an absent or undecodable state, so a missing run object needs `FORCE`? | yes: one rule an operator can state |
| 6 | Keep the +1 for unowned manifests of live builds (D12)? The first round has no such step; nothing found needs it; removing it wrongly costs data | keep until a proof that every owner has an `AddPrecommit` record or a snapshot row |

## Where the owner's hypothesis does not hold {#hypothesis-limits}

- **Point 1, mechanism.** The rebuild is not the first-round code path. The first round folds deltas from
  `{life_epoch, 1}` and is resumable by cursor; on a pool with history that path holds every trimmed life. Only the
  result contract is shared. The "no special proof" claim holds for the base (D1) and fails for the cut (D2) and for
  the leader's memory (D13): both need their own argument and test.
- **Point 1, literal reading.** "Start from a checkpoint" as the cut is unsound: D2.
- **Point 2, absent object.** A server started after the loss does not fail its round. It bootstraps and commits.
- **Point 2, "the leader runs it".** With an unreadable state there is no leader. Any new-version server runs the
  round, and exclusion is the conditional commit, not a lease.
- **Point 3** holds for leadership. An old server still accepts its own old command.
- **Statistics.** The owner's statistics decision named this command as the baseline. It should not be.

## Not verified {#not-verified}

- Nothing was built or run. D2, D13 and the bootstrap behaviour are from reading only.
- That the snapshot object carries every unfinished part at its id: read from the struct
  (`CAS/Formats/CasRefSnapshotFormat.h:53-59`), not from the publisher.
- That nothing but GC cleanup deletes ref logs or snapshots; read from comments (`Ref.h:797-801`).
- The orphan sweep's premise for a manifest of a live table after a rebuild (`Sweep.cpp`, not re-read).
- What an old 26.6 server does: not read. 26.8 was checked at three lines only.
- `cas-fsck` reports an owned manifest without an edge: only the call site was read.
- Whether a round number that moves back after a lost state harms anything beyond the stuck-removal warning
  (`Gc.cpp:230-238`, `:6278`).
- Latencies, the 19 minutes and the fast-writer limit are assumed. No TLA model covers the rebuild.
- The integration test name and location, and the docs files of commit 7, are taken from the offline design.
