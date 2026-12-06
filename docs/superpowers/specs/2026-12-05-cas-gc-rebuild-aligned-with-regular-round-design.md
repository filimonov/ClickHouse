# CAS GC: one ref-log reader, one intake, and a rebuild that only forgets {#rebuild-aligned}

Code read in the worktree `cas-pr1` at `35f00b97455d`. Nothing was built or run: every claim is from reading.
`CAS/` is `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. Short names: `Gc` = `CAS/Gc/CasGc.cpp`,
`Gc.h` = `CAS/Gc/CasGc.h`, `InDeg` = `CAS/Gc/CasBlobInDegree.cpp`, `InDeg.h` = `CAS/Gc/CasBlobInDegree.h`,
`Rules` = `CAS/Gc/CasIntentRules.cpp`, `Sweep` = `CAS/Gc/CasOrphanManifestSweep.cpp`,
`Recon` = `CAS/Gc/CatalogLifecycleReconciler.cpp`, `Sched` = `CAS/Gc/CasGcScheduler.cpp`,
`Ref` = `CAS/Pool/CasRefProtocol.cpp`, `Ref.h` = `CAS/Pool/CasRefProtocol.h`, `Ckpt` = `CAS/Pool/CasRefCkpt.cpp`,
`Ledger` = `CAS/Pool/CasRefLedger.cpp`, `Cat` = `CAS/Pool/CasRefCatalog.cpp`, `Txn` = `CAS/Pool/CasPartWriteTxn.cpp`,
`Pool.h` = `CAS/Pool/CasPool.h`, `Seal` = `CAS/Formats/CasFoldSealFormat.cpp`,
`IntentsTest` = `src/Disks/tests/gtest_cas_gc_intents.cpp`. `[26.8]` marks lines of `altinity/antalya-26.8` at
`9455f4d53323`. The reader comparison is in `cas-pr1/tmp/regular-round-reader-study.md`; the older-leader trace is in
`cas-pr1/tmp/old-leader-foreign-terminal-trace.md`.

## Decision {#decision}

- **One reader.** Every reader of a ref log uses `walkRefChain` and the shared base reader, the round included.
- **One intake.** A life with a cursor folds the records above it, as today. A life with no cursor gets a
  *first count*: one code path that replays the life from a base to the planned stop. The base is empty or a
  snapshot.
- **The round uses the empty base.** A life the adopted state has no cursor for has lost no ref log (premise P0,
  [Progress](#progress)). The round counts it from its first record, as today, with no prefix walk, no budget
  and no `_ckpt` confirmation.
- **The snapshot base serves the rebuild.** After Stage B, `SYSTEM CAS GC REBUILD` calls the shared first count
  instead of its own replay. It adopts once and deletes nothing, which is what a count from a snapshot requires.
- **A delete needs release evidence.** A count from a snapshot that did not read every record below it is a
  *baseline*. A round that seals a baseline deletes nothing. Deletes resume in a later complete delta round.
- **Prerequisite W1.** A first count deletes released manifests only once "a released manifest is never owned
  again" is enforced by the writer ([W1](#w1)). Until then it retires edges and leaves the manifest to the sweep.
- **"Forget" (Stage D) is DEFERRED.** It needs older leaders to be safe over lives with cleaned logs, which is
  proven for `Live` lives and open for two narrower cases ([Mixed revisions](#compatibility)).
- **Price of the first delivery.** No new round without deletes. Manifests released in a life before its first
  count wait for the orphan sweep until W1 holds.

## Why the regular round has its own reader today {#why-own-reader}

Writer recovery (`Ledger:1212`, `:1226`, `:1331`), the orphan sweep (`Sweep:279`, `:322`, `:345`), `cas-fsck`
(`CAS/Tools/CasFsck.cpp:238`, `:473`, `:499`) and the rebuild (`Gc:6336-6347`) use the shared code. The round decodes
records in three places (`Gc:2267`, `:3238`, `:3613`) and checks links itself (`Gc:2268`, `:3240`, `:3623`, `:3635`).
`walkRefChain` (`Ref:906-1036`) cannot serve it today:

| Need of the round | Where | `walkRefChain` today |
|---|---|---|
| A bad record holds one life; the others continue | `Gc:3593-3648` | Throws `CORRUPTED_DATA` or returns `BaseMoved` (`Ref:929-937`, `:991-1006`) |
| An absent key below the planned stop holds the life | `Gc:3572-3582` | Fails (`Ref:975-984`) |
| A key the plan does not cover is not read | `Gc:3537-3551` | No such bound |
| Read-ahead batched across lives | `Gc:3185-3206`, `:3214-3268` | Own hints, only when the reader's window is above 0 (`Ref:958`) |

Rows 1-3 are walker gaps. Row 4, the slice (`Gc.h:574`) and the witness rule (`Gc:3457-3479`) are round policy.

## One reader {#one-reader}

**Shared record check.** One function decodes a body and checks its link against the expected key and the open
transition. It returns the record or a reason. It replaces the decodes at `Gc:2267`, `:3238`, `:3613` and the body
of `classifyPlannedRecord` (`Gc:2260-2289`). `walkRefChain` uses the same function.

**Changes to `walkRefChain`.**

| Change | Purpose |
|---|---|
| End `Invalid`: key and reason of a body that fails the shared check | The round holds with `BodyUndecodable`; other callers throw as today |
| End `AbsentBelowEnd`: an absent key below `fixed_end` | The round holds with `GapBelowWitness` |
| `RefChainOrigin::covered`: an optional predicate. The walker first tests `id == fixed_end` (`Ref:968`); otherwise a key the predicate rejects is not read and the walk ends `OutsidePlan` | The round passes `plan.isStop(key) \|\| plan.covers(key)` |
| The visitor may reject a record | A malformed owner transition is found in `manifestEdgesOfTxn`, which is visitor work (`Gc:3630-3642`). The round records the hold and the walk ends without counting the record as applied |
| A helper that throws on the new ends | Recovery, the sweep and `cas-fsck` keep today's exceptions in one place |

**Why `isStop` is part of `covered`.** `RefStopPlan::covers` accepts a key at or below the last present sequence
of its epoch (`Gc:2188-2192`). The stop is the key after that, so `covers` rejects it. The round tests `isStop`
first and calls `endAtStop` (`Gc:3531-3535`), and only then ends an uncovered key as `DiscoveryIncomplete`
(`Gc:3537-3551`). Two ordinary cases depend on that order:

- A quiet life: planning reads 10 present and 11 absent. `covers(11)` is false, `isStop(11)` is true.
- An empty life: `last_present` is 0 for its epoch and the stop is `{life_epoch, 1}`. Same.

Every other key `covers` rejects stays rejected: a key past a plan that ended at a terminal record, an
undecodable body or the crossing limit (`Gc:2176-2178`), and a key of an epoch planning never reached.

Only malformed stored records become a hold; other exceptions propagate, as at `Gc:3600-3606`.

**How the round calls it (Stage A).** Origin: `first_key` = the life's expected key, `open_transition` = the one
the round holds, `ckpt_token` unset (`Ref.h:763-764`), `fixed_end` = `plan.stop` when the plan has one, `covered` as
above. The reader is an adapter over the round's read-ahead that reports a window of 0, so the walker issues no
hints (`Ref:958`; `RetainedRefBodiesReader` does the same, `Gc:2297-2306`). A walk ending `AbsentKey` at `fixed_end`
goes to `endAtStop`. Stage A reads no base and confirms no `_ckpt`. Planner, witness rule, slice, partial cursor
and visitor error handling stay where they are.

**Base reader with a result.** `readCheckpointSnapshotBase` throws `CORRUPTED_DATA` for an absent log, predecessor
seal or snapshot (`Ref:1153-1159`, `:1175-1183`, `:1206-1212`), and the bounded helper turns that into `BaseMoved`
only when `_ckpt` moved (`Ref:1257-1261`). It gets an explicit result: the base, or `Unavailable` with the key and
whether it was absent or malformed. A throwing adapter keeps today's behaviour for recovery, the sweep and
`cas-fsck`. Introduced in Stage B.

**Outside the walker:** `planRefStops`, read-ahead, the witness rule, manifest reads, holds, memo, events, slice.

## Delete evidence {#delete-evidence}

**Required invariant.** For every admitted body delete of incarnation `X`, every ownership chain that could still
justify using that incarnation meets one of:

- an owner represented by a surviving edge in the deleting cut;
- a release folded in the deleting round that touches `X`;
- a fresh writer observation that forces another incarnation or prevents publication.

The cut covers every `Live` or `Removing` life of the frozen catalog, with genuine chain frontiers. Trusted-copy
ownership overlaps its source ownership, with no identity resurrection ([W1](#w1)).

**The GC portion.** A body delete in round `M` needs: `M` unsuppressed, a `pending` row for `X` in the adopted
parent, `X` at zero and untouched in `M`, and a `HEAD` that shows the row's incarnation (`Rules:140-147`,
`Gc:1183-1194`, `InDeg:683-689`). For every life `L` of `M`'s catalog cut:

- **E1, owners.** The graph has an edge for every owner of `L` at `L`'s stop.
- **E2, releases.** There is a position `h(L)` such that every record of `L` at or below `h(L)` was durable before
  `M` read the catalog, and every release above `h(L)` up to the stop was folded in `M` and touched its blobs.

E1 and E2 supply the GC portion of the invariant. They are sufficient together with the frontier and writer
premises; a complete frontier alone is not.

**Proof sketch.** Suppose an owner `O` names `X` when the delete is sent. By E1 and the zero, `O`'s grant is above
its life's stop, or its life is outside the cut. Both mean the grant was appended after `M` read the catalog. A
`Materialized` grant sends the blob `HEAD` and reads the intent after its edge is durable (`Txn:430-456`), so the
writer publishes another incarnation and the conditional delete misses. A `TrustedManifest` grant sends neither
(`Txn:1074-1091`). It relies on a committed source `S` that owned `X` when the grant became durable
(`Txn:1055-1060`, `:1082-1084`). If `S` owns `X` at its stop, E1 contradicts the zero. If `S`'s grant is also late,
repeat for `S`; time decreases. Otherwise `S` was released at or below its stop and after `M` read the catalog. By
E2 that release is above `h` and touched `X`. A touched zero is carried (`Rules:147`).

**Which intake supplies E2.**

| Intake of `L` in round `M` | `h(L)` | E2 |
|---|---|---|
| Records above a cursor | The cursor. An earlier round sealed it | Yes: every delta touches (`InDeg:989`) |
| First count from the empty base | Below the first record | Yes, when every committed release was retired |
| First count from a snapshot, every record below it read (Stage C) | The greatest cursor any state sealed | Yes, when every committed release was retired |
| First count from a snapshot, records below it not read | None: nothing orders the snapshot against the catalog read | No: a baseline |

**The reported trace.** A count from a snapshot that may delete in its own round loses a body:

| Step | Code | Holds |
|---|---|---|
| `A` is counted, `B` is not and owns `X`. `A` drops its edge; a suppressed round condemns and commits `pending(X)` | `Rules:95-97`, `Gc:4437-4444` | Yes |
| The next round reads the catalog once and samples `_ckpt` later | `Gc:2461-2468`, `:2884` | Yes |
| `C` becomes `Live` after that read; the round does not walk it and owes it no proof | `Gc:2479-2480`, `:2957-2982`, `:4346-4352` | Yes |
| `C` copies `B`'s part: no blob `HEAD`, no intent read | `Txn:1074-1091`; `IntentsTest:4096-4099` | Yes |
| `B` releases the part and publishes a snapshot that includes the release | Owners only: no delta names `X` | Yes |
| Every catalog life proven; `X` is an untouched zero beside its row: `DeleteBody` while `C` owns `X` | `Rules:144-147` | Yes |

Today's code does not have this hole: no path derives edges from a snapshot and may delete. The regular round
starts a life without a cursor at `{life_epoch, 1}` (`Gc:3387-3388`); a cold cursor resumes at its exact successor
(`Ref:1108-1133`); `rebuildBaselineUnlogged` derives edges from snapshots (`Gc:6346-6347`) and deletes nothing
([Rebuild](#rebuild-shared-intake)). `IntentsTest:4125-4157` pins the mechanism with a newborn destination.

**Rule.** A round that seals a baseline is suppressed: one more term in `suppressed_by_intake` (`Gc:4351-4352`). It
commits its cursors and edges. Deletes resume in a later complete delta round: one whose every life has a cursor
an earlier round sealed, or a first count with E2. One such round is enough: its cursors predate its catalog read;
a trusted copy made before that read is in the destination's count or suppresses; a copy made after it traces to
an owner at the cut or to a release touched in that round. Releases below the earlier snapshot predate the read.

## Prerequisite W1: no regrant of a released manifest {#w1}

**Statement.** Once a committed binding to `ManifestId m` is removed, no later record grants `m` again. The only
grant of an existing `m` allowed is reaffirming a binding that is current.

**Why it is not established.** The mint check accepts an id that is either the current committed binding of the
ref (`Txn:893-895`) or staged by the same transaction (`Txn:816`, `:896-900`). Promotion retires the build sequence
(`Txn:1162`) but does not clear `alive` (`Txn:260-262`) or the staged set. API-level trace: transaction `T` stages
and promotes `m`; another operation removes `m`'s binding; a first count retires `m` and schedules it for cleanup;
above the stop `T` calls `precommitAdd(m)` again and passes the mint check; the cleanup deletes `m` while it is
owned. The production wrappers inspected end the transaction after promotion; no caller of the trace was found
and none was excluded.

**Who depends on it.** Manifest cleanup by a first count (step 7 of [One intake](#one-intake)). Today's delta fold
relies on the same assumption when it puts a released manifest into `mf_cleanup` (`Gc:3770`); this design does
not change that path.

**What it needs.** A writer rule that refuses a grant of a released id and still accepts a reaffirmation of the
current binding, plus a test of the trace above. The writer change is not designed here.

**Until it holds.** A first count retires the edges of a released manifest, so its blobs are touched and
condemned as usual, but does not add the manifest to `mf_cleanup`. The orphan sweep decides it later under its own
premise (`Sweep:496-501`). Stage B adds the bytes it retains per class to the round log.

## What a snapshot does not carry {#snapshot-limits}

A snapshot equals the folded logs at or below its id for the set of live owners. It is not equal for release
evidence, and a delete needs both.

| Question | Folded logs | Snapshot |
|---|---|---|
| Which owners are alive at its id (E1) | Yes | Yes, equal |
| Which manifests were released, and whether before the round's catalog read (E2) | One record each | No |
| Which parts were removed below its id | One record each | No |
| That the terminal record was folded | The fold records evidence (`Gc:3779-3782`) | Only `isTerminal`; evidence is derived |

So a count from a snapshot is a baseline unless Stage C read below it; parts removed below it are invisible
([Garbage](#garbage)); cleanup evidence of a terminal life comes from the recovered state; a hold at or below the
snapshot is passed, because the snapshot is the writer's own state after that position (`Gc:6422-6425`).

## One intake {#one-intake}

| Life | Intake | Sealed cursor |
|---|---|---|
| Has a cursor | Records above the cursor to the planned stop. Unchanged | Greatest applied record |
| No cursor | First count | Greatest applied record; the base id when no tail record applied; `0-0` for an empty life |

**Base.** The caller chooses it. The round passes the empty base: `walk_from` = `{life_epoch, 1}` whatever `_ckpt`
names, as today (`Gc:3387-3388`). The rebuild passes the `_ckpt` sample: `chooseRecoveryGrounding` gives the
snapshot or nothing, and `walk_from` = its successor or `{life_epoch, 1}` (`Ckpt:44-55`).

**First count.**

1. Plan the stop from `walk_from` with `planRefStops`; the rebuild passes no crossing limit (`Gc:6340-6342`).
2. Read the base through the base reader. An empty base reads nothing.
3. Replay `walk_from` to the stop with the shared walker: `fixed_end` = the stop when the plan has one, `covered`
   as in [One reader](#one-reader). A snapshot base sets `ckpt_token` and confirms it after the end; the empty
   base does neither ([Progress](#progress)). The visitor applies each record to the owner table and collects
   removal targets.
4. Apply the witness rule at the stop as `endAtStop` does (`Gc:3457-3479`).
5. Owners at the stop: read each manifest and stage `+1` per blob (`foldManifestEdges`, `Gc:1748-1827`). A
   precommit whose manifest is absent and whose build is under the floor is skipped (`Gc:3696-3711`). Any other
   absent manifest holds the life with `ManifestBodyMissing`. The skip never applies to a committed owner.
6. Releases: for each removal target that is not an owner at the stop, read its manifest. Present: retire its
   edges with `BlobSourceRetirement`. Absent precommit: skip, as `Gc:3686-3687`. Absent committed manifest: no
   touch is possible, so the count is a baseline.
7. Manifest cleanup: a retired manifest enters `mf_cleanup` only when W1 holds ([W1](#w1)).
8. A terminal state hands `{ns, remove_txn_id}` to the life row's cleanup evidence, as `Gc:6440-6443`.
9. Merge deltas, retirements, cursor and evidence together, or nothing. No state has edges without the cursor.

**Slice.** An empty-base count cut by the slice seals the greatest applied record as its cursor, with the owners
at that record, and the life stays unproven this round, as today (`Gc:3553-3558`). The next round takes the delta
intake from that cursor. A snapshot-base count is all or nothing.

**Outcomes.**

| Outcome | For the life | Round |
|---|---|---|
| Completed with E2 | Cursor and edges; proven when the stop is a frontier | May delete |
| Completed as a baseline | The same | Suppressed |
| Snapshot base: `_ckpt` moved; checked first on every failure and after the walk | Nothing sealed. No restart inside the count | Suppressed: the life is unproven |
| Snapshot base: base object absent or malformed, `_ckpt` unchanged | Anomaly and `CheckpointUnusable`, as an unusable `_ckpt` today (`Gc:3364-3383`). No exception | Suppressed |
| `Invalid` or `AbsentBelowEnd` in the tail | Hold at that key with today's words; cursor below it for the empty base, none for a snapshot base (valid grammar, `Seal:289-301`) | Suppressed |
| Plan ends at a terminal record | The walk ends `Terminal`; proven; cleanup evidence sealed | As its class |
| Plan ends at any other record without a stop | The walk ends `OutsidePlan`, or `Invalid` at that key. Nothing is read past the plan | Suppressed |
| Scheduler stop (`Stopped` discards a replay, `Ref:1303-1304`) | Nothing sealed. `Stopped` is never used to cut work | Suppressed |
| Transport error or an exception that is not a malformed record | Propagates | Fails |

**Against today's walk of a life without a cursor.** Edge set, cursor and touch set are equal whenever today's
walk applies the same records with every manifest readable. Differences:

| Case | Today | First count |
|---|---|---|
| A released manifest | In `mf_cleanup` (`Gc:3770`) | In `mf_cleanup` only once W1 holds; otherwise the sweep |
| A committed removal whose manifest is absent | Hold (`Gc:3713-3757`) | Completes as a baseline |
| A precommit `+1` with an absent body that a later record removes | Hold at the `+1` | Not an owner at the stop; skipped |
| No usable `_ckpt` and no log at or below a listed snapshot | The round throws (`Gc:3298-3313`) | The walk from `{life_epoch, 1}` meets an absent key below the `_ckpt` witness and holds (`Gc:3457-3479`); one life unproven |

**Memory.** A staged delta or retirement is 64 B (`InDeg.h:307`). The round keeps them in memory until the merge
(`Gc:4660-4668`), as today's walk does for its per-record deltas; a first count stages no more rows than that walk
for the same records. The rebuild keeps its bounded staging ([Rebuild](#rebuild-shared-intake)).

## Progress and reclaim starvation {#progress}

**Premise P0.** A `Live` or `Removing` life without a cursor in the adopted state has lost no ref log.
Discriminator: cleanup deletes a log only at or below the cursor of the state its round committed (`Ref:881-882`;
`Gc:5040-5043` passes `0-0` for a life without a row) and skips a life whose `_ckpt` names no snapshot
(`Gc:5052-5053`). A cursor of a cut life is never lowered or dropped: rows are carried for every life of the cut
(`Gc:220-226`, `:2558`); the three writes of `last_folded_ref_id` start from the parent's cursor and only advance
(`Gc:3296`, `:3785`, `:3831`), copy it (`Gc:4062`), or are the rebuild, which seals a cursor for every life of its
cut or refuses (`Gc:6364-6368`). A lost `gc/state` makes rounds refuse (`Gc:6882-6892`). P0 is the premise today's
round already uses (`Gc:3298-3302`, `:3387-3388`). It is false after a forget, which is why Stage D is deferred.

**The two starvation traces.**

| Trace | What the first delivery does | Why progress is guaranteed |
|---|---|---|
| A new table whose prefix exceeds a prefix budget in every round | No prefix walk and no budget exist in the round: the count reads from the first record | The slice cuts it with a partial cursor, as today; the next round continues from that cursor |
| A busy life publishes a snapshot between the `_ckpt` sample and the end of every count | The empty-base count does not confirm `_ckpt` | Proof below |

**Proof that the empty base needs no `_ckpt` confirmation.** The confirmation exists because "only an unchanged
token proves the end was not made by cleanup" (`Ref.h:802-803`). Under P0 no key of the life was ever deleted, and
ref log keys are created once, so every key the walk reads holds its first occupant, and every key it reads absent
was never written. A moved `_ckpt` changes no record. Today's round reads such a life the same way and confirms
nothing (`Gc:3387-3388`).

**Where the confirmation stays.** A snapshot-base count. There P0 is not assumed: a deposed leader holding an older
cursor `c` may still clean, and once `_ckpt` moves to `S'` it may delete tail keys at or below `c` and below `S'`
(`Ref:881-884`). The rebuild keeps today's policy: three restarts, then a refusal that names the moved checkpoint
(`Gc:6332-6362`, `Ref.h:852`). Nothing is committed. That exposure is today's.

**What remains, stated as exposure.** A pool whose intake does not fit one slice has no round with every life
proven, so no round deletes. Today's round has the same exposure (`Gc:3553-3558`, `:4346-4352`); the partial cursor
keeps per-life progress. The first delivery adds no cause.

- **Trigger:** first counts and deltas of one round exceed the 30-minute slice (`Gc.h:574`), every round.
- **What an operator sees:** `deletion_suppressed` set (`Gc.h:222`) with `namespaces_proven` below
  `namespaces_in_frontier` (`Gc.h:224-225`) in consecutive rounds, and the round log's counts of lives cut by the
  slice. See [question 3](#open-questions).

**Not covered.** P0 was checked in `CasGc.cpp` only; `cas-migrate-pool` also writes `gc/state`
(`CAS/Tools/CasMigratePool.cpp:528`).

## Rebuild on the shared intake {#rebuild-shared-intake}

Today's command stays. After Stage B its per-life replay is replaced by the shared first count with the snapshot
base. This is an explicit step of the first delivery (Stage R).

**Why it is possible.** The rebuild already runs the first count's steps with its own code: grounding,
`planRefStops` without a crossing limit, a bounded replay to the stop with a confirmed `_ckpt`, owner manifests
read with `foldManifestEdges`, terminal evidence (`Gc:6332-6368`, `:6385-6417`, `:6442-6443`). The shared count
returns a per-life outcome instead of throwing; the rebuild maps it to its own policy:

| Shared outcome | Rebuild policy (kept) | Today |
|---|---|---|
| `_ckpt` moved | Re-read `_ckpt` and call again; after three restarts refuse with "retry later" | `Gc:6353-6362` |
| Undecodable `_ckpt` | Throw `CORRUPTED_DATA` | `Gc:6317-6320` |
| Committed owner manifest absent | Refuse: data loss | `Gc:6391-6398` |
| Precommit manifest absent, skipped or held | Refuse: retry after the writer finishes | `Gc:6409-6417` |
| Releases (step 6), `mf_cleanup` (step 7) | Not requested: a graph built from nothing has no edge to retire, and the rebuild condemns nothing | Not read |

**Why the snapshot-count restriction already holds.** A count from a snapshot must not authorize destructive work
in its own round ([Delete evidence](#delete-evidence)). The rebuild does none:

- Edge-only fold: no head source, no create hook, no row (`Gc:6258-6260`, `:6463`).
- Condemns nothing (`Gc:6447-6455`); every `condemned_summary` entry is zero (`Gc:6484-6485`).
- `mf_cleanup_unused` is filled and never read (`Gc:6299`, `:6391`, `:6409`).
- No body, intent, manifest, ref log or snapshot delete anywhere in `Gc:5877-6588`. Its mutations are the runs, the
  seal, one conditional `gc/state` write (`Gc:6546-6549`) and the catalog drain (`Gc:6131-6141`), which acts on the
  adopted parent's evidence, not on the rebuild's count.

It adopts once. The next round has a cursor for every life of the rebuild's cut, sealed before that round's
catalog read, so it is a complete delta round for those lives.

**What remains rebuild-only.**

| Lines | What |
|---|---|
| `Gc:5877-6111` | Trigger, refusals, health check, source seal choice (`:5925-6078`), lease without steal |
| `Gc:6126-6200` | Catalog drain, frozen hot LIST and catalog cut, checkpoint witnesses, generation-0 validation |
| `Gc:6206-6289` | Numbering; bounded edge staging with a lease renewal per flush |
| `Gc:6303-6444`, reduced | Loop over the cut: call the shared count, the policy table above, hold carry (`:6425-6436`), route deltas |
| `Gc:6445-6588` | Zero summaries, seal, statistics, one conditional write, sweep cursor and memo reset |

`Gc:6327-6417` (grounding, planning, bounded replay, owner manifest reads; about 90 lines) moves into the shared
count. What the rebuild still does on its own: atomic replacement of `gc/state` (replace under the lease, on the
token of an undecodable state, or create; `Gc:6546-6549`); lost-state handling (generation above every listed one,
attempts without a lease, `Gc:6232`, `:6243-6255`); bounded staging with per-flush lease renewal; refusals.

## Release evidence below a snapshot base (Stage C, deferred with D) {#prefix-evidence}

In the first delivery no round counts from a snapshot, and the rebuild deletes nothing, so Stage C has no
consumer. It ships with Stage D. What is established for it:

**The rule.** Before sealing, a snapshot-base count walks `{life_epoch, 1}` to `fixed_end` = `walk_from` and
collects removal targets. Each target that is not an owner at the stop is retired for its touch; none enters
`mf_cleanup`. The count has E2 when that walk ends at `walk_from` and every committed release was retired. The
prefix walk is part of the admitted count and has no budget of its own, so no budget can turn it into a baseline.

**Proof.** Let `c` be the greatest cursor any state sealed for the life. Ref logs are deleted only at or below a
sealed cursor (`Ref:881-884`, `Gc:5040-5043`), so a key above `c` holds its own record. The walk reaches a key of
sequence above 1 only from the key before it, and a head only over the seal that head names (`Ref:84-93`,
`:108-124`). Going back from the base, while the key is above `c` the record is genuine and its predecessor is
genuine; the first predecessor at or below `c` ends the induction. A foreign record cannot make the walk skip a
record above `c`. A foreign record can name a removal target (`gtest_cas_gc_bounded_walk.cpp:1192-1250`), hence
touch only: an extra touch defers a delete; an extra manifest delete could lose a part.

**Open for Stage D.** After a forget the confirmation is needed (a deposed cleaner, [Progress](#progress)), so a
busy life can void its count in every round. No progress mechanism is proven for that case.

## "Forget" (Stage D, deferred) {#forget}

**Not in the first delivery.** Entry condition, one of:

1. The open cases of [Mixed revisions](#compatibility) are proven impossible, or repaired in every older revision
   that can lead the pool.
2. A minimum-leader-version premise the product can check. Today nothing records a leader version: `GcLease` has
   `owner` and `seq` only (`CAS/Formats/CasGcStateFormat.h:15-19`).

Until then today's rebuild command stays, on the shared intake.

**The command as designed.** The trigger and its refusals stay (`Sched:221-271`). Four steps:

| # | Step | Today | Kept because |
|---|---|---|---|
| 1 | Source seal: the one `gc/state` names, else the newest listed; refuse when unreadable | `Gc:5925-6078` | Trace H |
| 2 | Number the new state | `Gc:6206-6232`, `:6243-6255`, `:6458` | Trace N |
| 3 | Seal with no run, a zero `condemned_summary` for every shard, and the holds and cleanup evidence of the source seal, no cursor | `Gc:6422-6436`, `:6484-6485`; `Seal:146-167`, `:303-311` | Traces H and R |
| 4 | One conditional write of `gc/state`; reset both sweep cursors and the memos | `Gc:6546-6549`, `:6557-6561`, `:6575-6580` | Trace W |

- **Trace N.** No key under `gc/gen/` is written twice with different bytes (`InDeg:458-481`). Over a readable
  state: generation `snap_generation + 1`, attempt = a lease `seq` that never goes back (`Gc:6243-6255`). Otherwise
  above every listed generation (`Gc:6232`), and no round writes under `gc/gen/` while `gc/state` is lost.
- **Trace H.** A held life whose hold is dropped reads the absent key with no witness and proves the frontier
  (`Gc:3457-3479`). The carried hold is itself a witness (`Gc:3061-3082`).
- **Trace R.** A `Removing` row is erased only when its life row has cleanup evidence and no hold
  (`Recon:104-108`). The janitor leaves a catalog-named life alone (`CAS/Gc/CasNamespaceJanitor.cpp:150`), so the
  evidence is carried rather than re-derived from a count.
- **Trace W.** Plain deletion of `gc/state` fails: rounds throw or refuse to bootstrap (`Gc:6882-6892`).

**The window after a forget.** Every delete is behind the existing gate in a suppressed round: body
(`Rules:142-143`, `Gc:1183-1194`), intent (`Rules:108`, `:119-120`, `:132-133`), orphan intent adoption
(`Gc:4463-4467`), removed-part manifest (`Gc:1560-1568`), orphan manifest (`Gc:4497-4498`), ref logs and snapshots
(`Gc:4957-4960`). Condemnation in the window is today's: a later count's `+1` drops the row (`Rules:103-111`). A
deposed leader's admitted delete is not recalled, as today (`Gc:1151-1204`, `:6557-6561`).

## Compatibility and mixed revisions {#compatibility}

**Stored format.** No stored word, key or format changes. A hold without a cursor is valid grammar
(`Seal:289-301`). Cleanup evidence needs only a nonzero id (`Seal:303-311`). `[26.8]` has byte-identical intent
rules and seal and state formats. `antalya-26.6` cannot lead this pool (`Gc:5965-5967`).

**First delivery (A0, A, B, R).** A cursor sealed by a first count is an ordinary cursor for a leader of any
revision. A leader without the first count reads a life without a cursor from its first record, as today. No
forget exists, so P0 holds for every leader.

**Stage D: proven.**

- **No terminal record under a key of a `Live` life.** Discriminator: the only builder of a terminal record is
  `dropNamespaceImpl` (`Ledger:5887`, op at `:6189-6191`). Its append re-reads the catalog and requires the exact
  incarnation to be `Removing` before allocating the id (`Ledger:4188-4202`). `Live -> Removing` is one-way
  (`Cat:522`; `Ledger:1083`), and incarnations are fresh per admission (`Cat:417-418`), so keys of different lives
  are disjoint. Same gate in `[26.8]` (`Ledger:4229`). The review's trace (a foreign terminal ends an older
  leader's walk of a `Live` life) needs such a record and cannot happen through the writer.
- **An older leader meeting an absent first key holds.** `[26.8]` starts at `{life_epoch, 1}` (`[26.8] Gc:3355`),
  plans the absent key as the stop and calls `endAtStop`, whose witness is the `_ckpt` snapshot id above it
  (`[26.8] Gc:3073-3074`, `:3435-3446`). The hold sets `suppressed_by_intake` (`[26.8] Gc:4285-4286`): no delete,
  no ref cleanup.
- **No defect today.** Cleanup needs a cursor (`Ref:881`), and a life without a row has `0-0`
  (`Gc:5040-5043`), so no key is emptied before a first count.

**Stage D: open.**

| Case | What it needs | Damage if real |
|---|---|---|
| A stray terminal below a snapshot of a `Removing` life | A deposed mount that still passes its fence after its successor appended, published a snapshot and was cleaned | Early reclaim inside a life whose removal is irrevocable |
| A non-terminal stray behind an intact prefix | (1) a deposed epoch's unresolved append at the slot `K` its successor tombstoned; (2) cleanup emptied `K` but kept the logs below and after it (incomplete listing or a partial bulk delete, `[26.8] Gc:4984-5031`); (3) the late create lands at `K`, then a forget drops the cursor. The older leader folds the stray, seals cursor `K`, and the next round resumes over the head whose backlink is `K` (`Ref:1123-1125`) | A live blob loses its edge |

Not verified: the body-delete rule at the end of the second case; the `antalya-26.6` walk (bounded by
`_ckpt.committed_through`). Clearing holds an older leader sealed below a snapshot is not designed.

## Garbage below a base {#garbage}

| Class | Part | Seen by a first count | Reclaimed |
|---|---|---|---|
| G1 | Released in the tail, manifest exists | Yes, step 6 | Blobs by the retirement touch (`InDeg:993-1002`, `Rules:95-97`); the manifest by `mf_cleanup` once W1 holds, else by the sweep |
| G2 | Released at or below a snapshot base, manifest exists | Only with Stage C | Blobs as G1, the manifest by the sweep. Without Stage C both wait for the sweep |
| G3 | Released and the manifest is gone | No | Blobs leak unless an intent exists |

In the first delivery G2 arises only in the rebuild, as today. The sweep needs the sealed cursor in a writer epoch
above the manifest's build epoch (`Sweep:496-501`), among other conditions; 100 deletes per round, one pass per
3600 s (`Pool.h:94`, `:98`, `:99`).
The retained-bytes metric counts manifest bytes, not blob bytes.

## What is deleted {#deleted}

| Removed | Where | Replaced by | Stage |
|---|---|---|---|
| Three record decodes and the link checks of the round | `Gc:2267`, `:3238`, `:3613`, `:3610-3648` | The shared record check and `walkRefChain` | A |
| The round's per-record intake of a life without a cursor, and the baseline guard | `Gc:3298-3313`, the no-cursor case of `:3519-3805` | First count from the empty base | B |
| Rebuild: grounding, planning, bounded replay, owner manifest reads | `Gc:6327-6417` | The shared first count | R |
| Rebuild: the command itself | `Gc:5877-6588` except the steps of [Forget](#forget) | Forget, then rounds | D |

## Tests {#tests}

**Stage A fence.** No request-sequence golden of a regular round exists (`gtest_cas_gc_rebuild_read_ahead.cpp:447-449`
pins a multiset, `gtest_cas_gc_pool_statistics.cpp:158-169` written objects). A0 writes one at `gc_io_concurrency`
1, where every take is the inline read (`Gc:2440-2441`): several lives, an epoch crossing, each hold reason, a
slice cut, a cold resume, an empty life, and a quiet life whose stop is the ordinary absent key after the last
present one. After Stage A the sequences and sealed bytes are identical. Unchanged and green:
`gtest_cas_ref_intake.cpp`, `gtest_cas_gc_bounded_walk.cpp`, `gtest_cas_gc_arithmetic_intake.cpp`,
`gtest_cas_gc_hold_grammar.cpp`, `gtest_cas_gc_frontier_gate.cpp`, `gtest_cas_gc_read_ahead.cpp`,
`gtest_cas_gc_round*.cpp`. Conditions a user cannot reach are unit tests.

| Group | Test | Asserts |
|---|---|---|
| Stop | Empty life; quiet life with stop = last present + 1; plan ending at a terminal record, a malformed record, a non-forward seal | The first two prove the frontier; no key above the plan is requested |
| Blocker | `CASGcIntentsNewbornCopy` extended: the source counted from a snapshot; at `AfterCatalogRead` the copy, the drop and a snapshot publication | The round is suppressed and sends no delete for the body; a later round folds the newborn's grant and drops the row |
| Evidence | New table, parts added and removed, with and without snapshots before its first round | Equal edge set, cursor and touch set to today's walk; released manifests not in `mf_cleanup`; not suppressed |
| Starvation | A new table of many records past several snapshots, created in every round, slice cut inside it | Partial cursors advance; deleting rounds occur once each table is complete |
| Starvation | A writer publishes a snapshot between the `_ckpt` sample and the end of the count, in every round | The empty-base count seals; the round is not suppressed |
| Base | Rebuild: `_ckpt` moves during the replay one, three and four times | Sealed; sealed; refusal and `gc/state` untouched |
| Base | Rebuild: base log, predecessor seal or snapshot absent with `_ckpt` unchanged | Today's refusal or exception |
| W1 | A released manifest found by a first count | Retained; counted by the retained-bytes metric; its blobs condemned |
| Rebuild | The rebuild on the shared intake against today's rebuild on one store image | Equal request multiset, edge sets, cursors, holds and evidence; no delete request |
| Holds | Hold in the tail of an empty-base count | Cursor below it, hold sealed, round suppressed |

Stage D adds: an older leader over a forgotten life with a terminal and a non-terminal stray; a soak forget.

## Stages with estimates {#stages}

| Stage | Content | Alone it is | Days |
|---|---|---|---|
| A0 | Request-sequence goldens of the round's intake, stop cases included | Tests only | 3 |
| A | Shared record check; new ends, `covered` with the stop, visitor rejection; the round reads through `walkRefChain` | No behaviour change: A0 goldens byte for byte | 6 |
| B | First count (empty and snapshot base); base reader result; releases without manifest cleanup; terminal evidence; baseline rule; the round counts a life without a cursor from the empty base with today's partial cursor; retained-bytes metric | Safe; no new suppressed round | 8 |
| R | The rebuild calls the shared first count; its policy table; equivalence with today's rebuild | Same command, same results | 3 |
| C | Release evidence below a snapshot base | No consumer before D | 4, deferred |
| D | Forget; old rebuild code deleted | Needs its entry condition | 5, deferred |

First delivery: A0, A, B, R, 20 days. Stage A is the riskiest: a changed request order or a lost hold is invisible
to edge-set tests. W1 is separate writer work, not estimated. Estimates are not measured.

## Options rejected {#rejected}

| Option | Why rejected |
|---|---|
| A count from a snapshot that may delete in its own round | The trace in [Delete evidence](#delete-evidence) |
| A snapshot base in the round, with a prefix budget | Starves reclaim: a large new table each round, or a busy life that moves `_ckpt` each round |
| Choose the empty base because `{life_epoch, 1}` reads present | Rests on an absent read. The round's empty base rests on P0, not on a read |
| Narrow the baseline rule to body deletes only | Each other destructive site would need its own proof |
| Restart a count inside the round after `_ckpt` moved | The new base can lie beyond the planned stop |
| Ship forget with an operating rule "upgrade every leader first" | Nothing enforces it; the open cases stay |
| Delete `gc/state` and let the bootstrap run | Fails at `Gc:6882-6892`; without those refusals, traces H and N |
| Relax the sweep's epoch rule | It would rest on an absent read |

## Answers to reviews {#review-answers}

| Review | Finding | Answer | Section |
|---|---|---|---|
| 1 | Suppression does not suppress condemnation; a reset does not fence a deposed delete; "newest decodable seal" loses holds | Accepted: the claim is "no delete"; true of today's rebuild; newest seal or refuse | [Forget](#forget) |
| 1 | Planned stop and sealed cursor conflated | Accepted. The cursor is the greatest applied record | [One intake](#one-intake) |
| 1 | Memory, garbage below the base, the window, empty lives | Terms listed; G1 to G3; tests by group; an empty life has cursor `0-0` | [One intake](#one-intake), [Garbage](#garbage), [Tests](#tests) |
| 2 | BLOCKER: a count by state loses the touch evidence | Confirmed. E1 and E2; a baseline round deletes nothing | [Delete evidence](#delete-evidence) |
| 2 | The base can move; plans without a stop | No restart inside a count; `covered` bounds the walk | [One intake](#one-intake) |
| 2 | Stage A changes behaviour; no golden; base reads throw | The round's origin kept; A0 is new work; explicit base result | [One reader](#one-reader), [Tests](#tests) |
| 2 | Terminal lives lose cleanup evidence | Sealed with the cursor; carried through a forget | [One intake](#one-intake), [Forget](#forget) |
| 2 | "Upgrade all servers first" is not compatibility | Accepted; Stage D deferred with an entry condition | [Mixed revisions](#compatibility) |
| 2 | Zero summaries; numbering; sweep predicate; manifest vs blob bytes | Accepted | [Forget](#forget), [Garbage](#garbage) |
| 3 | BLOCKER: an older leader after a forget accepts a foreign terminal below a snapshot | Impossible for a `Live` life (only `dropNamespaceImpl` writes a terminal, after reading `Removing`). Two narrower cases open. Stage D deferred | [Mixed revisions](#compatibility), [Forget](#forget) |
| 3 | `covered` rejects the planned stop | Accepted: `isStop \|\| covers`, stop equality first; empty life and quiet life in A0 | [One reader](#one-reader), [Tests](#tests) |
| 3 | Stage C does not prevent starvation: prefix budget; `_ckpt` motion | The round counts from the empty base under P0: no prefix walk, no budget, no confirmation, today's partial cursor. Stage C moves to D | [Progress](#progress) |
| 3 | "A released manifest is never owned again" is not enforced | Named prerequisite W1; until it holds a first count does not delete manifests | [W1](#w1) |
| 3 | Required invariant; "round k+1" | Adopted; "a later complete delta round" | [Delete evidence](#delete-evidence) |
| 3 | The janitor does not erase a named life's stream | Trace R corrected | [Forget](#forget) |

## Open questions for the owner {#open-questions}

1. **W1.** Ship Stage B with first counts leaving released manifests to the sweep, and treat W1 as separate writer
   work that also covers today's delta fold? Recommendation: yes. What the answer changes: "no" makes B wait for
   the writer rule; "yes" retains manifests of parts released before a table's first count until the sweep takes
   them, measured by the retained-bytes metric.
2. **Stage D entry.** Pursue condition 1 (prove or repair the two open cases, with a `[26.8]` backport if a repair
   is needed) or condition 2 (a minimum-leader-version word)? Recommendation: condition 1 as a read-only
   investigation first. What the answer changes: condition 2 adds a stored word to `gc/state`, a format change that
   needs its own coordinated PR.
3. **Slice starvation.** Accept that a pool whose intake exceeds one slice in every round never deletes, as today,
   with the operator signal of [Progress](#progress)? Recommendation: accept. What the answer changes: "no" needs a
   per-life delete gate instead of the round-wide one, which is a new design.

## Not verified {#not-verified}

- Nothing was built or run; estimates and retained storage are not measured.
- P0 against `cas-migrate-pool`'s write of `gc/state` (`CAS/Tools/CasMigratePool.cpp:528`), decommission and
  `cas-fsck` legacy markers.
- That today's round orders lives so a slice-cut round still advances some life every round; progress per round is
  today's and was not re-proven.
- That a life has no record before it is `Live`: read from the comment at `Gc:2461-2480`, not traced in the writer.
  Today's delete proof uses the same fact.
- A production caller of the W1 trace; the inspected wrappers end the transaction after promotion.
- That only GC deletes a manifest a record names (`Txn:1372-1390` was read), and that every caller of
  `adoptEvidence` keeps the source owner until the destination precommit is durable (`Txn:1082-1084`).
- Stage D: the non-terminal stray's end, the 26.6 walk, two live mounts. `[26.8]` lines are from the trace study.
