# CAS GC: one ref-log reader, one intake, and a rebuild that only forgets {#rebuild-aligned}

Code read in the worktree `cas-pr1` at `35f00b97455d`. Nothing was built or run: every claim is from reading.
`CAS/` is `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. Short names: `Gc` = `CAS/Gc/CasGc.cpp`,
`Gc.h` = `CAS/Gc/CasGc.h`, `InDeg` = `CAS/Gc/CasBlobInDegree.cpp`, `InDeg.h` = `CAS/Gc/CasBlobInDegree.h`,
`Rules` = `CAS/Gc/CasIntentRules.cpp`, `Sweep` = `CAS/Gc/CasOrphanManifestSweep.cpp`,
`Recon` = `CAS/Gc/CatalogLifecycleReconciler.cpp`, `Sched` = `CAS/Gc/CasGcScheduler.cpp`,
`Ref` = `CAS/Pool/CasRefProtocol.cpp`, `Ref.h` = `CAS/Pool/CasRefProtocol.h`, `Ckpt` = `CAS/Pool/CasRefCkpt.cpp`,
`Txn` = `CAS/Pool/CasPartWriteTxn.cpp`, `Pool.h` = `CAS/Pool/CasPool.h`, `Seal` = `CAS/Formats/CasFoldSealFormat.cpp`,
`IntentsTest` = `src/Disks/tests/gtest_cas_gc_intents.cpp`.
The reader comparison behind sections 2 and 3 is in `cas-pr1/tmp/regular-round-reader-study.md`.

## Decision {#decision}

- **One reader.** Every reader of a ref log uses `walkRefChain` and the shared base reader, the round included.
- **One intake.** A life with a cursor folds the records above it, as today. A life with no cursor gets a
  *first count*: one code path that replays the life from the base its `_ckpt` names to the planned stop. The base
  is a snapshot or empty.
- **A delete needs release evidence.** A first count that read every record of the life has it. A first count
  from a snapshot does not: it is a *baseline*. A round that seals a baseline deletes nothing; the next round is an
  ordinary delta round and may delete.
- **The rebuild forgets.** `SYSTEM CAS GC REBUILD` writes a `gc/state` with no cursors, edges or rows and walks
  nothing. Ordinary rounds count every life again.
- **Additions that stay**, each with a trace: holds and cleanup evidence of the newest seal are carried, the
  numbering never reuses a key, and `gc/state` is replaced by one conditional write.
- **Price.** After a forget: one more round without deletes after the last baseline, and parts removed below a
  base wait for the orphan sweep. Once Stage C ships, a new table costs no round; only some manifests wait.
- **Mixed revisions are not decided here.** Options and a recommendation are in [Compatibility](#compatibility).

## Why the regular round has its own reader today {#why-own-reader}

Writer recovery (`CAS/Pool/CasRefLedger.cpp:1212`, `:1226`, `:1331`), the orphan sweep (`Sweep:279`, `:322`,
`:345`), `cas-fsck` (`CAS/Tools/CasFsck.cpp:238`, `:473`, `:499`) and the rebuild (`Gc:6336-6347`) use the shared
code. The round decodes records in three places (`Gc:2267`, `:3238`, `:3613`) and checks links itself (`Gc:2268`,
`:3240`, `:3623`, `:3635`). `walkRefChain` (`Ref:906-1036`) cannot serve it today:

| Need of the round | Where | `walkRefChain` today |
|---|---|---|
| A bad record holds one life; the others continue | `Gc:3593-3648` | Throws `CORRUPTED_DATA` or returns `BaseMoved` (`Ref:929-937`, `:991-1006`) |
| An absent key below the planned stop holds the life | `Gc:3572-3582` | Fails (`Ref:965-985`) |
| A key the plan does not cover is not read | `Gc:3537-3551` | No such bound |
| Read-ahead batched across lives | `Gc:3185-3206`, `:3214-3268` | Own hints, only when the reader's window is above 0 (`Ref:958`) |

The first three rows are gaps in the walker. The fourth, the 30-minute slice (`Gc.h:574`) and the witness rule
(`Gc:3457-3479`) are policy the round keeps.

## One reader {#one-reader}

**Shared record check.** One function decodes a body and checks its link against the expected key and the open
transition. It returns the record or a reason. It replaces the decodes at `Gc:2267`, `:3238`, `:3613` and the body
of `classifyPlannedRecord` (`Gc:2260-2289`). `walkRefChain` uses the same function.

**Changes to `walkRefChain`.**

| Change | Purpose |
|---|---|
| End `Invalid`: key and reason of a body that fails the shared check | The round holds with `BodyUndecodable`; other callers throw as today |
| End `AbsentBelowEnd`: an absent key below `fixed_end`, or absent while `covered` | The round holds with `GapBelowWitness` |
| `RefChainOrigin::covered`: an optional predicate. A key it rejects is not read; the walk ends `OutsidePlan` | The round passes `plan.covers`; it is consulted before the `fixed_end` checks. An unset stop never means "read on" |
| The visitor may reject a record | A malformed owner transition is found in `manifestEdgesOfTxn`, which is visitor work (`Gc:3630-3642`). The round records the hold and the walk ends without counting the record as applied |
| A helper that throws on the new ends | Recovery, the sweep and `cas-fsck` keep today's exceptions in one place |

Only malformed stored records become a hold. Every other exception propagates with its context, as at
`Gc:3600-3606`.

**How the round calls it (Stage A).** Origin: `first_key` = the life's expected key, `open_transition` = the one
the round holds, `ckpt_token` unset (`Ref.h:763-764`), `fixed_end` = `plan.stop` when the plan has one, `covered` =
the plan. The reader is an adapter over the round's read-ahead that reports a window of 0, so the walker issues no
hints (`Ref:958`; `RetainedRefBodiesReader` does the same, `Gc:2297-2306`). Stage A reads no base and confirms no
`_ckpt`. Planner, witness rule, slice, partial cursor and visitor error handling stay where they are.

**Base reader with a result.** `readCheckpointSnapshotBase` throws `CORRUPTED_DATA` for an absent log, predecessor
seal or snapshot (`Ref:1153-1159`, `:1175-1183`, `:1206-1212`), and the bounded helper turns that into `BaseMoved`
only when `_ckpt` moved (`Ref:1257-1261`). It gets an explicit result: the base, or `Unavailable` with the key and
whether it was absent or malformed. A throwing adapter keeps today's behaviour for recovery, the sweep and
`cas-fsck`. The round consumes the result ([outcomes](#one-intake)). Introduced in Stage B.

**What stays outside the walker.** `planRefStops`, which probes and bisects and uses the shared record check;
read-ahead and `RetainedRefBodies`; the witness rule; manifest reads and skip rules; holds, memo, events, slice.

## Delete evidence {#delete-evidence}

A body delete of blob `X` in round `M` needs: `M` unsuppressed, a `pending` row for `X` in the adopted parent, `X`
at zero and untouched in `M`, and a `HEAD` that shows the row's incarnation (`Rules:140-147`, `Gc:1183-1194`,
`InDeg:683-689`). It is correct when both hold for every life `L` of `M`'s catalog cut:

- **E1, owners.** The graph has an edge for every owner of `L` at `L`'s stop.
- **E2, releases.** There is a position `h(L)` such that every record of `L` at or below `h(L)` was durable before
  `M` read the catalog, and every release above `h(L)` up to the stop was folded in `M` and touched its blobs.

**Proof.** Suppose an owner `O` names `X` when the delete is sent. By E1 and the zero, `O`'s grant is above its
life's stop, or its life is outside the cut. Both mean the grant was appended after `M` read the catalog: a stop
is a key read absent after that read, and a life outside the cut was not `Live` then and had no record
(`Gc:2461-2480`). A `Materialized` grant sends the blob `HEAD` and reads the intent after its edge is durable
(`Txn:430-456`); the intent predates `M`, so the writer publishes another incarnation and the conditional delete
misses. A `TrustedManifest` grant sends neither (`Txn:1074-1091`). It relies on a committed source `S` that owned
`X` when the grant became durable (`Txn:1055-1060`, `:1082-1084`). If `S` owns `X` at its stop, E1 contradicts the
zero. If `S`'s own grant is above its stop or outside the cut, repeat the argument for `S`; time decreases, so it
ends. Otherwise `S` was released at or below its stop and after `M` read the catalog. By E2 that release is above
`h` and touched `X`. A touched zero is carried (`Rules:147`).

**Which intake supplies E2.**

| Intake of `L` in round `M` | `h(L)` | E2 |
|---|---|---|
| Records above a cursor | The cursor. An earlier round sealed it | Yes: every delta touches (`InDeg:989`) |
| First count whose walks in `M` cover every record above any cursor an earlier state sealed for the life | That cursor; below the first record for a new life | Yes, when every committed release was retired |
| First count from a snapshot, records below it not read | None: nothing orders the snapshot against the catalog read | No |

**The reported trace, checked.** A count from a snapshot that may delete in its own round loses a body:

| Step | Code | Holds |
|---|---|---|
| `A` is counted, `B` is not and owns `X`. `A` drops its edge; a suppressed round condemns and commits `pending(X)` | `Rules:95-97`, `Gc:4437-4444` | Yes |
| The next round reads the catalog once and samples `_ckpt` later | `Gc:2461-2468`, `:2884` | Yes |
| `C` becomes `Live` after that read; the round does not walk it and owes it no proof | `Gc:2479-2480`, `:2957-2982`, `:4346-4352` | Yes |
| `C` copies `B`'s part: no blob `HEAD`, no intent read | `Txn:1074-1091`; `IntentsTest:4096-4099` | Yes |
| `B` releases the part and publishes a snapshot that includes the release | Owners only: no delta names `X` | Yes |
| Every catalog life proven; `X` is an untouched zero beside its row: `DeleteBody` while `C` owns `X` | `Rules:144-147` | Yes |

**Today's code does not have this hole.** The hole needs a round that derives a life's edges from a snapshot and
may delete.

| Path | Edges from a snapshot | May delete | Why safe |
|---|---|---|---|
| Regular round, life with a cursor | No | Yes | E2 with `h` = cursor |
| Regular round, life without a cursor | No: starts at `{life_epoch, 1}` whatever `_ckpt` names (`Gc:3387-3388`) | Yes | E2 with `h` below the first record; missing early logs hold (`Gc:3468`) |
| Cold cursor below a snapshot | No: `resolveRefCursorSuccessor` returns the exact successor and skips no record (`Ref:1108-1133`) | Yes | As the first row |
| `rebuildBaselineUnlogged` | Yes (`Gc:6346-6347`, `:6366-6368`) | No: no head source, no create hook, no row (`Gc:6258-6260`, `:6447-6463`, `:6484-6485`) | The first deleting round is a later delta round |

The existing fixture pins the mechanism: with a newborn destination the row is carried because the source's
records are folded and touch the blob (`IntentsTest:4125-4157`).

**Rule.** A round that seals a baseline is suppressed: one more term in `suppressed_by_intake` (`Gc:4351-4352`).
It commits its cursors and edges. In the next round the life has a cursor that an earlier round sealed, so E2
holds. The rule applies to every life, a new table included. In the trace: `B`'s count is a baseline, the round
deletes nothing, and the next round has `C` in its cut and folds `C`'s grant, which drops the row
(`Rules:103-111`).

## What a snapshot does not carry {#snapshot-limits}

A snapshot equals the folded logs at or below its id for the set of live owners. It is not equal for release
evidence, and a delete needs both.

| Question | Folded logs | Snapshot |
|---|---|---|
| Which owners are alive at its id (E1) | Yes | Yes, equal |
| Which manifests were released, and whether before the round's catalog read (E2) | One record each | No |
| Which parts were removed below its id | One record each | No |
| That the terminal record was folded | The fold records evidence (`Gc:3779-3782`) | Only `isTerminal`; evidence is derived |

What follows: a count from a snapshot is a baseline; parts removed below it are invisible to the count
([Garbage](#garbage)); cleanup evidence of a terminal life is sealed from the recovered state; a hold at or below
the snapshot is passed, because the snapshot is the writer's own state after that position (`Gc:6422-6425`).

## One intake {#one-intake}

| Life | Intake | Sealed cursor |
|---|---|---|
| Has a cursor | Records above the cursor to the planned stop. Unchanged | Greatest applied record |
| No cursor | First count | Greatest applied record; the base id when no tail record applied; `0-0` for an empty life |

**First count.**

1. Base: the round's `_ckpt` sample with its token (`Gc:2884`, `:1937`). `chooseRecoveryGrounding` gives the
   snapshot or nothing, and `walk_from` = its successor or `{life_epoch, 1}` (`Ckpt:44-55`).
2. Plan the stop from `walk_from` with `planRefStops` and no crossing limit, as the rebuild does (`Gc:6340-6342`).
3. Read the base through the base reader. An empty base reads nothing.
4. Replay `walk_from` to the stop with the shared walker: `ckpt_token` set, the base confirmed after the end,
   `fixed_end` = the stop when the plan has one, `covered` = the plan always. The visitor applies each record
   to the owner table and collects removal targets.
5. Apply the witness rule at the stop as `endAtStop` does (`Gc:3457-3479`).
6. Owners at the stop: read each manifest and stage `+1` per blob (`foldManifestEdges`, `Gc:1748-1827`). A
   precommit whose manifest is absent and whose build is under the floor is skipped (`Gc:3696-3711`). Any other
   absent manifest holds the life with `ManifestBodyMissing`. The skip never applies to a committed owner, so the
   count does not depend on what `buildPrefixEligibleUnderFloor` answers for a promoted build.
7. Releases: for each removal target that is not an owner at the stop, read its manifest. Present: retire its
   edges with `BlobSourceRetirement` and add it to `mf_cleanup`. Absent precommit: skip, as `Gc:3686-3687`.
   Absent committed manifest: no touch is possible, so the count is a baseline.
8. A terminal state hands `{ns, remove_txn_id}` to the life row's cleanup evidence, as `Gc:6440-6443`.
9. Merge deltas, retirements, cursor and evidence together, or nothing. No state has edges without the cursor.

**Evidence class.** The count has E2 when its base is empty, or when Stage C read every record below the base
([Release evidence](#prefix-evidence)), and step 7 retired every committed release. Otherwise it is a baseline.

**Outcomes.**

| Outcome | For the life | Round |
|---|---|---|
| Completed with E2 | Cursor and edges; proven when the stop is a frontier | May delete |
| Completed as a baseline | The same | Suppressed |
| `_ckpt` moved; checked first on every failure and after the walk | Nothing sealed. No restart in the round; the next round samples and plans afresh | Suppressed: the life is unproven |
| Base object absent or malformed, `_ckpt` unchanged | Anomaly and `CheckpointUnusable`, as an unusable `_ckpt` today (`Gc:3364-3383`). No exception | Suppressed |
| `Invalid` or `AbsentBelowEnd` in the tail | Hold at that key with today's words; no cursor (valid grammar, `Seal:289-301`) | Suppressed |
| Plan ends at a terminal record | The walk ends `Terminal`; proven; cleanup evidence sealed | As its class |
| Plan ends at any other record without a stop | The walk ends `OutsidePlan`, or `Invalid` at that key. Nothing is read past the plan | Suppressed |
| Not admitted, or the scheduler stops the walk (`Stopped` discards the state, `Ref:1303-1304`) | Nothing sealed. `Stopped` is never used to cut work | Suppressed |
| Transport error or an exception that is not a malformed record | Propagates | Fails |

**One path, and what it changes.** `_ckpt` without a snapshot is the same code with an empty base and the whole
life as tail. Against today's walk of such a life the edge set, cursor, touch set and `mf_cleanup` are equal
whenever today's walk completes in one round with every manifest readable. Differences:

| Case | Today | First count |
|---|---|---|
| The slice ends inside the life | Partial cursor (`Gc:3552-3558`) | All or nothing. A life without a snapshot is under 256 logs or 1 MiB while the snapshot policy holds (`Pool.h:301-302`) |
| A bad record in the middle | Cursor below it, and a hold | No cursor, and a hold |
| A committed removal whose manifest is absent | Hold (`Gc:3713-3757`) | Completes as a baseline |
| A precommit `+1` with an absent body that a later record removes | Hold at the `+1` | Not an owner at the stop; skipped |
| A life with no usable `_ckpt` and no log at or below a listed snapshot | The round throws (`Gc:3298-3313`) | One life unproven (`Gc:3364-3383`); the guard is removed |

The base cannot change under a round: the round samples `_ckpt` once, and a moved `_ckpt` voids the count. It can
differ between rounds; the path is the same.

**Admission and time.** A first count is not cut by the slice. The slice and a delta budget stop the round from
starting further counts; the round commits what it has. No count gives up and no limit ends the work.

**Memory.** A staged delta or retirement is 64 B (`InDeg.h:307`). A round keeps them in memory until the merge
(`Gc:4660-4668`); the sort may allocate a second buffer and the output run of a shard is built whole (`InDeg:497`,
`:516`); the default is one shard (`Pool.h:91`). The replay holds the owner table of one life at a time. The peak
of staged rows is the admission budget (`rebuild_edge_budget`, `Pool.h:173`) plus the largest single life: one row
per edge of its owners and one per blob of each released manifest. A life of 10 million edges stages 640 MB. The
rebuild's flush inside one life (`Gc:6240-6289`) is not moved into the round: its edge-only form relies on prior
runs without rows (`Gc:6258-6260`). See [question 3](#open-questions).

## Release evidence below the base {#prefix-evidence}

**Without it.** Every life first counted from a snapshot costs one round without deletes. A table that reaches
its first snapshot before its first round does that. If one such table appears in every round, no round deletes:
reclaim starves, with no bound. A suppressed round also drops its `mf_cleanup` (`Gc:1560-1568`); those manifests
wait for the orphan sweep.

**The rule (Stage C).** Before sealing, the count walks `{life_epoch, 1}` to `fixed_end` = `walk_from` with the
shared walker and collects removal targets. Each target that is not an owner at the stop is retired for its touch.
It does not enter `mf_cleanup`; its manifest is left to the orphan sweep. The count has E2 when that walk ends at
`walk_from` and every committed release was retired. Any other end, an exhausted budget or a moved `_ckpt` leaves
a baseline. The walk changes no edge and no cursor.

**Proof.** Let `c` be the greatest cursor any state ever sealed for the life. It predates this round: a life
counted here has no cursor in the adopted state, and every other state was sealed before the forget. So `h` = `c`
serves E2 if the walk visits every record above `c`.

- Ref logs are deleted only at or below a sealed cursor (`Ref:881-884`, `Gc:5040-5043`). A key above `c` holds
  its own record. A reclaimed key at or below `c` can hold a foreign record.
- The walk ended at `walk_from`, so it read the base. It reaches a key of sequence above 1 only from the key
  before it, and a head only over the seal that head names (`Ref:84-93`, `:108-124`).
- Go back from the base. While the key is above `c`, the record is genuine and the key the walk came from is its
  genuine predecessor. The first predecessor at or below `c` ends the induction: no genuine record lies between.

A foreign record can therefore not make the walk skip a record above `c`. A new life has no `c`: nothing was ever
deleted and the walk is today's walk from the first record.

**Why touch only.** A foreign record can name a removal target (`gtest_cas_gc_bounded_walk.cpp:1192-1250`). An
extra touch defers a delete or condemns a blob the graph shows at zero. An extra manifest delete could remove the
manifest of a part that is owned later. Retaining costs small objects until the sweep; deleting can lose a part.
Tail records are above the base, where cleanup never deletes (`Ref:883`), so they keep today's `mf_cleanup`.

**Effect.** A table created under a running GC always has a complete prefix, so it never causes a baseline. A
baseline then needs a life whose early logs are gone, which happens only after a forget or a lost `gc/state`, or
a prefix larger than the round's budget. Requests match today's walk of the same life: one `GET` per record
below the base, and the manifests of released parts. Against today, the manifests of parts released below the
first snapshot of a new table wait for the sweep; their blobs do not.

## "Forget": what the rebuild still does {#forget}

The trigger and its refusals stay (`Sched:221-271`): GC must be running, a readable state needs `FORCE`, and the
command runs on the lease holder. It performs four steps and stops.

| # | Step | Today | Kept because |
|---|---|---|---|
| 1 | Choose the source seal: the one `gc/state` names; when it names none, the newest listed seal. Refuse when that seal is unreadable or undecodable | `Gc:5925-6078` | Trace H |
| 2 | Number the new state | `Gc:6206-6232`, `:6243-6255`, `:6458` | Trace N |
| 3 | Write a seal with no run, a zero `condemned_summary` entry for every shard, and a row for each life of the source seal that has a hold or cleanup evidence: no cursor, the hold and the evidence verbatim | `Gc:6422-6436`, `:6484-6485`; `Seal:146-167`, `:303-311` | Traces H and R |
| 4 | One conditional write of `gc/state`: replace under the lease, replace on the token of an undecodable object, or create. Reset both sweep cursors and the in-memory memos | `Gc:6546-6549`, `:6557-6561`, `:6575-6580` | Trace W |

**Trace N: the numbering invariant.** No key under `gc/gen/` is written twice with different bytes;
`putDeterministicArtifact` throws otherwise (`InDeg:458-481`), and then every round fails. Over a readable state
that adopted a fold: generation `snap_generation + 1`, and the attempt is the lease `seq` the command reserved,
which never goes back (`Gc:6243-6255`); the pair is new even when an uncommitted round wrote under the same
generation. Otherwise: the generation is above every listed one (`Gc:6232`), and no regular round writes under
`gc/gen/` while `gc/state` is lost (`Gc:6245-6246`). The round number is above the state's round and every listed
generation (`Gc:6458`).

**Trace H: holds dropped.** A life is held at tail position `p`: the key is absent and a later record was once
seen. A state without the hold reads `p` absent with no witness and proves the frontier (`Gc:3457-3479`). Records
above `p` stay unread and the round is unsuppressed. The carried hold is itself a witness (`Gc:3061-3082`,
`:6022-6027`). When the newest seal cannot be read, an older one may lack a hold: the command refuses and names
`cas-fsck`.

**Trace R: cleanup evidence dropped.** A `Removing` catalog row is erased only when its life row has cleanup
evidence and no hold (`Recon:104-108`); the drain runs at the start of every round (`Gc:962-976`). The life's
`_ckpt` and stream belong to the janitor (`Gc:4209-4212`). If they are gone and the evidence is dropped, the life
enters the cut, cannot be counted, and suppresses every round. With the evidence carried, the next round's drain
erases the row before the cut. A terminal life that had no evidence yet gets it from step 8.

**Trace W.** A server that observed `gc/state` and finds it absent throws on every round (`Gc:6882-6887`); one
that did not refuses to bootstrap over history (`Gc:6888-6892`). A replace makes both see a moved state. So plain
"delete `gc/state`" does not work, and removing those refusals reopens traces H and N.

**What the command no longer does.** It reads no ref log and no manifest, stages no edge, runs no catalog drain
(`Gc:6126-6141`), and refuses nothing about owners.

**What an operator sees.** After the command: rounds with `deletion_suppressed` set (`Gc.h:222`) and
`namespaces_proven` below `namespaces_in_frontier` (`Gc.h:224-225`). The round log gets two aggregates: lives
first counted, and how many were baselines. Finished: the first round with every life proven, no baseline, and
`deletion_suppressed` unset. A life that cannot be counted shows its hold in the seal.

## The window after a forget {#partial-coverage}

The window is a run of suppressed rounds. It ends one round after the last baseline.

**Condemnation in the window is today's behaviour.** A suppressed round condemns a fresh zero (`Rules:95-97`) and
carries the row (`Rules:142-143`). When the missing life is counted, its `+1` drops the row (`Rules:103-111`,
`InDeg:663-676`). The proof of [Delete evidence](#delete-evidence) does not ask how the row arose.

**Every delete in the window is behind the existing gate.**

| Delete | In a suppressed round | Where |
|---|---|---|
| Blob body | Not issued | `Rules:142-143`, `Gc:1183-1194` |
| Intent | Not issued | `Rules:108`, `:119-120`, `:132-133` |
| Adoption of an orphan intent | The page is not listed | `Gc:4463-4467` |
| Manifest of a removed part | Not issued | `Gc:1560-1568` |
| Orphan manifest | Sweep not planned; a life without coverage retains | `Gc:4497-4498`, `Sweep:460-463` |
| Ref logs and snapshots | Cleanup returns at once | `Gc:4957-4960` |

**Rows and intents across a forget.**

| Before the forget | After |
|---|---|
| `pending` row, intent exists, blob unowned | The intent page sweep adopts it at zero in an unsuppressed round, as a candidate when the body is there (`InDeg:854-858`, `:886-887`); later rounds delete the body |
| `pending` row, blob owned again | The count gives it an edge; no row; the intent stays as an orphan |
| `candidate` row, no intent, a manifest names the blob | Condemned when a release of that manifest is retired |
| `candidate` row, no intent, no manifest | Nothing names the body: it leaks, as after today's rebuild (`Gc:6447-6455`) |

**A deposed leader's admitted delete.** Body deletes go out before the `gc/state` write (`Gc:1151-1204`) after
one `HEAD` of `gc/state` (`Gc:4363-4391`). A forget does not recall a request already sent, and neither does
today's rebuild (`Gc:6103`, `:6557-6561`). Such a delete is correct when the sender's own round had E1 and E2.

**A deposed leader still in cleanup.** It deletes logs at or below its old cursor and below the `_ckpt` it
sampled (`Ref:881-884`); it re-checks authority per chunk (`Gc:4992-5038`). A first count reads only the base and
the keys above it, which that plan retains (`Ref:883-885`, `:892-894`). The only effect is a failed prefix walk,
which leaves a baseline.

## Garbage below a base {#garbage}

| Class | Part | Seen by the first count | Reclaimed |
|---|---|---|---|
| G1 | Released in the tail, manifest exists | Yes, step 7 | Blobs condemned by the retirement touch (`InDeg:993-1002`, `Rules:95-97`); the manifest by `mf_cleanup`, or by the sweep after a suppressed round |
| G2 | Released at or below the base, manifest exists | Only when the prefix walk completes | With Stage C: blobs as G1, the manifest by the orphan sweep. Otherwise both wait for the sweep |
| G3 | Released and the manifest is gone | No | Blobs leak unless an intent exists |

**The sweep's premise.** It deletes a manifest only when the sealed cursor is in a writer epoch strictly above
the manifest's build epoch (`Sweep:496-501`). A remount alone is not enough: a record of the higher epoch must be
folded. A quiet remounted table keeps its cursor on the old epoch's closing seal (`Sweep:491-495`). The sweep
lists 1000 keys and deletes 100 per round, one pass per 3600 s (`Pool.h:94`, `:98`, `:99`).

**The price.**

| Case | What waits for a folded record of a higher epoch |
|---|---|
| Forget on a healthy pool | G2 of every life whose early logs are cleaned: parts built in the current epoch and released since the old cursor, about one GC lag of churn |
| Forget after a long loss of `gc/state` | The same, for the whole outage |
| A new table first counted after its first snapshot | With Stage C: the manifests of parts released below that snapshot. Without it: their blobs as well. Once per table |

**Measurement.** The sweep counts retains by class (`SweepRetainClass::UnconsumedSeal`, `Sweep:496-498`). Stage C
adds bytes of retained manifests per class to the round log. That figure is manifest bytes. The blob bytes behind
them are not known without reading each manifest and are not measured.

**Not proposed.** Relaxing the epoch rule to a frontier proven in the same round: it rests on an absent read.
Scanning listed `_log` objects below the base of a cleaned life: a listed body there need not be a chain record.

## What is deleted {#deleted}

| Removed | Where | Replaced by |
|---|---|---|
| Three record decodes and the link checks of the round | `Gc:2267`, `:3238`, `:3613`, `:3610-3648` | The shared record check and `walkRefChain` |
| The start at `{life_epoch, 1}` for a life without a cursor, and the baseline guard | `Gc:3387-3388`, `:3298-3313` | First count |
| Rebuild: bounded edge staging, lease renewal per flush | `Gc:6240-6289` | The round's merge; admission between lives |
| Rebuild: per-life loop, restarts, owner refusals | `Gc:6303-6444` | First count; a held life instead of a refused command |
| Rebuild: catalog drain | `Gc:6126-6141` | Carried cleanup evidence and the next round's drain |

Kept from `rebuildBaselineUnlogged`: `Gc:5925-6078`, `:6100-6111`, `:6206-6232`, `:6422-6436`, `:6484-6485`,
`:6546-6580`. `gtest_cas_gc_rebuild*.cpp` and `gtest_cas_rebuild_condemn_nothing.cpp` move to "forget, then rounds".

## Compatibility and mixed revisions {#compatibility}

**Stored format.** No stored word, key or format changes. A hold without a cursor is valid grammar
(`Seal:289-301`). Cleanup evidence needs only a nonzero id (`Seal:303-311`). A cursor equal to a snapshot id is
ordinary: cleanup retains the `_log` at that id (`Ref:883`). `altinity/antalya-26.8` at `9455f4d53323` has
byte-identical intent rules and seal and state formats. `antalya-26.6` cannot lead this pool (`Gc:5965-5967`).

**Stages A to C need no rule.** A cursor sealed by a first count is an ordinary cursor for a leader of any
revision. A leader without the first count reads a new life from its first record, as today.

**Stage D does.** After a forget, a leader without the first count meets lives with no cursor and cleaned logs.

| Life as that leader finds it | What it does | Status |
|---|---|---|
| First key absent | Holds `GapBelowWitness` through the `_ckpt` witness (its `CasGc.cpp:3355`); round suppressed | Safe |
| Early keys present, a gap later | Folds a prefix and seals a partial cursor with a hold. A leader with the first count then sees a cursor, takes the delta intake and keeps the hold (`Gc:3850-3852`) | Safe; never completes by ordinary rounds |
| A reclaimed key below a snapshot holds a record that passes the chain checks | For example a terminal record ends the walk as proven with no witness check (`Gc:3792-3796`; its `CasGc.cpp:3740-3746`) | Not proven safe |

**Options for the owner.**

| Option | What ships | Consequence |
|---|---|---|
| (a) Two releases | Stages A to C in release N; the command stays today's rebuild. Stage D in release N+1 | The old rebuild code lives one release longer. Every server of an N and N+1 fleet has the first count. Exposed only: a fleet that mixes N+1 with a release before N |
| (b) Operating precondition | Stage D together with A to C, and a documented rule: run the command only when every server that can lead GC has the first count | Nothing enforces it without a new stored word. A violation meets rows 2 and 3 above; row 3 is a safety question |
| (c) Repair of a partial cursor | A leader with the first count runs it over a life whose hold lies at or below its base. The graph is a set (`InDeg:964-991`), so a `+1` already present is a no-op. Edges of the older prefix whose removal lay beyond the gap stay and leak | Repairs row 2 without a second forget. Does nothing for row 3. A new intake case with its own tests; it also changes what any held life does once its writer publishes a snapshot |

**Recommendation: (a).** It removes rows 2 and 3 instead of repairing one of them. Its cost is one release of
duplicated code. (c) is not needed under (a).

## Tests {#tests}

**Stage A fence.** No request-sequence golden of a regular round exists: the rebuild golden pins a request
multiset (`gtest_cas_gc_rebuild_read_ahead.cpp:447-449`), the pool-statistics golden pins written objects
(`gtest_cas_gc_pool_statistics.cpp:158-169`). A0 writes one at `gc_io_concurrency` 1, where every take is the
inline read (`Gc:2440-2441`): several lives, an epoch crossing, each hold reason, a slice cut, a cold resume.
After Stage A the sequences and sealed bytes are identical. Unchanged and green: `gtest_cas_ref_intake.cpp`,
`gtest_cas_gc_bounded_walk.cpp`, `gtest_cas_gc_arithmetic_intake.cpp`, `gtest_cas_gc_hold_grammar.cpp`,
`gtest_cas_gc_frontier_gate.cpp`, `gtest_cas_gc_read_ahead.cpp`, `gtest_cas_gc_round*.cpp`. Conditions a user
cannot reach (a lost seal, a malformed body, a moved `_ckpt` at an exact point) are unit tests. The soak gets one
scenario: forget under load, then wait for the first deleting round.

| Group | Test | Asserts |
|---|---|---|
| Blocker | `CASGcIntentsNewbornCopy` extended: the source has no cursor; at `AfterCatalogRead` the copy, the drop and a snapshot publication | The round is suppressed and sends no delete for the body; the next round folds the newborn's grant and drops the row |
| Blocker | The same with the release in the tail, and with the destination in the cut and its stop fixed before the copy | Body kept in both |
| Evidence | New table without a snapshot, parts added and removed | Equal edge set, cursor, touch set and `mf_cleanup` to the record walk; the round is not suppressed |
| Evidence | New table past its first snapshot, all logs present (Stage C); one such table created in every round | Not suppressed; released blobs condemned, their manifests not in `mf_cleanup`; deleting rounds still occur |
| Evidence | The same with one early log deleted; with a committed release whose manifest is gone; with a foreign record at a reclaimed key | Baseline: suppressed once, a deleting round follows. No manifest is deleted on the word of the foreign record |
| Base | `_ckpt` moves between planning and the walk; between the walk and its end | Nothing sealed for the life; other lives sealed; counted in the next round |
| Base | Base log, predecessor seal or snapshot absent with `_ckpt` unchanged | No exception; one life unproven; other lives fold |
| Plan | Terminal record; malformed last record; a non-forward seal | No key above the plan is requested |
| Terminal | Forget over a `Removing` life: with evidence in the source seal; terminal without evidence; stream already removed | The catalog row drains; the name can be created again |
| Window | N lives, one admitted per round | Counted lives have cursor and edges, others neither; no delete request before one round after the last baseline |
| Window | `pending` row and intent before the forget; blob unowned, or reused by a new part | Adopted and deleted; or the writer republishes and the new incarnation stays |
| Command | Forget lands between a round's deletes and its commit (`IntentsTest:7353` round point). Newest seal unreadable; readable state without `FORCE`; lease held elsewhere | The round's commit fails and no owned blob is gone. Refusal text; `gc/state` untouched |
| Holds | Hold at a tail position with no witness left, through a forget; hold below the base | The first stays and suppresses; the second clears |
| Equivalence | Forget and rounds to full coverage against the old rebuild on one store image | Equal edge sets, cursors, holds and evidence. Gate for deleting the old code |
| Memory | A life above `rebuild_edge_budget`; a tail that releases many manifests | Peak recorded, releases included; admission stops further counts |
| Garbage | Parts released in the tail and below the base of a cleaned life | G1 condemned; G2 retained as `UnconsumedSeal` until a higher-epoch record is folded |

## Stages with estimates {#stages}

| Stage | Content | Alone it is | Days |
|---|---|---|---|
| A0 | Request-sequence goldens of the round's intake | Tests only | 3 |
| A | Shared record check; new ends, `covered`, visitor rejection; the round reads through `walkRefChain` with its own origin | No behaviour change: A0 goldens byte for byte | 6 |
| B | First count for a life without a cursor; base reader result; releases; terminal evidence; baseline rule; admission. The old command stays as the oracle | Safe. A table first counted after its first snapshot costs one round without deletes | 8 |
| C | Release evidence below the base; retained-bytes metric | Removes that cost for new tables | 4 |
| D | The command becomes "forget"; equivalence test; old rebuild code deleted | Needs B, C and the mixed-revision decision | 5 |

Stage A is the riskiest: it moves the code that fixes cursors, and a changed request order or a lost hold is
invisible to tests that compare edge sets. B changes what a round does for a table that reaches a snapshot before
its first round, so B and C should reach users in the same release. Estimates are not measured.

## Options rejected {#rejected}

| Option | Why rejected |
|---|---|
| A count from a snapshot that may delete in its own round | The trace in [Delete evidence](#delete-evidence) |
| Narrow the baseline rule to body deletes only | Each other destructive site would need its own proof; one gate exists |
| Wait until the same `_ckpt` token was seen in two rounds, then count with E2 | Costs the same one round as a baseline and fails on a busy table |
| Restart the count in the round after `_ckpt` moved | The new base can lie beyond the planned stop; replanning inside the walk phase breaks "stops first" |
| Pick the empty base when `{life_epoch, 1}` is present although `_ckpt` names a snapshot | The choice rests on an absent read and can change under the round |
| Delete `gc/state` and let the bootstrap run | Fails at `Gc:6882-6892`; without those refusals, traces H and N |
| Relax the sweep's epoch rule | It would rest on an absent read |

## Answers to reviews {#review-answers}

| Review | Finding | Answer | Section |
|---|---|---|---|
| 1 | Suppression does not suppress condemnation | Accepted. The claim is "no delete", proven once | [Window](#partial-coverage) |
| 1 | A reset does not fence a deposed leader's delete | True of today's rebuild as well; stated | [Window](#partial-coverage) |
| 1 | "Newest decodable seal" can lose holds | Accepted. Newest seal, or refuse | [Forget](#forget) |
| 1 | Planned stop and sealed cursor conflated; `IntakeSliceCut` is not a stored word | Accepted. The cursor is the greatest applied record; no new word | [One intake](#one-intake) |
| 1 | Memory argument incomplete; garbage below the base | Every term listed; classes G1 to G3 priced | [One intake](#one-intake), [Garbage](#garbage) |
| 1 | Equivalence does not test the window; "uncounted" against empty lives | Tests split by group; an empty life is a first count with cursor `0-0` | [Tests](#tests) |
| 2 | BLOCKER: a count by state loses the touch evidence; `TrustedManifest` sends no `HEAD` | Confirmed step by step. Invariant E1 and E2; a baseline round deletes nothing | [Delete evidence](#delete-evidence) |
| 2 | The base can move between planning and the count; plans without a stop | No restart; nothing sealed; `covered` bounds the walk | [One intake](#one-intake) |
| 2 | Stage A changes behaviour; hold boundary around owner transitions; no golden exists | Stage A keeps the round's origin; visitor rejection; the golden is new work | [One reader](#one-reader), [Tests](#tests) |
| 2 | Base-reading failures throw | Explicit result; an anomaly on one life | [One reader](#one-reader), [One intake](#one-intake) |
| 2 | Terminal lives lose cleanup evidence | Sealed with the cursor; carried through a forget | [One intake](#one-intake), [Forget](#forget) |
| 2 | "Upgrade all servers first" is not established compatibility | Accepted. Three options, one recommended, owner decides | [Compatibility](#compatibility) |
| 2 | Empty seal needs a total zero summary; numbering justification | Both stated as they are in the code | [Forget](#forget) |
| 2 | Epoch change alone does not satisfy the sweep; manifest bytes are not blob bytes; releases in memory | Accepted, all three | [Garbage](#garbage), [One intake](#one-intake) |

## Open questions for the owner {#open-questions}

1. **Mixed revisions.** Option (a), (b) or (c) of [Compatibility](#compatibility)? Recommendation: (a). What the
   answer changes: under (a) Stage D ships one release after C; under (b) it ships with C and the operating rule
   carries an unproven safety case; (c) adds an intake case and about 4 days.
2. **Garbage below the base of a cleaned life.** Accept that it waits for the orphan sweep, with the measurement
   of Stage C? Recommendation: accept. What the answer changes: "no" adds a stage that scans `_log` objects below
   a base, and that stage starts with a proof that may fail.
3. **One life larger than the admission budget.** Accept that its first count stages 64 B per edge and per
   released blob in memory? Recommendation: accept, and record the peak in the memory test. What the answer
   changes: "no" keeps the old rebuild until the reducer has a flush that preserves rows, so Stage D waits.

## Not verified {#not-verified}

- Nothing was built or run. Memory peaks, retained storage and day estimates are not measured.
- What a reader that starts at `{life_epoch, 1}` meets below a cleaned snapshot, in particular a delayed terminal
  record at a reclaimed key. Row 3 of the mixed-revision table depends on it. [Release evidence](#prefix-evidence)
  does not: it fails closed on any end but `walk_from` and deletes no manifest.
- That a life has no record before it is `Live`. Read from the comment at `Gc:2461-2480`, not traced in the
  writer. Today's delete proof uses the same fact.
- That a released manifest is never owned again above the stop. Step 7 adds it to `mf_cleanup` as today's fold
  does (`Gc:3769-3770`); the mint check at `Txn:808-816` still accepts an id staged by the same transaction.
- That only GC deletes a manifest a record names (`Txn:1372-1390` was read; other writer paths were not), and that
  every caller of `adoptEvidence` keeps the source owner until the destination precommit is durable
  (`Txn:1082-1084`).
- The janitor's order of deletes for a `Removing` life, and such a life after a lost `gc/state`, where no
  evidence can be carried. The lease and heartbeat over a first count that runs longer than one slice.
- The interval between rounds. Without it the rate of baseline rounds before Stage C is not estimated.
- Decommission, migration intents and `cas-fsck` legacy markers: assumed independent of `gc/state`. Line numbers
  of `altinity/antalya-26.8` come from the review and the reader study and were not re-read.
