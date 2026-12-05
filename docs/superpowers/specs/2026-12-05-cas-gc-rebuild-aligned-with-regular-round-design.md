# CAS GC: one ref-log reader, one intake, and a rebuild that only forgets {#rebuild-aligned}

Code read in the worktree `cas-pr1` at `35f00b97455d`. Nothing was built or run: every claim is from reading.
`CAS/` is `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. Short names: `Gc` = `CAS/Gc/CasGc.cpp`,
`Gc.h` = `CAS/Gc/CasGc.h`, `InDeg` = `CAS/Gc/CasBlobInDegree.cpp`, `InDeg.h` = `CAS/Gc/CasBlobInDegree.h`,
`Rules` = `CAS/Gc/CasIntentRules.cpp`, `Sweep` = `CAS/Gc/CasOrphanManifestSweep.cpp`,
`Sched` = `CAS/Gc/CasGcScheduler.cpp`, `Ref` = `CAS/Pool/CasRefProtocol.cpp`, `Ref.h` = `CAS/Pool/CasRefProtocol.h`,
`Ckpt` = `CAS/Pool/CasRefCkpt.cpp`, `Txn` = `CAS/Pool/CasPartWriteTxn.cpp`, `Pool.h` = `CAS/Pool/CasPool.h`,
`Seal` = `CAS/Formats/CasFoldSealFormat.cpp`, `Seal.h` = `CAS/Formats/CasFoldSealFormat.h`.
The code reading behind sections 2 to 6 is in `cas-pr1/tmp/regular-round-reader-study.md`.

## Decision {#decision}

- **One reader.** Every reader of a ref log uses `walkRefChain` and the shared base reader, the round included.
- **One intake.** A life with a cursor folds the records above it, as today. A life with no cursor whose `_ckpt`
  names a snapshot is counted by state: one `+1` per owner alive at the planned stop.
- **The rebuild forgets.** `SYSTEM CAS GC REBUILD` writes a `gc/state` with no cursors, edges or rows and walks
  nothing. Ordinary rounds count every life again.
- **Three additions stay**, each proven by a trace: the holds of the newest seal are carried, the numbering is
  above every listed generation, and `gc/state` is replaced by one conditional write.
- **Partial coverage is an ordinary state.** A round that has not proven every life condemns and does not delete.
  That is today's rule; its proof does not depend on the round that condemned.
- **Price.** Parts removed below a snapshot before a first count are retained until the writer epoch changes.

## Why the regular round has its own reader today {#why-own-reader}

Four readers use the shared code: writer recovery (`CAS/Pool/CasRefLedger.cpp:1212`, `:1226`, `:1331`), the orphan
sweep (`Sweep:279`, `:322`, `:345`), `cas-fsck` (`CAS/Tools/CasFsck.cpp:238`, `:473`, `:499`) and the rebuild
(`Gc:6336-6347`). The round decodes records in three places (`Gc:2267`, `:3238`, `:3613`) and checks links itself
(`Gc:2268`, `:3240`, `:3623`, `:3635`). `walkRefChain` (`Ref:906-1036`) cannot serve it for these reasons:

| Need of the round | Where | `walkRefChain` today |
|---|---|---|
| A bad record holds one life; the others continue | `Gc:3610-3648` | Throws `CORRUPTED_DATA` or returns `BaseMoved` (`Ref:929-937`, `:991-1006`) |
| An absent key below the planned stop holds the life | `Gc:3572-3582` | Fails (`Ref:965-985`) |
| Read-ahead batched across lives | `Gc:3185-3206`, `:3214-3268` | Own hints, one life, depth 4 (`Ref:903`, `:949-964`) |
| A stop fixed for every life before any manifest read | `Gc:2325-2426`, `:3925-3948` | Accepts a `fixed_end`; does not plan it |
| A 30-minute slice with a partial cursor | `Gc:2866`, `:3552-3558` | Already possible: the visitor returns false (`Ref:1026-1031`) |
| An absent key at the end judged by witnesses | `Gc:3061-3082`, `:3457-3479` | Reports `AbsentKey`; the judgement is the caller's |

Only the first three rows are gaps in the walker. The rest is policy the round keeps.

The round does not re-read `_ckpt`, which the walker does (`Ref:929-944`). This is covered for a life with a
cursor: the round reads only keys above its durable cursor, and cleanup deletes a log only at or below it
(`Ref:881-884`). The cover assumes cursors never go back. See [the window](#partial-coverage).

One problem has two answers today. An owner whose manifest is absent holds one life in the round
(`Gc:3696-3757`) and refuses the whole command in the rebuild (`Gc:6386-6419`).

## One reader {#one-reader}

**Shared record check.** One function decodes a body and checks its link against the expected key and the open
transition. It returns the record or a reason. It replaces the decodes at `Gc:2267`, `:3238`, `:3613` and the body
of `classifyPlannedRecord` (`Gc:2260-2289`). `walkRefChain` uses the same function.

**Changes to `walkRefChain`.**

| Change | Purpose |
|---|---|
| End value `Invalid`: key and reason of a body that fails the shared check | The round turns it into the hold `BodyUndecodable`; other callers throw as today |
| End value `AbsentBelowEnd`: an absent key strictly below `fixed_end` | The round turns it into the hold `GapBelowWitness` |
| `RefChainOrigin` flag "the caller owns hints" | The round's read-ahead already issued the keys |
| A helper that throws on the two new ends | Recovery, the sweep and `cas-fsck` keep today's exceptions in one place |

`BaseMoved` keeps its precedence when `ckpt_token` is set (`Ref:929-937`).

**A reader of a whole life.** `recoverRefTableDetailedFromAuthorityBounded` (`Ref:1232-1315`) already composes
grounding (`chooseRecoveryGrounding`, `Ckpt:20-58`), the base (`readCheckpointSnapshotBase`, `Ref:1136-1218`) and
`walkRefChain` with a fixed end. It is the snapshot-aware reader. The round calls it for a life without a cursor,
as the rebuild does at `Gc:6336-6347`. No second implementation of "state of a life at a key" exists after that.

**What stays outside the walker, and why.**

| Stays in the round | Why |
|---|---|
| `planRefStops` | It probes and bisects; it is not a walk. It uses the shared record check |
| Read-ahead and `RetainedRefBodies` | They order requests across lives; the walker sees one life. Both already sit behind `KeyReader` |
| Witness rule (`witnessAbove`, `endAtStop`) | Its evidence (listing, carried hold) exists only in a round |
| Manifest reads, per-log staging, skip rules | Visitor work; the walker knows nothing of manifests |
| Holds, memo, probes, events, slice | Bookkeeping of a round |

## One intake {#one-intake}

The round decides per life, after it read the life's `_ckpt` (`Gc:1829-1940`, `:2884`, grounding at `Gc:3342`):

| Life | Intake | Sealed cursor |
|---|---|---|
| Has a cursor | Records above the cursor to the planned stop. Unchanged | Greatest applied record |
| No cursor, `_ckpt` names no snapshot | Records from `{life_epoch, 1}` (`Gc:3387-3388`). Unchanged | Greatest applied record; `0-0` for an empty life |
| No cursor, `_ckpt` names snapshot `B` | Count by state at the planned stop | Greatest applied record; `B` when no tail record applied |

The third row is the only new behaviour. Today that life is read from `{life_epoch, 1}` and holds
`GapBelowWitness` when early logs are gone (`Gc:3468`).

**Count by state.**

1. Plan the stop from `grounding.walk_from` with `planRefStops`. The stop is the key read absent; it is exclusive.
2. Replay the life with `recoverRefTableDetailedFromAuthorityBounded` and `fixed_end` = the stop. The planned
   bodies are reused through `RetainedRefBodiesReader`.
3. `BaseMoved`: restart from the new base, at most `kRefReadOnlyRecoveryMaxRestarts` (`Ref.h:852`). Then the life is
   left unproven this round. No hold: nothing is wrong with the life.
4. `Invalid` or `AbsentBelowEnd`: hold the life at that key with today's words. The life keeps no cursor.
5. The witness rule runs at the stop as `endAtStop` does (`Gc:3457-3479`). A witness above the stop holds the life.
6. For every owner alive at the stop, read its manifest and stage `+1` per blob (`foldManifestEdges`,
   `Gc:1748-1827`). Committed and precommit owners both count.
7. A precommit whose manifest is absent and whose build is under the floor is skipped, as at `Gc:3696-3711`. Any
   other absent manifest holds the life with `ManifestBodyMissing` at the greatest applied record, or at `B`.
8. Merge the life's deltas and its cursor together, or neither. No state has edges of a life without its cursor.

Step 7 replaces the rebuild's refusal of the whole command (`Gc:6386-6419`) by the round's own answer: one held
life. The hold clears when a later count reaches its position (`Gc:3847-3866`); the rebuild states the same rule at
`Gc:6424-6436`.

The sealed cursor is never the stop. The stop names a key that does not exist; a later round must read it.
A plan cut by the crossing limit (`Gc:2416-2420`) still yields a consistent count; the life stays unproven that
round (`Gc:3537-3551`) and continues by records.

An empty life is not a counted-by-state life. Its first key is absent with no witness and it is proven with cursor
`0-0` (`finishNamespace`, `Gc:3811-3911`). "Uncounted" in this document means "not proven", never "cursor `0-0`".

**Admission and time.** A count by state is not cut by the slice: it is all or nothing. The slice and a delta
budget stop the round from starting further counts. The round commits what it has; the next round continues. No
count gives up and no limit ends the work.

**Memory of a first count.**

| Term | Size | Where |
|---|---|---|
| Staged delta | 64 B | `InDeg.h:307` |
| Deltas of a round | All in memory until the merge; bounded today only by the slice | `Gc:4660-4668` |
| Sort of a shard's deltas | `std::stable_sort`, may allocate a second buffer | `InDeg:497` |
| Output run of a shard | Built whole in memory before the write | `InDeg:516` |
| Shards | 1 by default, so the output run is the whole graph | `Pool.h:91` |
| Rebuild today | A bucket of 8,000,000 deltas per shard (512 MB), then a rewrite of the shard's run | `Pool.h:173`, `Gc:6240-6289` |
| Replay state | The owner table of one life at a time | `Ref:1232-1315` |
| Release tracking | Removal targets of the tail not owned at the stop; bounded by the tail | [Garbage](#garbage) |

After the change the peak of staged deltas is `rebuild_edge_budget` plus the largest single life. The round is the
flush: each commit rewrites the runs once, as each rebuild flush does today. A life of 10 million edges stages
640 MB; 100 million edges stage 6.4 GB. The output run of its shard holds one row per edge of that shard in the
same merge, so the staging adds to a term that every merging round already pays.

The rebuild's flush inside one life is not moved into the round. Its edge-only form relies on prior runs that hold
no row (`Gc:6258-6260`). A regular round's parent run holds rows, so a flush there is a new reducer mode with its
own safety argument. See [question 2](#open-questions).

## "Forget": what the rebuild still does {#forget}

The trigger and its refusals stay (`Sched:221-271`): GC must be running, a readable state needs `FORCE`, and the
command runs on the lease holder. The command then performs four steps and stops.

| # | Step | Today | Kept because |
|---|---|---|---|
| 1 | Choose the hold source: the seal `gc/state` names; when it names none, the newest listed seal. Refuse when that seal is unreadable or undecodable | `Gc:5925-6078`, `:6041-6077` | Trace H |
| 2 | Number the new state: `snap_generation + 1` over a readable state that adopted a fold, else above every listed generation | `Gc:6206-6232` | Trace N |
| 3 | Write a seal with no run, no row and no cursor. A held life keeps its hold verbatim | Hold carry `Gc:6424-6436` | Trace H |
| 4 | One conditional write of `gc/state`: replace under the lease, replace on the token of an undecodable object, or create. Reset both sweep cursors and the in-memory memos | `Gc:6546-6549`, `:6557-6561`, `:6575-6580` | Trace W |

**Trace H: holds dropped.** A life is held at tail position `p`: the key is absent and a later record was once
seen. The witness is gone or was a listing. A state without the hold reads `p` absent with no witness and proves
the frontier (`Gc:3457-3479`). Records above `p` stay unread. The round is unsuppressed. A blob owned only by a
part granted above `p` has no edge; another life removes its last counted edge; the body is deleted on an
untouched zero. The carried hold is itself a witness (`Gc:3061-3082`) and keeps the round suppressed. The code
states the same at `Gc:6022-6027`. A hold at or below a snapshot is different: the count by state passes it and
clears it, which is correct because the snapshot is the writer's own state after that position.

**Trace N: numbering.** A state minted at generation 1 over a pool with listed `gc/gen/1/` objects writes a run at
a key that already holds other bytes. `putDeterministicArtifact` throws `CORRUPTED_DATA` (`InDeg:458-481`). Every
round fails.

**Trace W: one conditional write instead of a delete.** A server that has observed `gc/state` and then finds it
absent throws "vanished after being observed" on every round (`Gc:6882-6887`). A server that has not observed it
refuses to bootstrap over history (`Gc:6888-6892`). A replace makes both see a moved state.

**So plain "delete `gc/state`" plus the regular bootstrap does not work after the intake change.** It fails at
`Gc:6882-6892` by design, and removing those refusals reopens traces H and N.

**"No newest decodable seal".** When the newest seal cannot be read, an older seal may lack a hold the newest one
carries. The command refuses and names `cas-fsck`, as today.

**What the command no longer does.** It reads no ref log and no manifest, stages no edge, takes no drain of
`Removing` catalog rows (`Gc:6131-6141`), and refuses nothing about owners. The next regular round does all of it;
it runs the same drain at `Gc:973`.

**What an operator sees.**

| Moment | Observation |
|---|---|
| After the command | The command's row; then rounds with `deletion_suppressed` set (`Gc.h:222`) |
| While counting | `namespaces_proven` below `namespaces_in_frontier` (`Gc.h:224-225`); the log line at `Gc:4439-4443` |
| Finished | The first round with `namespaces_proven` = `namespaces_in_frontier` and `deletion_suppressed` unset |
| A life that cannot be counted | Its hold in the seal, with reason word and position; read with `cas-inspect` |

The round log gets one added aggregate: lives counted by state in this round. Per-life reasons stay in the seal.

## The window of partial coverage is an ordinary state {#partial-coverage}

**Claim.** A body is deleted only when no part owns it, whatever the coverage of earlier rounds was.

**Proof, once, for the regular round.** A body delete requires all four (`Rules:140-147`, `Gc:1192-1194`):

1. The round is unsuppressed: every life in the catalog cut is proven (`Gc:4346-4352`, `:4393`).
2. The blob's row is `pending` in the adopted parent. Its intent was durable before this round fixed any stop.
3. The blob is at zero and no record of this round touches it.
4. A `HEAD` shows the incarnation the row recorded.

From 1 and 3: at this round's stops no life owns the blob. A writer that adds an edge later appends its record
above a stop, then `HEAD`s the blob, then reads the intent (`Txn:430-456`). By 2 it finds the intent and publishes
a new incarnation, which the conditional delete does not match. The argument never asks how complete the
condemning round was.

**Condemnation under partial coverage happens today.** A suppressed round still condemns a fresh zero
(`Rules:95-97`; log text `Gc:4439-4443`). The row is carried (`Rules:142-143`). When the missing life is counted,
its `+1` drops the row (`Rules:103-111`, `InDeg:663-676`). The window after a forget is this state with more lives
missing. It needs no gate of its own.

**Every delete in the window is gated by a gate that exists.**

| Delete | Gate in a suppressed round | Where |
|---|---|---|
| Blob body | Not issued | `Rules:142-143`, `Gc:1192-1194` |
| Intent | Not issued | `Rules:108`, `:119-120`, `:132-133` |
| Adoption of an orphan intent | The page is not listed | `Gc:4467` |
| Manifest of a removed part | Not issued | `Gc:1562-1568` |
| Orphan manifest | Sweep not planned; a life without a coverage row retains | `Gc:4497-4515`, `Sweep:460-463` |
| Ref logs and snapshots | Cleanup returns at once | `Gc:4957-4960` |
| Superseded generations | Not coverage-dependent; the new numbering is above all of them | `Gc:6206-6232` |

**Rows and intents across a forget.**

| Before the forget | After |
|---|---|
| `pending` row, intent exists, blob unowned | The intent page sweep adopts it at zero in an unsuppressed round (`Gc:4463-4492`, `InDeg:831-868`, `:886-887`); a later round deletes the body |
| `pending` row, blob owned again | The count gives it an edge; no row; the intent stays as an orphan |
| `standing` row | Adopted; `HEAD` absent; the intent is deleted (`Rules:127-137`, `:148-149`) |
| `candidate` row, no intent, a manifest still names the blob | Condemned when the sweep nominates that manifest ([Garbage](#garbage)) |
| `candidate` row, no intent, no manifest | Nothing names the body: it leaks. Today's rebuild has the same residual (`Gc:6447-6455`) |

**A deposed leader's admitted delete.** Body deletes go out before the `gc/state` write (`Gc:1151-1204`). The only
authority check before them is one `HEAD` of `gc/state` (`Gc:4363-4391`). No write to `gc/state` recalls a request
already sent. Today's rebuild has the same exposure: it takes the lease without a steal (`Gc:6103`) and commits by a
conditional replace (`Gc:6557-6561`). Such a delete is correct when the sender's own parent was correct.

**A hazard that is new: cursors go back.** Cleanup deletes logs at or below the durable cursor of the state its
round sealed (`Gc:5040-5043`, `Ref:881-884`). After a forget, a leader of the old state that committed a round and
is still in cleanup can delete a log the new state must read. The new round then reads an absent key under a
witness and holds the life (`Gc:3457-3479`, `:3572-3582`). The result is a hold, not a wrong delete, and a second
forget repairs it. The window needs a lease steal from a server that is still in cleanup, or a loss of `gc/state`
during cleanup. Today's rebuild does not have it: its cursors sit at the planned stops.

## Garbage below a snapshot {#garbage}

A count by state never sees a part that was removed before the stop. Three classes:

| Class | Part | Manifest | Blobs owned by nothing else |
|---|---|---|---|
| G1 | Removal record in the tail above `B` | Exists | Never get an edge |
| G2 | Removal record at or below `B` | Exists | Never get an edge |
| G3 | Removed and its manifest already deleted | Gone | Leak unless an intent exists |

**How G1 and G2 are reclaimed without any change.** The orphan sweep reads the manifest, retires its edges and
deletes it (`Sweep:1014-1024`). A retirement touches the blob even when the edge was never added
(`InDeg:996-1002`), so a blob with no edge and no row is a fresh transition and is condemned (`Rules:95-97`).

**When the sweep may do that.** `manifestDeletionPremise` requires the sealed cursor in a writer epoch strictly
above the manifest's build epoch (`Sweep:496-501`). The rule protects against a truncated owner view: grants do
not cross epochs, so a cursor in a later epoch proves every grant of the build's epoch folded without relying on an
absent read (`Sweep:486-495`). A manifest built in the current writer epoch therefore waits for the next mount.
Manifests of earlier epochs are eligible at once. The sweep lists 1000 keys and deletes 100 per round, one pass per
3600 s (`Pool.h:94`, `:98`, `:99`).

**The price.**

| Case | Garbage that waits for an epoch change |
|---|---|
| Forget on a healthy pool | Parts built in the current epoch and removed after the old cursor: about one GC lag of churn |
| Forget after a long loss of `gc/state` | The same, for the whole outage |
| A new table first counted after its first snapshot (256 logs or 1 MiB, `Pool.h:301-302`) | Parts removed below that snapshot, once per table |
| GC stopped for a long time | All churn of tables created during the stop |

The third row is a regression against today, where such a life is read from its first record and leaves nothing.
Remedy in every row: remount the table, or restart the server; the sweep then reclaims at its budget.

**Releases seen in the tail (G1), recommended.** The replay reads every tail record anyway. For each removal
target that is not an owner at the stop: read its manifest. Absent: nothing to do. Present: retire its edges with
`BlobSourceRetirement` and add it to `mf_cleanup`. A `ManifestId` enters ownership only from the transaction that
staged it (`Txn:808-816`), so a removed manifest is never owned again and the retirement removes only edges that
must be absent. In a suppressed round the blobs are condemned and the manifest waits for the sweep; that is what a
suppressed round does with any removal today (`Gc:1548-1568`).

**Below the base (G2): accepted, with a measurement.** The sweep already counts retains by class
(`SweepRetainClass::UnconsumedSeal`, `Sweep:496-498`). Stage C adds bytes of retained manifests per class to the
round log. A scan of the `_log` objects below `B` that still exist would find most of G2, but it must first be
shown that every listed `_log` body below a base is a record of the chain. That is not established. See
[question 1](#open-questions).

**Not proposed.** Relaxing the epoch rule to a frontier proven in the same round. That proof rests on an absent
read, which is the evidence the rule exists to avoid.

## What is deleted {#deleted}

| Removed | Where | Replaced by |
|---|---|---|
| Three record decodes and the link checks of the round | `Gc:2267`, `:3238`, `:3613`, `:3610-3648` | The shared record check and `walkRefChain` |
| Rebuild: bounded edge staging | `Gc:6240-6289` | The round's merge; admission between lives |
| Rebuild: per-life loop, replay, owner refusals | `Gc:6303-6444` | Count by state in the round |
| Rebuild: catalog drain, lease renewals per flush | `Gc:6131-6141`, `:6248-6255` | The next regular round |
| "A rebuild condemns nothing" as a property of a round | `Gc:6447-6455` | The command writes no row; rounds condemn as always |
| The outcome "held forever" for a never-counted life whose early logs are gone (the hold site stays) | `Gc:3468` | Count by state |

Kept from `rebuildBaselineUnlogged`: `Gc:5925-6078`, `:6100-6105`, `:6206-6232`, `:6424-6436`, `:6546-6580`.
The rebuild suites (`gtest_cas_gc_rebuild*.cpp`, `gtest_cas_rebuild_condemn_nothing.cpp`) are retargeted to
"forget, then rounds".

## Answers to the review of revision 1 {#review-answers}

| Finding | Answer | Where |
|---|---|---|
| Suppression does not suppress condemnation; a zero marker is not kept | Accepted. The claim is now "no body delete", proven once for the regular round. Condemnation in the window is today's behaviour | [Window](#partial-coverage) |
| A reset does not fence a deposed leader's admitted delete | True, and equally true of today's rebuild. Not solved by either design; stated | [Window](#partial-coverage) |
| "Newest decodable listed seal" is a fallback that can lose holds | Accepted. Newest seal, or refuse | [Forget](#forget), step 1 |
| A stored `IntakeSliceCut` hold is not one of the six words | Accepted. No new word. A life that was not admitted has no cursor and keeps its hold; the reason is in the round log | [One intake](#one-intake) |
| The memory argument is incomplete | Reworked: every term listed; the round is the flush; a single large life is priced | [One intake](#one-intake) |
| Parts removed below the base are retained indefinitely | Confirmed and priced; tail releases added; below the base accepted with a measurement | [Garbage](#garbage) |
| Edge-set equivalence does not test the window | Tests split into equivalence, refusal and partial-progress fixtures | [Tests](#tests) |
| Planned stop and sealed cursor were conflated | Accepted. The cursor is the greatest applied record, or `B` | [One intake](#one-intake) |
| Empty lives against "uncounted"; `system.cas_gc` shows aggregates only | "Uncounted" means "not proven". One aggregate added; per-life reasons stay in the seal | [One intake](#one-intake), [Forget](#forget) |
| An older leader cannot count a reset life whose historical manifest is gone | Accepted. It holds the life; a newer leader counts it | [Compatibility](#compatibility) |

## Compatibility {#compatibility}

No stored word, key or format changes. A hold without a cursor is valid grammar today (`Seal:289-301`). A cursor
equal to a snapshot id is an ordinary cursor: `_ckpt` names a `_log` at that id and cleanup retains it
(`Ref:874-884`).

`altinity/antalya-26.8` at `9455f4d53323` has byte-identical `CasIntentRules.cpp`, `CasFoldSealFormat.cpp` and
`CasGcStateFormat.cpp`, and the same gate (its `CasGc.cpp:4280-4327`). `antalya-26.6` is an older GC generation and
cannot lead this pool format (`Gc:5965-5967`).

| Situation | Result |
|---|---|
| Older leader, life without a cursor, all logs present | Reads from `{life_epoch, 1}` and counts it |
| Older leader, early logs cleaned | Hold `GapBelowWitness`; round suppressed; safe |
| Older leader, a historical manifest deleted | Hold `ManifestBodyMissing` at its record; safe |
| Older leader sealed a partial cursor below a gap | The life has a cursor and a hold; a newer leader does not count it by state. A second forget under a newer leader repairs it |
| Newer leader, state written by an older leader | Ordinary: cursors and holds are the same words |
| Writers of any revision | Unaffected: they read intents, not `gc/state` |

Operating rule: run the command when every server that can lead GC has the new intake. The command cannot enforce
this without a new stored word.

## Tests {#tests}

**Stage A fence.** Before any code moves: a recorded request sequence of the regular round's intake on fixtures
with several lives, an epoch crossing, each hold reason, a slice cut and a cold resume. After the move the
sequences and the sealed bytes must be identical. Existing suites that must stay green unchanged:
`gtest_cas_ref_intake.cpp`, `gtest_cas_gc_bounded_walk.cpp`, `gtest_cas_gc_arithmetic_intake.cpp`,
`gtest_cas_gc_hold_grammar.cpp`, `gtest_cas_gc_frontier_gate.cpp`, `gtest_cas_gc_read_ahead.cpp`,
`gtest_cas_gc_pool_statistics.cpp` (`RoundObjectsAreByteIdentical`), `gtest_cas_gc_round*.cpp`.

| Group | Test | Asserts |
|---|---|---|
| Equivalence | Forget, rounds to full coverage, against the old rebuild on the same store image | Equal edge sets, cursors and holds. Gate for deleting the old code |
| Equivalence | Count by state against the record walk of the same life with all logs present | Equal edge sets after tail releases |
| Refusal | Newest seal unreadable; newest seal malformed; readable state without `FORCE`; lease held elsewhere | Refusal text; `gc/state` untouched |
| Window | N lives, one admitted per round | After each round: counted lives have cursor and edges, others neither; no body, intent or manifest delete request before full coverage |
| Window | A removes the last counted edge of X while B, which owns X, is uncounted | Intent created, no delete; after B is counted the row is gone and X is readable |
| Window | `pending` row and intent before the forget, blob unowned | Adopted through the page sweep after coverage; body deleted |
| Window | Same, but a new part reuses the blob after the forget | The writer republishes; the new incarnation is not deleted |
| Interleaving | Forget lands between a round's deletes and its commit (`gtest_cas_gc_intents.cpp:7353` round point) | The round's commit fails; no owned blob is gone |
| Leadership | A seal as an older leader leaves it: partial cursor and a hold below a snapshot | The newer leader keeps the hold and stays suppressed; a second forget counts the life |
| Boundaries | No tail record; an append in flight at the stop; a crossing-limited plan; an empty life | Cursor is `B`, the greatest applied record, or `0-0`; the late record folds once |
| Holds | Hold at tail position with no witness left, carried through a forget | Round stays suppressed (trace H) |
| Memory | One transaction that removes many manifests in the tail; one life above `rebuild_edge_budget` | Peak memory recorded; admission stops further counts |
| Garbage | Parts removed in the tail and below `B` | G1 blobs condemned; G2 retained with class `UnconsumedSeal`; reclaimed after a remount |

Conditions a user cannot reach (a lost seal, a malformed body) are unit tests. The soak gets one scenario: forget
under load, then wait for full coverage.

## Stages with estimates {#stages}

Each stage is green and shippable alone.

| Stage | Content | Fence | Days |
|---|---|---|---|
| A0 | Request-sequence goldens of the round's intake | They pass on the unchanged code | 2 |
| A | Shared record check; two new ends; the round reads through `walkRefChain`. No behaviour change | A0 goldens byte for byte; suites above; ASan lane | 6 |
| B | Count by state for a no-cursor life with a snapshot; admission budget; hold instead of refusal | Window, boundary and leadership tests. The old rebuild stays as the oracle | 6 |
| C | Tail releases; retained-bytes metric by class | Garbage tests | 3 |
| D | The command becomes "forget"; differential test; old rebuild code deleted | Equivalence, refusal and interleaving tests; the soak scenario | 5 |

Stage A is the riskiest. It moves the code that fixes cursors, and a changed request order or a lost hold is
invisible to tests that only compare edge sets. A0 exists for that reason. Planning, read-ahead, witnesses and
manifest folding do not move in A.

Order: B needs A for the shared check and the new ends. D needs B and C. C can ship after D if the price of G1 is
accepted for that interval.

## Options rejected {#rejected}

| Option | Why rejected |
|---|---|
| Delete `gc/state` and let the bootstrap run | Fails at `Gc:6882-6892`; without those refusals, traces H and N |
| Treat the snapshot as one record at `B`, then fold the tail by records | A part owned at `B` and removed in the tail may have lost its manifest to the earlier state. Its `+1` cannot be read, and the life would hold on a legitimately removed part |
| Read a never-counted life from its first record when that key is present, else by state | After a forget, cleaned logs need not be a prefix. A partial cursor sealed below a gap leaves a life with a cursor and a hold that no count by state repairs |
| Move the rebuild's flush inside one life into the round | New reducer mode over runs with rows; no measured need |
| A stored hold word for "not admitted this round" | A new stored word; the round log is enough |
| Use the newest decodable seal as the hold source | An older seal can lack a hold |
| Relax the sweep's epoch rule | It would rest on an absent read |

## Open questions for the owner {#open-questions}

1. **Garbage below the base.** Accept retention until the writer epoch changes, with the measurement of Stage C?
   Recommendation: accept. What the answer changes: "no" adds a stage that scans `_log` objects below the base, and
   that stage starts with a proof obligation that may fail.
2. **One life larger than `rebuild_edge_budget`.** Accept that its first count stages 64 B per edge in memory?
   Recommendation: accept, and record the peak in the memory test. What the answer changes: "no" keeps the old
   rebuild until a row-preserving flush exists in the reducer, so Stage D waits.
3. **Mixed revisions.** Is the operating rule "all GC-capable servers upgraded before the command" enough?
   Recommendation: yes; the failure is a held life and a second forget repairs it. What the answer changes: "no"
   needs a way to tell an old leader apart, which a frozen format does not offer.

## Not verified {#not-verified}

- Nothing was built or run. Estimates are not measured.
- `buildPrefixEligibleUnderFloor` for a build that was promoted. It decides whether a committed part with a lost
  manifest is skipped or held by today's record walk.
- That a seal with no run passes `validateFoldSealStructure` (`Seal:109-160`) and that a round treats a shard
  without a prior run as empty outside the bootstrap.
- Whether every listed `_log` body below a base is a chain record.
- What the intent page sweep does with an intent whose blob has edges and no row.
- Decommission, the janitor and the catalog reconciler; `Removing` and `Creating` rows across a forget.
- Whether ref cleanup re-checks GC authority between chunks (`Gc:4992-5038` was not re-read for this).
- The lease and heartbeat over a count that runs longer than one slice.
- The interval between regular rounds; the size of a run row; `system.cas_gc` columns at this commit.
- Writer-side deletes (`Txn:1378-1390`), migration intents, `cas-fsck` legacy markers: assumed independent of
  `gc/state`, not traced.
- That a regular-round request-sequence golden does not already exist; A0 assumes it must be written.
