# Item 2: what a planned `SYSTEM CAS GC REBUILD` should do with condemned rows

Read-only design research at `87a4515908ab` (worktree `cas-review-followups`), read with `git show` / `git grep`.
`CA/` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. `docs/` = `docs/en/antalya/cas/`.
Nothing was built or run. Every claim about behaviour is from code reading; "not traced" marks what was not read.

## Decision

**Recommend Option A: the rebuild carries the condemned rows of the adopted seal.** A row stays when the rebuilt
run holds no edge of its blob and is dropped when it holds one. The rebuild still sends no `HEAD`, no intent create
and no delete, and mints no row.

- Scope: only when `gc/state` names the seal (`prior_seal_is_adopted`, `CA/Gc/CasGc.cpp:7094`). A seal found by
  listing, a lost or undecodable state, and a shard whose adopted run is refused keep today's behaviour: rows
  dropped, now with a WARNING and a count.
- Option B cannot refuse anything on the documented path (see section 5): it is a warning only. Keep its warning for
  the rows A does not carry.
- Option C (create intents, then drop the rows) needs the same read as A, adds writes, and reclaims later. Rejected.

**Failure asymmetry.**

| Direction | Consequence | Recoverable |
|---|---|---|
| A row is dropped that could have been carried | the body stays; `cas-fsck` counts it in `blobs_unaccounted` | no tool reclaims it |
| A row is carried that should have been dropped | none at the rebuild; the next regular fold drops a row whose blob has an edge (`CasIntentRules.cpp:103-111`) | yes |
| A refusal is added to `REBUILD FORCE` | the recovery command fails exactly when rounds fail, which is also when candidates cannot drain | no |
| The carried rows lead to a wrong body delete | data loss | no |

The last row is the one that matters. Section 4 argues it needs a defect in the rebuilt edge runs that already
causes the same loss today through the intent sweep. Everything else fails toward retention, so every fallback in
A is "drop the row".

## 1. Formats and carry-forward

**Where rows live.**

- Per GC shard, in the shard's source-edge run (`cas_run`, kind `source_edge`), at the blob's sentinel key
  `source_id = 0`: `CA/Formats/CasRecordStreamFormat.h:20-33` (`RunMarker`), `:63-76` (`SourceEdgeRecord`).
- Row fields: `pending`, `token_type` + `token`, `size`, `condemn_round`, `confirmed` (read by nothing), `standing`
  (written only when true): `CasRecordStreamFormat.cpp:201-209`; decoded `:289-320`. In memory: `CondemnedRow`,
  `CA/Gc/CasBlobInDegree.h:93-110`.
- States (`CA/Gc/CasIntentRules.h:8-10`): `candidate(t)` = no `delete_pending`; `pending(t)` = `delete_pending`;
  `standing(t)` = `standing` (implies `delete_pending`).
- Fold seal: one `condemned` record per shard, `CondemnedSummary{condemned_total, pending_total,
  oldest_nonpending_condemn_round}` (`CA/Formats/CasFoldSealFormat.h:174-180`; encode `CasFoldSealFormat.cpp:373-384`;
  validation `:154-177`: total over `gc_shards`, `pending <= condemned`, a real oldest round exactly when a
  non-pending row exists). No row is stored in the seal.
- `gc/state` holds no row, only `intent_sweep_cursor` and `manifest_sweep_cursor` (`CA/Formats/CasGcStateFormat.h:37-39`).

**How a regular fold carries them** (`Gc::fold`, `CasGc.cpp`).

- Pure carry: a shard with no delta, no source retirement, parent `condemned_total == 0` and no due nomination copies
  the parent `RunRef`s and the parent summary unread (`:5449-5455`, `:5490-5498`, `carryParentRefs` `:5082-5104`).
- Any parent row forces the merge every round (`summaryOfParent(shard).condemned_total != 0`, `:5490`).
- In the merge the prior run is the row input: `PriorEdgeCursor` yields edges and `Condemned` rows
  (`CasBlobInDegree.cpp:165-179`); a row is stashed as `cur_condemned` and is never a touch (`:1084-1092`); `settleBlob`
  decides it when the blob closes (`:721-845`, called `:1007-1008`); a kept row is written back as a `Condemned` record
  (`:599-616`).
- `AdoptedRunReader` checks every row, the run checksum and that the rows equal the seal's summary
  (`CasBlobInDegree.cpp:324-377`); a row stamped after the parent round is refused (`:348-349`).
- New summary = `summarize(still_retired)` (`CasGc.cpp:5059-5072`, `:5541`).

**`RunMarker::Zero`.**

- Written for a blob with no row that closes at zero edges after a touch, when no row results:
  - `resolveFresh` (`CasBlobInDegree.cpp:885-905`): the fresh-transition job's `HEAD` gave no row. `decideIntentStep`
    returns a row only for `seen == Other`, a present body with a canonical token (`CasIntentRules.cpp:93-99`,
    `:74-84`). So the marker means: body absent, token not canonical, or body shorter than the envelope
    (`decideFreshTransition`, `:162-168`), and no nomination was adopted.
  - `:1029-1030`: a fold without `start_fresh` (the rebuild's edge-only fold, and direct tests). The regular fold
    always sets `start_fresh` (`CasGc.cpp:3519`).
- Dropped: on the next merge of that shard, `PriorEdgeCursor::pullRow` skips it (`CasBlobInDegree.cpp:170-171`). A
  pure-carry shard keeps the physical record because it keeps the run object.
- Readers (complete `git grep` of `RunMarker::Zero|zeroMarker|\.zero`): `previewAdoptedShard`
  (`CasBlobInDegree.cpp:1178-1179`) feeding `Gc::previewDeletes`, which reports a marker with a present body as
  `Unreachable` (`CasGc.cpp:7890-7896`); `CA/Tools/CasInspect.cpp:491`. No decision reads it.
- It does not count in the summary: `checkRow` counts `Condemned` only (`CasBlobInDegree.cpp:350-357`). So it does
  not feed `CASPoolBlobsCondemnedOldestAgeRounds` (`CasDiskMetrics.cpp:131-132`). This closes the first open item of
  `FACTS.md`.

## 2. Is the zero-marker state a leak in regular operation?

**Yes for the state, no for the common path.**

- Nobody reclaims a body that has no row, no edge delta, no source retirement and no intent. The only code that lists
  `blobs/` is `cas-fsck` (`CA/Tools/CasFsck.cpp:1546`, read-only, class `Unaccounted` `:1785`) and the migration tool
  (`CA/Tools/CasMigratePool.cpp:594,763,779`) (complete `git grep` of `blobsPrefix`). A fold visits a blob only
  through a prior row, a delta, a source retirement or a nomination (`CasBlobInDegree.cpp:1042`).
- A regular fold enters the state only where the `HEAD` at the zero transition showed nothing to condemn:

| Entry | Body | Leak | Site |
|---|---|---|---|
| `HEAD` answered 404 | absent | no | `CasIntentRules.cpp:96-98` |
| token has no canonical form | present | yes, documented: "never deletes it" | `docs/architecture/garbage-collection.md:1095-1097` |
| body shorter than the envelope | present | yes, documented | `CasGc.cpp:3375-3392`; `garbage-collection.md:1128-1138` |
| body `PUT` lands after that `HEAD` | present later | yes if it can happen | not traced; the code comment `CasGc.cpp:7603-7606` names the missing upload registry |

- A present body with a canonical token always gets a row, also in a suppressed round and over the create budget
  (`Create` or `Candidate`, `CasIntentRules.cpp:74-84`, `:96-97`). An unconfirmed create leaves `candidate`
  (`CasBlobInDegree.cpp:661-668`).
- Second chance: a later touch. A source retirement of the orphan-manifest sweep sets `cur_touched`
  (`CasBlobInDegree.cpp:1135-1143`) and gives a new fresh transition (`:993`). So does any later reference that drops.

**Consequence for the rebuild:** a marker has no token and no decision reads it. Carrying markers recovers nothing.
The row to carry is `candidate`; the marker is not part of this defect.

## 3. What the rebuild reads today

All in `Gc::rebuildBaselineBody`, `CasGc.cpp:6943-7758`.

| `gc/state` | Seal the rebuild holds | `prior_seal_is_adopted` | `FORCE` |
|---|---|---|---|
| decodes, `snap_generation > 0` | the adopted seal; missing or undecodable throws "this pool must be recreated" (`:7076-7096`) | true | required (`:7157-7162`) |
| decodes, `snap_generation == 0` | the newest listed seal, if any (`:7119-7153`) | false | required |
| absent | the newest listed seal, if any; runs `without_lease` (`:7055`) | false | not required |
| undecodable, not a newer format | same (`:7040-7049`) | false | not required |
| newer format | exception (`:7044-7045`, `:7057-7059`) | - | - |

- After the lease the rebuild checks that `gc/state` still names the seal it read, else retry-later (`:7188-7191`).
  From there `prior_seal` is the adopted seal, under the lease.
- From `prior_seal` it uses: `ref_lives` (cursors and holds; `:7234-7235`, `:7431`, `:7456`, `:7579-7589`),
  `payload_sums` for the drift report (`:7743-7745`), `blob_target_runs` only to move `snap_pruned_through`
  (`:7714-7717`). It reads neither `condemned_summary` nor any run.
- `FORCE` changes one thing: a readable `gc/state` is refused without it, at queue time
  (`CA/Gc/CasGcScheduler.cpp:276-278`) and when the round runs (`CasGc.cpp:7157-7162`). It is then only reported
  (`is_forced`).
- Unheld lives of an adopted seal are rebuilt at the adopted cursor: owners at the chain end minus the changes after
  the cursor (`:7417-7455`). Other lives are rebuilt at the chain end (`rebuild_at_chain_end`, `:7423-7430`, `:7456-7460`).
- Writes: runs by `flush_shard` (`:7298-7321`) through `foldDeltasIntoGeneration` with default options, under
  `blobTargetRunKey(generation, attempt, shard, 0)` (`CasBlobInDegree.cpp:1165-1166`); summary
  `CondemnedSummary{}` for every shard (`CasGc.cpp:7641-7642`); seal `:7664`; statistics `blobs_condemned = 0`
  (`:7688-7689`); `gc/state` with both sweep cursors empty (`:7707-7710`), one conditional write (`:7727-7729`).
- The SQL command returns `Queued` before the round runs (`CasGcScheduler.cpp:249-300`); the only caller of the round
  is the scheduler (`CasGcScheduler.cpp:335`; complete `git grep` of `runRebuildRound`).

## 4. Option A: carry the condemned rows

### Mechanism

1. After the lease and the check at `:7188-7191`, and only when `prior_seal_is_adopted`: for each shard whose adopted
   summary has `condemned_total != 0`, read the shard's adopted run with `previewAdoptedShard`
   (`CasBlobInDegree.cpp:1170-1186`) and `AdoptedRunContext{gc_shards, .parent_round = state.round, .summary}`. This is
   the call `Gc::previewDeletes` makes (`CasGc.cpp:7879-7882`). It returns rows only when every row check, the run
   checksum and the summary passed. A shard with no row costs no request.
2. Hand the rows to the last flush of that shard as a new merge input, `ShardFoldOptions::parent_rows`
   (name open): sorted by blob, taken at the sentinel key like a nomination (`CasBlobInDegree.cpp:1063-1078`), stored in
   `cur_condemned`. From there the existing path decides: `settleBlob`, `writeRecord`.
3. Run that flush with `suppress_destructive = true` and no hook. Then (`CasIntentRules.cpp:28-39`, `:103-159`):
   - blob with an edge: `Drop`, `spareRow`, row not written, no request (`CasBlobInDegree.cpp:825-828`, `:671-684`);
   - blob at zero: `Carry` for `candidate`, `pending` and `standing`.
   Without `suppress_destructive` a `standing` row would decide `DeleteIntent` and vanish from the run
   (`CasIntentRules.cpp:127-138`), so the flag is required.
4. The last flush must also run for a shard with rows and an empty bucket (`flush_shard` returns early today, `:7300`).
5. Seal summary = `summarize(shard_counts[shard].still_retired)`; statistics `blobs_condemned`,
   `oldest_candidate_condemn_round`, `blobs_condemned_stored_bytes` as the regular round computes them
   (`CasGc.cpp:1870-1890`). Hoist both into shared functions.
6. Report in `ReplayOwners`: rows carried, rows dropped because referenced, rows not read.

**Reused as is:** `previewAdoptedShard`, `AdoptedRunReader`, `settleBlob`, `decideIntentStep`, `decisionHeadNeed`,
`spareRow`, `writeRecord`, `summarize`, `validateFoldSealForWrite`. No format change, no new object kind, no new
request kind. An older server reads the rebuilt seal as any seal with rows.

**Existing tests of the reused behaviour** (read, not run): a suppressed merge without hooks carries `standing` rows,
`CASBlobInDegree.RunViewAndRetiredEntryCarryStanding` (`src/Disks/tests/gtest_cas_blob_indegree.cpp:2597`); a
suppressed round spares a `pending` row with no blob request and keeps its intent,
`CASGcIntents.SuppressedRoundSparesWithNoRequest` (`src/Disks/tests/gtest_cas_gc_intents.cpp:4184`).

**Rejected variants.** A seed run holding only the rows, used as the prior of the first flush: no merge change, but
one more object and lease renewal per shard and the summary threaded through every flush. Passing the adopted runs as
priors with a "rows only" filter: no validation before use unless the run is read twice. Turning rows into
nominations: needs a `HEAD` per row and claims an intent that a `candidate` does not have.

### What each row state needs

| State | In the rebuild | First regular rounds after it |
|---|---|---|
| `pending(t)` | carried unchanged; intent untouched | `HEAD`; own token and untouched zero: conditional delete; 404: `standing`; other token: re-condemn the observed one |
| `standing(t)` | carried unchanged | intent deleted, row dropped |
| `candidate(t)` | carried unchanged | intent created from the row's token, then as `pending` |
| zero marker | not carried | nothing; see section 2 |
| any row whose blob has an edge in the rebuilt run | dropped; a `pending` or `standing` intent stays, as after a spare today | the intent is an orphan for the sweep |

### Safety: can a carried row delete a blob a part needs?

**Claim.** The rebuilt seal with carried rows is a state a regular fold accepts as a parent, and the rules place no
other premise on a row. A body delete still needs all of: a `pending` row read from the adopted state, an unsuppressed
round, a `HEAD` of that round showing the row's token, zero edges in the parent run plus the window, no record of
the blob in the window, and `DELETE If-Match` (`CasIntentRules.h:94-99`, `CasIntentRules.cpp:140-152`). The rebuild
supplies only the parent run and the row.

What the rules need from a parent, and why the rebuilt one has it:

- **Per life, a cursor and exactly the owners at that cursor as edges.** This is the rebuild's existing contract
  ("the next fold applies those changes", `CasGc.cpp:7417-7420`). Not re-verified here. It is not new trust: today,
  after a rebuild, the intent sweep adopts the intent of a dropped `pending` row when the blob has no edge in the
  rebuilt run (`adoptOrphan`, `CasBlobInDegree.cpp:848-882`, `:1010-1011`) and later rounds delete the body. Test
  `CASGCRebuildRound.PendingRowWithIntentIsReclaimed` (`src/Disks/tests/gtest_cas_gc_rebuild_round.cpp:451`) pins that
  deletion. A carried `pending` row reaches the same delete on the same evidence, sooner.
- **A `pending` or `standing` row has an intent older than the seal.** Carried rows are unchanged and the rebuild
  deletes no intent.
- **A row's token was observed at the blob's key before the seal.** Unchanged.
- **Writers.** A writer makes its edge durable before its `HEAD` and reads the intent after it
  (`CA/Pool/CasPartWriteTxn.cpp:373-377`, `:509-513`). Its record is either at or below the rebuilt cursor, then it is
  an owner the rebuild counted and the row is dropped, or above it, then the next fold folds it before any decision
  and the row is spared.

The row filter in the rebuild is not load-bearing: a row left beside an edge is dropped by the next merge
(`!at_zero`, `CasIntentRules.cpp:103-111`). Only the edge runs and cursors are.

**This is not the removed condemnation.** The old rebuild minted rows from a `LIST` of `blobs/`
(`src/Disks/tests/gtest_cas_rebuild_condemn_nothing.cpp:21-33`). A carries rows that a regular round minted from a
folded removal and a `HEAD`. It enumerates nothing.

Cases:

- **Blob the rebuild finds referenced** (a life at the chain end with a part added after the adopted cursor): row
  dropped; intent stays.
- **Token no longer matches:** row carried. The next round's `HEAD` shows another token: the old intent is deleted,
  the observed incarnation is condemned (`CasIntentRules.cpp:116-122`). No delete is sent for the stale token, and a
  delete is conditional anyway.
- **Writer reuses the blob during the rebuild.** `candidate` (no intent): the writer adopts the body; its record is
  counted by the rebuild or folded by the next round; row dropped. `pending`: the writer meets the intent and
  publishes a new body; then as "token no longer matches", and its edge spares the row.
- **Part copied without bytes between the replays of two tables** (`garbage-collection.md:1087-1093`): the copy's
  record is above the rebuilt cursor of its table and existed before the rebuild committed, so the next round folds
  it before deciding. The rebuild itself deletes nothing.
- **Life sent to its chain end:** its removals after the adopted cursor are not edges and not deltas. A carried row
  of such a blob proceeds; no owner exists. Blobs of those removed parts without a row stay unreclaimed as today.
- **Held life:** rebuilt at the chain end; a hold above that end rides through (`CasGc.cpp:7575-7589`) and suppresses
  the following rounds, so nothing is deleted until it clears.
- **Rebuild fails or stops half-way:** nothing is adopted before the `gc/state` write (`:7727-7735`); the adopted seal
  keeps its rows; runs of the attempt are debris as today.
- **`gc_shards > 1`:** rows and edges of a blob are in the same shard (`blobShard`); `AdoptedRunReader` refuses a row
  of another shard (`CasBlobInDegree.cpp:327-329`). The cases a one-shard test hides: a shard with rows and no edge
  (forced flush), a shard with no row (no read).
- **Statistics:** `blobs_condemned`, the stored bytes and the oldest candidate round continue across the rebuild
  instead of dropping to zero; `garbage_share` (`docs/operations/health.md:144`) stays a lower bound that does not
  jump. The age is `head.round - oldest_candidate_condemn_round` (`CasDiskMetrics.cpp:131-132`); the rebuild's round
  is `max(state.round, max_gen) + 1` (`CasGc.cpp:7611`), so the age can jump when a listed generation number exceeds
  the round. `condemn_round` stays below the rebuild's round, so the next reader's stamp check passes.

### Fallbacks, all toward retention

| Condition | Behaviour | Why |
|---|---|---|
| `previewAdoptedShard` reports a refusal (run absent, bad bytes, checksum, row or summary check) | rows of that shard dropped, WARNING with the summary's count, rebuild goes on | these refusals are what `REBUILD` is run for (`docs/operations/debugging.md:531-532`) |
| store error or newer format on the run read | the rebuild fails, nothing committed | same split as the seal read (`CasGc.cpp:7009-7027`) and `debugging.md:594-596` |
| seal not adopted | rows dropped as today, WARNING with the listed seal's count | an unadopted attempt's runs may be pruned; `state.round` is unknown |

### Stays unfixed

- Lost or undecodable `gc/state`, and a seal found by listing: rows dropped.
- An adopted seal that is missing or undecodable: the rebuild refuses, as today.
- A shard whose adopted run is refused.
- Zero-marker bodies (section 2), blobs of parts removed after the cursor of a chain-end life, bodies behind stale
  edges (`debugging.md:625`).

## 5. Option B: refuse or warn

- **Read:** nothing new. `prior_seal->condemned_summary` is in memory and validated total (`CasGc.cpp:7018`,
  `CasFoldSealFormat.cpp:154-177`). Place: after `:7192`.
- **Condition:** `prior_seal_is_adopted` and `sum(condemned_total - pending_total) > 0`, equivalently some shard with
  `oldest_nonpending_condemn_round != UINT64_MAX`. These are the `candidate` rows. `pending` and `standing` rows are
  re-adopted through their intents.
- **"Plain `REBUILD` refuses, `FORCE` proceeds" cannot be expressed.** An adopted seal exists only under a readable
  `gc/state`, and a readable `gc/state` already refuses a plain `REBUILD` (`CasGcScheduler.cpp:276-278`,
  `CasGc.cpp:7157-7162`). Every rebuild that reaches the check ran with `FORCE`. With a lost state the seal is not the
  adopted one.
- **The result row cannot carry the count.** The command answers `Queued` before the round starts. The count can go to
  the server log and to `phase_metrics` of `ReplayOwners` only.
- **Upgrade recipe** (`docs/operations/monitoring.md:516-517`, `:475-476`, `health.md:144`): it prescribes
  `REBUILD FORCE`, so B never refuses there. The operator who drained and lost the race learns it from a log line after
  the rows are gone.
- **A refusal of `FORCE`** would need a third grammar level and would block the recovery use: when rounds fail,
  candidates cannot drain.
- **Does not fix:** the leak. It also cannot help a pool where candidates never reach zero (a create budget below
  the arrival rate).
- **Size:** about 20 lines, one phase metric, one test, one doc sentence.

Population at risk, from code: with the default `cas_gc_round_intent_create_budget = 0`
(`CA/ContentAddressedSettings.cpp:73`) a `candidate` comes only from a create with an unknown outcome or a foreign
occupant (`CA/Gc/CasBlobIntents.cpp:17-50`). With a cap it is the backlog over the cap.

## 6. Option C: create intents before dropping the rows

- Needs the tokens, so the same run read as A, and the same "no edge in the rebuilt run" test, or writers republish
  referenced blobs.
- Adds one conditional `PUT` per candidate in a round documented to write only GC bookkeeping. Candidates exist where
  creates were capped or unconfirmed, so the rebuild would exceed the budget the operator set, or keep a fallback for
  unconfirmed creates.
- Reclaim then waits for the intent sweep from `""`, a `HEAD` per nomination, and the nomination period
  (`CasGc.cpp:5441-5455`).
- Constraints: no revive `GET`, deletes stay conditional, reuse by `HEAD` stays. It fails "one implementation": a
  create outside the merge rules, in a round that then forgets the row.
- Not smaller and not safer than A. Its only gain: the sentence "a rebuilt baseline carries no condemned row" stays
  true.

Other candidates, one line each:

- Run a regular round just before the rebuild: shrinks the set, does not close it, impossible when rounds fail.
- A statistics-only rebuild that keeps the adopted runs: fixes the upgrade recipe only, needs a new command form and a
  counting-only pass. Larger.

## 7. Recommendation

**A, plus B's warning for the rows A does not carry.**

Reason: A is the only option that removes the leak on the documented path. It adds no request kind, no format, and
no premise the deletion rules do not already place on a rebuilt baseline. B is a log line. C costs more than A.

**Before implementation:** one independent adversarial review of the claim "the rebuilt seal with carried rows is a
valid parent". It is argued here from code, not tested.

**Owner decisions inside A.**

1. A store error on an adopted run fails the rebuild (recommended) or drops the rows. The comment of
   `CASGCRebuild.ForcedRebuildSendsNoRequestAboutTheReplacedRuns` (`src/Disks/tests/gtest_cas_gc_rebuild.cpp:380-382`)
   states "sends no request about them"; with A that holds only for shards without rows.
2. Rows of a seal found by listing are not carried (recommended).
3. `intent_sweep_cursor` is still reset (recommended: rows dropped as referenced leave orphan intents).

**Size.**

| Where | Change | Lines |
|---|---|---|
| `ShardFoldOptions`, `CasBlobInDegree.h:560` | `parent_rows` field and contract | 6 |
| `foldDeltasIntoGeneration`, `CasBlobInDegree.cpp:492` | sort, one more input at the sentinel key, exception when a prior row meets a parent row | 20 |
| `Gc::rebuildBaselineBody` and `flush_shard`, `CasGc.cpp:6943` | read rows per shard, last flush with rows and `suppress_destructive`, summary, statistics, report, WARNINGs | 80-100 |
| hoist `summarize` (`:5059`) and the condemned statistics block (`:1870-1890`) | shared by round and rebuild | 30 moved |
| `RebuildReport` (`CA/Gc/CasGc.h:128`), `CA/Gc/CasGcPhaseNames.h` | three counts | 10 |

About 150 lines of product code in two functions plus two hoisted helpers; tests 350-450 lines.
Comments that become false: `CasGc.cpp:6946-6951`, `:7295-7297`, `:7600-7609`, `:7616`, `:7636-7640`, `:7703-7710`;
`CasBlobInDegree.h:558-559`.

**Tests.** Predictions are stated so a failure refutes the mechanism.

`gtest_cas_gc_rebuild_round.cpp`:

- `CASGCRebuildRound.CandidateRowWithoutIntentIsCarriedAndReclaimed`. Unconfirmed create, manifest deleted, `FORCE`
  rebuild, rounds until the body is absent. Prediction: fails at `87a4515908ab` (body never absent), passes with A.
- `CASGCRebuildRound.PendingRowIsCarriedAndDeletedByTheNextRound`. Replaces the assertion "a rebuilt baseline carries
  no condemned row" of `PendingRowWithIntentIsReclaimed` (`:464`).
- `CASGCRebuildRound.StandingRowIsCarriedAndItsIntentIsDeleted`. Prediction: fails if the flush is not suppressed.
- `CASGCRebuildRound.RowOfABlobAPartNamesAtTheChainEndIsDropped`.
- `CASGCRebuildRound.CarriedCandidateIsSparedWhenAWriterAdoptsItsBodyDuringTheRebuild` (no new body published, body
  present after 8 rounds, one edge).
- `CASGCRebuildRound.CarriedRowWhoseBodyWasReplacedSendsNoDeleteForItsToken`.
- `CASGCRebuildRound.RowsOfEveryShardAreCarried`, four shards: one with rows and no edge, one with no row and no read
  of its adopted run in the journal.
- `CASGCRebuildRound.StoppedRebuildLeavesTheAdoptedRows`.
- `CASGCRebuildRound.RefusedAdoptedRunDropsItsRowsAndWarns`.
- `CASGCRebuildRound.StoreErrorOnAnAdoptedRunFailsTheRebuild` (if decision 1 stands).
- `CASGCRebuildRound.RebuildWithRowsSendsNoHeadNoCreateAndNoDelete` (journal).

`gtest_cas_gc_rebuild_lost_state.cpp`: `CASGCRebuildLostState.RowsOfASealFoundByListingAreNotCarried`.

`gtest_cas_gc_pool_statistics.cpp`:

- `CASGCPoolStatistics.RebuildKeepsTheCondemnedFiguresOfCarriedRows`.
- Extend `CASGCRebuild.RandomHistoryWithRebuildsLeavesNoGarbage` (`:3646`) with unconfirmed creates and a create
  budget. Prediction: garbage beyond `may_stay` at `87a4515908ab`, none with A.
- `CASGCRebuild.TwoRebuildsOfIdenticalPoolsWriteTheSameSeal` (`:2708`) must stay green with rows present.

`gtest_cas_blob_indegree.cpp`: `CASThreeCursorMerge.ParentRowsAreCarriedAtZeroAndDroppedBesideAnEdge`.

**Doc sentences.**

Become false:

- `docs/operations/monitoring.md:488-489` "It drops every condemned row ... Reclaim of garbage waits until later
  rounds and those sweeps find it again."
- `monitoring.md:496-499` the `candidate` bullet, including "let regular rounds run until
  `CASPoolBlobsCondemnedOldestAgeRounds` has no value".
- `monitoring.md:517` "drain the candidates first".
- `docs/operations/health.md:144` "after the candidates are drained".
- `docs/operations/debugging.md:607` "It drops every condemned row, so no blob is pending deletion afterwards."
- `debugging.md:613-614` "It does not reclaim a blob body that no reference names after it." (true only for a body
  without a carried row).
- `docs/architecture/garbage-collection.md:1473` "drops every condemned row and resets `intent_sweep_cursor`, so the
  intent sweep then re-adopts every intent of the pool. It does not reclaim a body that no reference names
  afterwards."
- `garbage-collection.md:1101-1103` "or a rebuild cleared the state" (true only for a lost state or a dropped row).

Need a narrower wording: `debugging.md:609` and `monitoring.md:488` "condemns nothing" (it condemns no new blob and
keeps the condemned ones).

Become true and must be added: the rebuild keeps the condemned rows of the seal `gc/state` names; when it does not
(lost state, refused run); the three new `ReplayOwners` keys in the table at `debugging.md:551-562`.

## Limits of this report

- Nothing was executed. The safety claim is an argument over code, with two existing tests read as support.
- The claim covers a seal named by `gc/state` and read under the lease. It says nothing about rows of an unadopted
  seal.
- It assumes the rebuild's edge runs are exact at their cursors. That contract was not re-verified; the report
  shows only that deletion after a rebuild already depends on it.
- "Not a leak in the common path" (section 2) is about the code paths listed there, not about every way a body can
  exist without a row.

## Could not establish

- Whether a body `PUT` can land after the `HEAD` of its blob's zero transition (a writer that lost its mount, an
  ambiguous publication), and whether a fence or the build-sequence watermark prevents it.
- Whether opening a run stream (`CasOperation::stream`) sends a `HEAD`, which decides what
  `ForcedRebuildSendsNoRequestAboutTheReplacedRuns` sees once a shard has rows.
- The number of `candidate` rows on a real pool, and the memory of the largest shard's rows. `previewAdoptedShard`
  holds one shard's rows in memory; the count is known from the summary before the read.
- Whether `addShardStatistics` and the statistics object accept a reduced shard whose run holds rows and no edge.
- Whether the SQL command is still to be removed in favour of an offline tool (CAS-506 in `FACTS.md`). It moves where
  the change lands, not what it is.
- The eligibility rule of the orphan-manifest sweep; taken from `FACTS.md` and the docs.
- Exact behaviour of the age figure when `max_gen > state.round` at a rebuild; read from the formula only.
