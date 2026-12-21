# CAS GC rebuild keeps condemned rows: design {#cas-rebuild-condemned-rows}

Status, 2026-12-21: draft, deferred to the backlog (CAS-33.3). Not reviewed on its own. What is not shown yet:
`docs/superpowers/cas/reports/2026-12-21-review-followup/README.md`, section "A2".

A planned `SYSTEM CAS GC REBUILD` carries the condemned rows of the seal that `gc/state` names, so a blob that waits
for deletion is not leaked. This is item A2 of `2026-12-21-cas-review-findings-followup-design.md` (PR 3144 item 2).
It depends on two steps of A1 there: `algoFromByte` throws `UNKNOWN_FORMAT_VERSION`, and a failed body refill is
converted to `CAS_INVALID_STORE_ANSWER`.

All file and line references are at `87a4515908ab`. A bare `:N` continues the file named before it.
`CA/` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.

## Decision {#decision}

- When `gc/state` names the seal (`prior_seal_is_adopted`, `CA/Gc/CasGc.cpp:7094`), the rebuild carries the condemned
  rows of that seal. A row stays when the rebuilt run holds no edge of its blob. It is dropped when the run holds one.
- The rebuild sends no request about a blob body or a deletion intent and mints no row.
- No format change and no new object kind. An older server reads the rebuilt seal as any seal with rows.
- `REBUILD FORCE` does the same. `FORCE` means "replace a readable state", not "distrust its rows".
- Not carried: the rows of a seal found by listing; the rows of a shard whose adopted run is refused (open
  decision 3); a zero marker (no row, no token), which can stand beside a present body that was not usable and so is
  no evidence for a reclaim.

## Today {#today}

The rebuild writes a seal with an empty condemned summary for every shard (`CasGc.cpp:7641-7642`) and zero condemned
statistics (`:7688-7689`). A blob in state `candidate` whose manifest is already deleted is then named by no row, no
intent and no manifest: nothing reclaims it. `REBUILD FORCE` is the documented way to initialize pool statistics
after an upgrade (`docs/en/antalya/cas/operations/monitoring.md:517`), so this happens on healthy pools.

## What the change restores, and what a rebuild still changes {#exposure}

**Statement.** Regular folds already admit the lost-and-restored-manifest sequence below. Carrying rows restores that
exposure to rebuilt pools. A rebuild can change which rows progress and when, because it resolves some holds, keeps
selected cursors and restarts the deletion queues. With valid ref history and acknowledged objects that stay
readable, the rebuilt edges and the conditional delete protect live owners.

**The sequence, which needs no rebuild.**
1. A seal holds `candidate(t)` with no intent: the create budget was used up, or a create stayed unconfirmed
   (`CA/Gc/CasBlobIntents.cpp:16-18`). The original manifest is already reclaimed.
2. A writer stores a manifest, appends its precommit, finds the body by `HEAD`, finds no intent, reuses token `t`
   (`CA/Pool/CasPartWriteTxn.cpp:373-377`, `:508-531`) and promotes. The promote emits no edge
   (`CA/Pool/CasRefProtocol.cpp:805-808`).
3. The build is retired. The store loses the manifest. A fold reads the precommit, finds the manifest absent and
   skips it: no edge, no hold (`CasGc.cpp:4497-4521`; pinned by
   `CASGCFold.DeadPrecommitWithMissingBodyIsSkippedNotClampedForever`, `src/Disks/tests/gtest_cas_gc_fold.cpp:483`).
4. The row stays at an untouched zero: `candidate` becomes `pending`, then the body is deleted
   (`CA/Gc/CasIntentRules.cpp:142-158`). The manifest returns. The part names a deleted body.

Today's rebuild interrupts this sequence by dropping the row, at the price of the leak. The exposure itself is
tracked by CAS-648 (the skipped precommit) and CAS-634 (the store model).

**Two differences between a rebuilt pool and a pool that never rebuilds.**

| Difference | Mechanism | Effect with carried rows |
|---|---|---|
| The rebuild resolves a hold | A hold on any life suppresses deletion pool-wide (`CasGc.cpp:5163-5164`, `:5205`). The rebuild clears a hold at or below the recovered chain end (`:7575-7589`; documented at `docs/en/antalya/cas/operations/debugging.md:605-606`) | Rows of other lives progress to deletion, which regular folds would keep suppressed while the hold stands. Open decision 1 |
| The rebuild restarts the deletion queues and can postpone an edge | The rotating positions of the create and redelete budgets are reset (`CasGc.cpp:7746-7749`; pinned by `CASGCRebuildRound.SameGcStartsTheNewQueuesFromTheirStartAfterItsOwnRebuild`, `src/Disks/tests/gtest_cas_gc_rebuild_round.cpp:718-721`). A promoted owner above the kept cursor is checked and not counted (`CasGc.cpp:6871-6877`, `:7512-7513`, `:7546-7547`); the next fold installs its edge | A row can get its intent, and then its delete, in an earlier round than without the rebuild. Open decision 2 |

Neither adds a row state or shortens the minimum path: a `candidate` still needs a confirmed intent create and a
later round's delete decision.

## Rows {#rows}

**States.** `candidate`: no confirmed deletion intent; an unconfirmed create may have landed. `pending`: intent
confirmed. `standing`: written by a body-delete decision (`CA/Gc/CasBlobInDegree.cpp:829-838`), or by the adoption of
an orphan intent whose `HEAD` shows no body or another incarnation (`:848-882`).

| State at rebuild time | Today | New |
|---|---|---|
| Referenced blob | edge recounted | same |
| Row; the rebuilt run has no edge of the blob | row dropped | row carried unchanged: state, token, `condemn_round` |
| Row; the rebuilt run has an edge of the blob | row dropped | row dropped. Its intent, if any, is an orphan for the intent sweep, as after a spare |
| Zero marker | not carried | not carried |
| Seal found by listing: `gc/state` lost, undecodable, or readable at generation 0 (`CasGc.cpp:7119-7135`) | rows dropped | rows dropped; warning with the count when the seal decodes |
| Shard whose adopted run is refused | rows dropped | rows dropped; warning with the summary's count. Open decision 3 |

Rows are per shard and are carried whatever happens to a life. A life rebuilt at its chain end loses something else:
the parts removed after its old cursor are not folded, so no row is minted for their blobs.

**What a later regular round does with a carried row** is `decideIntentStep` (`CasIntentRules.cpp:88-160`), unchanged.
The gate that matters is the body delete. It needs all of:
- a `pending` row;
- that round's `HEAD` showing the row's token;
- an untouched zero for the blob in the parent run and the window;
- destruction permitted: complete intake, no unresolved hold, the parent confirmed (`CasGc.cpp:5158-5205`);
- a redelete budget slot;
- `DELETE If-Match` on the observed token.

Other outcomes do not need an untouched zero or an unsuppressed round (`CasIntentRules.cpp`). A row beside an edge
is dropped (`:103-111`). A `HEAD` that shows another incarnation re-condemns it, for every row state (`:116-122`). A
`candidate` whose body is gone is dropped (`:155-156`). A `standing` row whose `HEAD` shows its own token is an
anomaly and stays (`:130-131`).

## Mechanism {#mechanism}

1. **When.** Only with `prior_seal_is_adopted`, after the lease and the check that `gc/state` still names this seal
   (`CasGc.cpp:7178-7191`). In the final loop (`:7615-7616`), for each shard whose adopted summary has rows: read that
   shard's rows just before its last flush. Cost: a store error on that read fails the round after the replay.
2. **A new row-only reader.** `previewAdoptedShard` (`CasBlobInDegree.cpp:1170-1186`) is not reused: it has no stop
   check, keeps zero markers, and reports an absent run and a damaged run alike (`:198-218`, `:290-301`). The new
   reader returns one of three typed outcomes and throws everything else.

   | Outcome | Meaning |
   |---|---|
   | `Rows` | every row check, the run checksum and the shard summary passed. The reader drains each run through its final `false`: the checksum (`:262`) and the summary (`:272-279`) are checked there |
   | `Absent` | a run of the shard does not exist |
   | `Invalid` | bytes were read and failed: a decode error with a bad-bytes code (`CORRUPTED_DATA`, `CANNOT_PARSE_ESCAPE_SEQUENCE`, `TOO_DEEP_RECURSION`), the checksum, a row check or the summary. After A1 a read-boundary failure cannot carry these codes |

   - Stop: `throw_if_stopped` before each run open, before a second read, and every `kMergeRowsPerStopCheck` rows
     (256, `CA/Gc/CasBlobInDegree.h:583`). The bound is in rows; a request in flight ends by its own deadline.
     `RunPolicy` is consulted once per open (`CasBlobInDegree.cpp:284`) and is not a stop check.
   - Rows are staged privately. The merge gets them only when the whole shard passed. The rows of a first attempt
     are discarded before a second read.
   - The input is validated against the adopted seal: shard count, round, and the summary of that shard.
3. **The last flush runs for every shard with parent rows**, also with an empty final bucket. Today `flush_shard`
   returns early on one (`CasGc.cpp:7300-7301`), and a shard whose edges all went into budget flushes (`:7329-7330`)
   ends with one.
4. **The rows are a merge input.** `ShardFoldOptions` (`CasBlobInDegree.h:560-581`) gains a new field `parent_rows`.
   The merge loop (`CasBlobInDegree.cpp:1041-1151`) takes it into loop termination and minimum-key selection, at the
   source position of a prior condemned row. Each row is consumed once and does not set `cur_touched`. The runs of
   the earlier flushes stay the edge priors (`CasGc.cpp:7267-7268`). The adopted run itself is never a prior: its
   old edges would survive.
5. **Summary and statistics** are computed as a regular round computes them (`CasGc.cpp:1870-1890`): a `standing`
   row counts in the row figures and not in condemned stored bytes, and the overflow handling stays. Both move into
   shared functions.
6. **`ReplayOwners` reports four more counts:** rows carried, rows dropped as referenced, rows not read, and lives
   whose earlier cursor was given up. The last is counted in `rebuild_at_chain_end` (`:7423-7430`), which both
   branches that give up a cursor call (`:7453-7454`, `:7456-7460`). A life without an earlier cursor, or with its
   cursor at the chain end, is not counted. The counts are progress values, set as they change like the early
   metrics at `:7225-7229`, so a round that refuses or throws reports what it had counted. The late metrics at
   `:7617-7621` are lost on those paths.

**Memory.** Peak: the rows of one shard, twice (staged input and merge output). Today the rebuild keeps one
`RetiredMergeResult` per shard until the statistics pass (`:7291`, `:7670-7676`); with carried rows its
`still_retired` (`CasBlobInDegree.cpp:608`) and `spared` (`:683`) would hold the rows of every shard. So the
per-shard scalars (summary, row counts, oldest candidate round, stored bytes of rows that are not `standing`) are
computed right after each last flush, and the vectors are released.

## Inputs of the rebuild's last flush {#flush-inputs}

All four hold. The flag alone does not make the flush safe.

| Input restriction | Why | Test |
|---|---|---|
| `suppress_destructive = true` (default `false`, `CasBlobInDegree.h:570`) | without it a `standing` row decides `DeleteIntent` (`CasIntentRules.cpp:127-138`) | merge unit test with the flag off shows `DeleteIntent` |
| No hooks: no `peek_head`, no create, fresh, spare or decision-head hook | `decisionHeadNeed` looks at a touched key before suppression (`:28-39`); a suppressed round can still create an intent on a fresh touched zero | negative control: flag on, a working hook and a touched zero (a remove delta): a `HEAD` or a create is seen. The rebuild test counts zero hook calls |
| No nominations | a nomination under suppression throws `LOGICAL_ERROR` (`CasBlobInDegree.cpp:496-497`) | the rows of the rebuilt seal are a subset of the adopted rows |
| A parent row is not a touch | a touched zero is settled differently (`:1084-1092`) | with a decision-input observer: a parent row alone reports an untouched zero; the same key with a remove delta reports a touch |

## Proof obligation {#proof-obligation}

The claim under review: **the rebuilt seal with carried rows is a valid parent of a regular fold.** It holds when,
for every life, the rebuilt source-edge set equals the owners named by the manifests at the life's kept cursor, or
at its recovered chain end. The owner-count guard (`CasGc.cpp:7449-7450`) does not show this.

What the rebuild supplies is only the parent run and the row. These stay as they are:
1. GC never fetches a condemned body to revive it.
2. Every body delete is conditional on the observed incarnation.
3. A writer makes its precommit durable before it relies on a reused body, and reads the intent after its `HEAD`.
4. The rebuild derives no condemnation from a listing.
5. A row comes only from the adopted, validated parent and is supplied once per shard.

Trust in the rebuilt edge runs is not new for `pending` rows: today the intent sweep adopts the intent of a dropped
`pending` row on "no edge in the rebuilt run", and later rounds delete the body
(`CASGCRebuildRound.PendingRowWithIntentIsReclaimed`). It is new for a `candidate` whose manifest is deleted. The
row filter in the rebuild is not load-bearing: the next merge drops any row left beside an edge.

**Scope of the adversarial review, before any code:** the equality above, including early budget flushes, owners
checked and not counted, a refused run and a chain-end life; a key touched only in the unfolded window of a
chain-end life, which is an untouched zero in the rebuilt run; hold resolution; the restart of the rotating budgets;
a second rebuild over carried rows (no duplicate row); a competing leader (`:7186-7191`, `:7727-7735`).

## Failures of the adopted run {#failures}

| Condition | Reader outcome | Behaviour |
|---|---|---|
| Store error at the open or a refill, including `CAS_INVALID_STORE_ANSWER` | exception | round fails, nothing committed, no second read |
| Newer format, including an unknown algorithm byte | exception | round fails |
| Stop or teardown | exception | round ends `Cancelled` |
| Run absent | `Absent` | the current `gc/state` token is compared with the leased one. Probe error: propagates. Token moved: round fails with the state-moved message. Token equal: the run is refused. `throwIfStateMoved` (`CasGc.cpp:6517-6537`) is not enough: it logs a probe error and returns |
| Bad bytes | `Invalid` | the shard is read a second time. `Rows`: used. The same failure again: the run is refused. Another failure: round fails |
| Run refused | | rows of that shard dropped, warning with the summary's count, count in `ReplayOwners`, the rebuild continues |
| Rebuild stops or fails before its commit request | | nothing adopted; the adopted seal keeps its rows |
| Failure after the commit request was sent | | settled as any GC commit |

**Why a second read.** The run is streamed and decoded together: a body that ends early without an error reads as a
truncated record (`CA/Formats/CasTextFormat.cpp:381-382`). The second read gives limited evidence. Two short reads
can show the same symptom; the shard's rows are then dropped, which leaks and deletes nothing.

**Failure asymmetry of a refused run.** Dropping the rows wrongly leaks the blobs of one shard. Failing the round
wrongly blocks the recovery command on the damage it is run for. So the rows are dropped. Open decision 3.

## Not fixed {#not-fixed}

Stated in the docs: a lost or undecodable `gc/state`, a seal found by listing, a refused run, and the blobs of parts
removed after the old cursor of a chain-end life. The sweep cursors still restart after a rebuild
(`CasGc.cpp:7707-7710`).

## Tests {#tests}

gtest, suites named `CAS*`. A recording backend counts every verb (`GET`, stream open, `LIST`, `HEAD`, `PUT`,
`DELETE`) under `blobs/`, the intent prefix and the adopted runs.

| Test | Asserts | At the base |
|---|---|---|
| `CandidateRowWithoutIntentIsCarriedAndReclaimed` | intent proven absent, manifest deleted; the row is in the rebuilt seal; later rounds delete the body | fails |
| `pending` and `standing` rows carried | the row in the first rebuilt seal and the `ReplayOwners` count. `CASGCRebuildRound.PendingRowWithIntentIsReclaimed` asserts the opposite at `gtest_cas_gc_rebuild_round.cpp:464`; that assertion is replaced | fails |
| Row of a referenced blob | first rebuilt seal: row absent, counted as dropped; later rounds send no conditional delete; body kept | fails on the count |
| Early-flushed shard | small `rebuild_edge_budget_override`; a shard flushed early that ends with an empty bucket: its row of an unreferenced blob is carried, its row of a blob whose edge went into the early flush is dropped | fails |
| Four shards: one with rows and no edge, one without rows | row carried; no request for the shard without rows | fails |
| The four input restrictions | table above | new |
| Writer reuses the body during the rebuild | first rebuilt seal has the row; the next merge spares it; no delete request; body kept | fails on the row |
| Replaced body | the row is carried; the later `HEAD` shows another token; no delete for the old one | fails on the row |
| Stop during the row read | a run of more than 256 rows, stop raised inside it: at most 256 more rows are decoded; adopted seal and rows unchanged | new. Fails when only the run open checks the stop |
| Backend `stream` throws a malformed-record code at open; a refill throws one | round fails with `CAS_INVALID_STORE_ANSWER`; one stream open; no refused shard; no seal written | new |
| Refused run | bad checksum on both reads: rows dropped, warning, count | new |
| Interrupted run | first read ends early, second is whole: the sorted row set and the summary equal the valid input | new |
| Two different failures | round fails | new |
| Absent run, state not moved | the probe read is observed; the run is refused | new |
| Absent run, `gc/state` moved | the state-moved verdict before any seal write | new |
| Absent run, probe fails | the probe's error propagates | new |
| No request about a blob body or an intent | zero requests of any verb under `blobs/` and the intent prefix | passes: a pin, with the new counters |
| Rows of a listed seal are not carried | | passes: a pin |
| Statistics keep the condemned figures | row counts and stored bytes equal the adopted ones for carried rows | fails |
| A second rebuild | the same row set, no duplicate | new |
| Differential: one initial pool, schedule "regular rounds" against "rebuild, then regular rounds" | `candidate(t)` without intent, a writer reuses `t`. Positive control: the writer's manifest stays readable: in both schedules the body is kept and the part reads. Loss variant (manifest absent when the fold reads the precommit): the same final outcome in both schedules | new |
| Hold resolved by the rebuild | two lives, one held, a carried row in the other: the outcome that open decision 1 selects | new |
| `CASGCRebuild.RandomHistoryWithRebuildsLeavesNoGarbage` with unconfirmed creates | the generator is seeded to reach "candidate, intent absent, manifest deleted, rebuild"; the test asserts that it did | fails |
| `CASGCRebuild.TwoRebuildsOfIdenticalPoolsWriteTheSameSeal` with carried rows | includes a final empty bucket after an exact-budget flush | new |

`CASGCRebuild.ForcedRebuildSendsNoRequestAboutTheReplacedRuns` (`src/Disks/tests/gtest_cas_gc_rebuild.cpp:382`)
overrides only `head` and cannot see a stream. It narrows to shards without rows and uses the recording backend.

## Docs {#docs}

Sentences that become false:
- `docs/en/antalya/cas/operations/monitoring.md:488`, `:496-499`, `:517`; `health.md:144`; `debugging.md:607`, `:613`.
- `docs/en/antalya/cas/architecture/garbage-collection.md:1473`.
- `utils/cas-monitoring/README.md:168`, `:180`.
- The alert annotation "Drain deletion candidates before the rebuild: it drops every condemned row":
  `alerts/cas-alerts-prometheus.yml:307`, `:317`, `alerts/cas-alerts-operator.yml:295`, `:305`, and 12 expected
  annotations in each of the two `alerts/tests/*.test.yml` files.

The advice to drain candidates before a planned rebuild goes away. `debugging.md:551` gains the new `ReplayOwners`
keys. The "Not fixed" list and the two differences of a rebuilt pool go into `debugging.md`. Code comments that say
a rebuilt baseline has no row change, for example `CasGc.cpp:7616` and `:7709`.

## Open decisions for the owner {#open-decisions}

1. **A rebuild that resolves a hold, with carried rows.**
   - (a) Accept: the rebuild carries the rows and resolves the hold; deletion resumes pool-wide. Cost: rows of
     other lives progress, which regular folds would keep suppressed while the hold stands. Today's rebuild already
     resumes deletion for every `pending` row (through its intent) and for later condemnations.
   - (b) A rebuild that resolves any hold drops all carried rows, with a warning. Cost: the leak stays in that case;
     about 10 lines and one test.
   - Recommendation: (a). The hold is on another life; the rows' own lives pass the same checks as without it.
2. **The deletion queues restart, and an edge can be installed one fold later.**
   - (a) Accept. Cost: a row can reach its intent or its delete in an earlier round than without the rebuild. The
     minimum path does not shorten.
   - (b) Keep the rotating positions across a rebuild that carries rows. Cost: reverses a pinned behaviour
     (`SameGcStartsTheNewQueuesFromTheirStartAfterItsOwnRebuild`). The postponed edge stays until the rebuild shares
     the fold's code (CAS-635).
   - Recommendation: (a).
3. **A refused adopted run.**
   - (a) Drop the rows of that shard and commit. Cost: the blobs of those rows leak, as every row does today.
   - (b) Fail the round. Cost: a pool with one damaged run cannot be rebuilt by a planned rebuild; it needs the
     repair form of open decision 1 of the main spec.
   - Recommendation: (a) while that decision stays at one command.
4. **Order against CAS-648 and CAS-634.** Carried rows restore the lost-and-restored-manifest exposure to rebuilt
   pools.
   - (a) Land this change first. Cost: a rebuilt pool has the exposure every other pool has.
   - (b) Wait for CAS-648. Cost: the leak stays until then, on every `REBUILD FORCE` after an upgrade.
   - Recommendation: (a).

## Considered and not taken {#rejected}

- A `LIST` of `blobs/` that records unreferenced blobs for the next regular round: finds blobs orphaned by earlier
  rebuilds too, but needs a full listing and a new kind of run record, and is unsafe when the owners themselves were
  found by listing. CAS-33.3 covers the same residue.
- Warn only, with a count of outstanding candidates: fixes no leak.
- Refuse the rebuild: a readable `gc/state` already makes every such rebuild a `FORCE`, so a refusal blocks it.
- Create intents before dropping the rows: needs the same read, adds one `PUT` per candidate, reclaims later.
- A seed run that holds only the rows, as the prior of the first flush: no merge change, but one more object and
  lease renewal per shard, and the summary threaded through every flush.
- The adopted runs as priors with a "rows only" filter: no validation before use unless the run is read twice.
- Rows turned into nominations: needs a `HEAD` per row and claims an intent that a `candidate` does not have.
