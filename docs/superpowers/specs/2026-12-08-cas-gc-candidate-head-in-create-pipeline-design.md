# CAS GC: the candidate `HEAD` moves into the intent-create pipeline {#top}

Rework of https://github.com/Altinity/ClickHouse/pull/3000 (branch `work/antalya-26.8/cas-gc-reduce-speed`, code at
`8a212b543b62`). Status: design, not implemented.

## Decision {#decision}

A blob the merge brings to in-degree zero with no row (`fresh_transition`) gets one job on the GC I/O pool. The job
sends the decision `HEAD`, decides from its answer with the existing pure rules, and sends the intent `PUT` when the
decision is `Create`. The job joins the existing create pipeline: its run record and every record after it are held
until its answer is taken, in send order. The merge does not wait for the job.

- No `HEAD` is sent for a blob the merge does not take. On a fold that drains every shard, candidate `HEAD`s per take
  are exactly 1.
- `head_candidates`, `topUpHeadHints`, `discardLiveHeadHints` and the discard wait of candidate hints are removed.
- Executor requests in flight stay bounded by the pool's threads; the round thread adds at most one inline request
  (`peek_head`, adoption). Jobs sent with an answer not taken stay bounded by `create_window`, the read-ahead window
  (`max(1, GcReadAhead::window)`).
- Protocol steps and their order per blob do not change: `HEAD`, then `PUT`, in one job. Only the thread changes.
- No format change, no new setting, no new count budget. Observable changes are listed in
  [behavior changes](#behavior-changes).

Paths: `Gc/...`, `Backend/...` and `Tools/...` are relative to `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.
Other paths are relative to the repository root. Code lines are at `8a212b543b62` unless a line names another commit.

## Context {#context}

**What PR 3000 does.** The reduce reads candidate `HEAD`s ahead:
- `head_candidates` (`Gc/CasGc.cpp:4481-4503`) holds each blob for which some `(blob, source_id)` key has a removal as
  its last verdict this round, counting `orphan_source_retirements` as removals, and no key has an activation as its
  last verdict. It is a superset: a blob that keeps an untouched prior edge is a candidate the merge never takes.
- `topUpHeadHints` runs before every take (`Gc/CasGc.cpp:2572-2585`). It discards hints the merge passed, then hints
  forward until `4 × cas_gc_io_concurrency` candidate `HEAD`s are outstanding (`GcReadAhead::window`).
- `head_blob` takes the hinted answer (`Gc/CasGc.cpp:2634-2676`). The intent `PUT` is already asynchronous: `outstanding`,
  `held`, `takeOldestAnswer`, `kHeldRunRecords` and `create_window` in `Gc/CasBlobInDegree.cpp:69, 548-632, 1007-1009`.

**What it costs.** Each take refills the window, so a shard with a low take ratio pays up to one window less one of
unused `HEAD`s per take: 191 per take at the default width 48. The reviewer's example: 6,400 `HEAD`s for 100 takes at
width 16, against 164 before the PR. `discard` also waits for each dropped request, queued ones included
(`Gc/CasGcReadAhead.cpp:198-217`). A one-column mutation of a wide part, once the old part is removed, gives such a
shard: every column blob loses an edge, one in a hundred loses its last.

**History** (evidence in this repository, not in the PR tree):
- The same discard rule was CAS-29.5, spec `docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md`
  section A2 (last changed in `20d44ae36f2c`). Commit `aa51587b5c1` removed it: it "issued more HEAD requests than it
  saved (15-34% of takes)". Measurements: `docs/superpowers/reports/2026-09-30-cas-gc-request-cuts/03-long-rounds-and-latency.md`
  and `04-leak-verdict-rca-and-head-window.md`.
- The task's reopen condition: "Reopen only with a workload where inline HEADs dominate a round, and with a rule that
  does not hint candidates it then discards" (backlog task CAS-29.5).
- PR 3000 met the first half on S3 (15,808 serial `HEAD`s in 2,229 s of a 2,233 s `fold_reduce`) but not the second.
  Source: `tmp/intents/measure/phases/D052-VS-CAS-29.5.md` (untracked working file). This design meets the second
  half: it hints nothing.

**Review of PR 3000** (`tmp/pr3000-triage/report.md`, untracked):
- A: wasted candidate `HEAD`s and the discard wait. Fixed by this design.
- B: `intent_create_wait_us` is 0 at width 1 (`Gc/CasGcReadAhead.cpp:231-235`). Fixed in [metrics](#metrics).
- C: the discard wait polls no stop. The candidate discard goes away; see [limits](#limits).
- D: the PR text omits that `clickhouse-disks cas-migrate-pool` also moves to 48. Fixed in [PR text](#docs).

## Options considered {#options}

- **Keep the read-ahead, cap the waste** (hint only candidates with no other prior edge): needs a look-ahead over the
  prior run's edges, and still pays for misses. Rejected: more code than this design, still speculative.
- **Cancel unsent hints:** PR 3000 tried it; 0 of 3,364 dropped hints were unsent (`tmp/gc-bastille/REPORT.md`,
  untracked). Rejected: saves nothing.
- **Base read-ahead, as before PR 3000** (control B): a candidate hint window that is never discarded
  (`Gc/CasGc.cpp:2570-2574` at `c4d694a2e371`), so unused hints pin it and later takes run inline, serially on the
  round thread. Rejected: the S3 figure above (15,808 serial `HEAD`s in 2,229 s of `fold_reduce`).
- **Wholly inline `HEAD`:** no hint at all. Rejected: every take is the serial `HEAD` that dominated that figure.
- **Two-stage pipeline** (a `HEAD` job, then a `PUT` job started when the `HEAD` answer is taken): same requests, two
  round-thread hand-offs per blob, and the `PUT` cannot start before the take. Not measured. Rejected: more state for
  no request saved.
- **One job, `HEAD` then `PUT`** (this design): only real takes pay, one hand-off per blob.

## Design {#design}

### Capabilities {#capabilities}

`ShardFoldOptions` keeps two independent capabilities, as `head_blob` and `create_intent` are today
(`Gc/CasBlobInDegree.h:564-568`):

| Fresh-transition `HEAD` | Intent create | Caller | Fresh transition | Row creates |
|---|---|---|---|---|
| yes | yes | `Gc::fold` | job: `HEAD`, then `PUT` when admitted | create job |
| yes | no | tests (`gtest_cas_blob_indegree.cpp:622-640`) | job: `HEAD` only, decision `Candidate` | none |
| no | yes | tests (`:424-434`) | no job; see below | create job |
| no | no | rebuild (`Gc/CasGc.cpp:5746-5757`), tests | no job; see below | none |

- `create_budget_admits` stays `create capability && budget admits` (`Gc/CasBlobInDegree.cpp:697-698`).
- Without the `HEAD` capability the transition decides nothing, as an unset `head_blob` does today (`:739-745`).
  `closeBlob` may still adopt a nomination through `peek_head` (`:887-888`); otherwise the blob gets its `Zero` marker.
- Both capabilities start jobs on one executor and share one window: `create_window`.

### The job {#job}

When the merge closes a blob with `fresh_transition` (no row, at zero, touched; `Gc/CasBlobInDegree.cpp:695`) and the
`HEAD` capability is set, the round thread:

1. Builds the `IntentRuleInput` without `head`, as `settleBlob` does today (`:691-699`).
2. Charges the create slot when `input.create_budget_admits` (see [budget](#budget)).
3. Emits the blob's held record in state *unresolved*, carrying the job's id and the blob's nomination, if any, by
   value.
4. Starts the job and pushes it to `outstanding`.
5. Drains while `outstanding.size() >= create_window` (as `:630-631` does today, but after step 3, so the record an
   answer resolves always exists).
6. Goes on merging.

A row create follows the same order: the row's held record is emitted first, carrying the row by value, then the create
is started, then the drain.

The job runs on a pool thread under the round's admitted generation, like `startCreate` today
(`Gc/CasGcReadAhead.cpp:237-269`):

1. Sends `HEAD` of the blob key with `Retry::standard()`.
2. Converts the answer to `BlobHead` without side effects: absent, undecodable (`size < blob_header_len`), or present with
   the payload size. This is the pure half of `blobHeadOf` (`Gc/CasGc.cpp:2624-2632`).
3. If decodable, computes the decision: `classifyDecisionHead(meta)`, then `decideIntentStep(input)`
   (`Gc/CasIntentRules.cpp:21-26, 88-99`). Both are pure. The decision is computed once, here.
4. If the step is `Create`, sends the intent `PUT` with `createBlobIntent` (`Gc/CasGc.cpp:2742-2766`).
5. Returns the raw answer, the `BlobHead`, the decision and the create result.

**Lifetime rule.** The job owns its payload by value: the blob, the `IntentRuleInput` (no row for a fresh transition),
`blob_header_len`, and the request parameters. Beyond that it may hold only what outlives `GcReadAhead`: the `Gc`
object and the store's `Layout`, as `create_request` does today (`Gc/CasGc.cpp:2742-2744`). It never refers to a fold
local, `ShardFoldOptions`, a held record or a helper lambda of `Gc::fold`: those die before `~GcReadAhead` waits
(`Gc/CasGc.cpp:2426` constructs `reads` before them). The answer closure may refer to round-thread state, because it
runs only on the round thread inside the fold; an unwinding fold destroys it without calling it.

**Width 1.** At width ≤ 1 the executor runs the job on the round thread before `start` returns, as `startCreate` does
today (`Gc/CasGcReadAhead.cpp:231-235`), and `create_window` is 1, so the answer is taken before the merge opens the
next blob. The request trace at width 1 is therefore that of `8a212b543b62`: `HEAD`, `PUT` when admitted, the adoption
`HEAD` when nominated and no row, then the next blob. The one exception is the intended [budget](#budget) change: with a
cap set, an admitted fresh transition whose `HEAD` shows no body spends a slot, so a later `PUT` may not be sent. The fold has one path at every width. The inline dispatch is the executor's
existing rule for every GC read-ahead family at width ≤ 1 (`hint` sends nothing, `take` reads inline,
`Gc/CasGcReadAhead.cpp:69, 177-178`), and it is the documented meaning of `cas_gc_io_concurrency = 1`
(`docs/en/antalya/cas/configuration.md:109`). This design adds no width branch and keeps that one; removing it is a
change to every family, out of scope.

### Taking the answer {#take}

Answers are taken on the round thread in send order by `takeOldestAnswer`: when `outstanding` reaches `create_window`,
when `held` exceeds `kHeldRunRecords`, and at the shard's end. For a fresh-transition answer the round thread does, in
this order, what `head_blob` and `settleBlob` do today:

1. Emits `IndegZero` and `GcRetireObserve` (present or absent, with the raw token).
2. Undecodable: emits `CorruptDecode`, counts `CASGCUndecodableBlobBody` and `undecodable_bodies`. No row.
3. Present with a canonical token: counts `report.candidates`, `report.condemned`, `CASGCRetiredCondemned`, emits
   `BlobRetire`.
4. Token rejected: counts `CASGCIntentTokenRejected` and `rejected_tokens`. No row.
5. Acts on the decision:
   - `Create`: row with the observed token and size, stamped with this round; `pending` when the create is confirmed
     (pushed to `confirmed`), else `candidate` (counted in `unconfirmed_creates`).
   - `Candidate` (create not admitted): row `candidate(t)`, no `PUT` was sent.
   - `None` (absent, token rejected): no row.
6. No row, and the record carries a nomination: runs `adoptOrphan` (`Gc/CasBlobInDegree.cpp:836-874`) now, with its own
   inline `peek_head`, as `closeBlob` does today (`:887-888`). A fresh transition that produced a row sends no adoption
   `HEAD` (asserted by `src/Disks/tests/gtest_cas_gc_intents.cpp:2163-2192`).
7. Resolves the record: *with row* (the condemned row) or *without row* (the `Zero` marker). Writes every writable
   record.

A record is writable only when resolved; adoption runs only on a record resolved without a row.

The `HEAD` and the `PUT` run in the worker, so their per-request `ProfileEvents` (`CASGCIntentCreated`,
`CASGCIntentConfirmedExisting`, `CASGCIntentUnconfirmedCarry`, the store's request counters) land on the worker's
thread, as creates do today.

### Outcomes {#outcomes}

| `HEAD` answer | Admitted | Decision | Requests | Record | Trail |
|---|---|---|---|---|---|
| absent (404) | any | `None` | `HEAD` | `Zero` marker, or an adopted row if nominated | `IndegZero`, `GcRetireObserve` absent |
| body shorter than the envelope | any | none computed | `HEAD` | as above | + `CorruptDecode` |
| non-canonical token | any | `None` | `HEAD` | as above | `GcRetireObserve` present, no `BlobRetire` |
| canonical | no | `Candidate` | `HEAD` | `candidate(t)` | + `BlobRetire` |
| canonical | yes | `Create`, confirmed | `HEAD`, `PUT`, maybe a resolve `GET` | `pending(t)` | + `BlobRetire` |
| canonical | yes | `Create`, unconfirmed | `HEAD`, `PUT`, maybe a resolve `GET` | `candidate(t)` | + `BlobRetire` |
| `HEAD` or `PUT` throws | any | — | as sent | none; the round fails | none for this blob |

- **404 never throws.** An absent body is an answer, as today.
- **Resolve reads** follow a `PUT` whose key is occupied (an equal occupant confirms, any other is unconfirmed) and a
  `PUT` whose outcome is ambiguous; the write and its settlement can repeat (`Gc/CasBlobIntents.cpp:23-27`,
  `Backend/CasRequests.cpp:1451-1477`). All of it runs inside the job, as inside a create today.
- **A suppressed round** takes the same path: a fresh transition condemns and creates in any round
  (`Gc/CasIntentRules.cpp:95-97`). Nominations never reach a suppressed round (`Gc/CasBlobInDegree.cpp:490-491`).

### Failures {#failures}

| Failure | Where it surfaces | State left |
|---|---|---|
| The pool refuses the job | `start` throws (`Gc/CasGcReadAhead.cpp:273-280`) | no future registered; the job's record and every held record die with the unwinding fold |
| Inline job throws (width 1) | `start` throws the request's error | as above |
| Pool job throws | recorded as the shared failure; jobs that start later send nothing and rethrow it (`:241-266`); the take of a failed answer rethrows | jobs already running finish; `~GcReadAhead` waits for every started job (`:49-50`) |
| Round-thread side effect at take throws | from `takeOldestAnswer` | no job is stopped and no failure is recorded: every job already sent, up to `create_window`, runs to its end and may still send its create; `~GcReadAhead` waits for each |

In every case:
- The failing shard's run is not written, and the round does not commit `gc/state`. Runs of earlier shards may already
  be written (`Gc/CasGc.cpp:4623-4679`); nothing adopts them.
- No body or intent delete of the round is sent: they run after the fold.
- An intent created by a job whose answer was not taken:
  - **fresh-transition job:** its new row is not committed. A retried round folds the same transition again and
    confirms the existing intent (`src/Disks/tests/gtest_cas_gc_intents.cpp:2437-2468`); otherwise the intent sweep
    adopts it.
  - **row-create job:** the row committed by an earlier round survives, and the next round applies the normal rules to
    it. An untouched candidate row retries the create without a `HEAD` (`Gc/CasIntentRules.cpp:154-158`;
    `src/Disks/tests/gtest_cas_gc_intents.cpp:561-577`). A replacement for another incarnation
    (`Gc/CasIntentRules.cpp:113-121`, `Gc/CasBlobInDegree.cpp:795-804`) leaves the old incarnation's row, possibly
    `pending` or `standing`; it and a touched row are decided again, with a new `HEAD` where the rules need one. This
    is today's behavior. The [failure tests](#other-tests) include a replacement create that succeeds in a round that
    then fails.

### Run order and `still_retired` {#run-order}

Today a row enters `still_retired` when it is decided, and a held record names it by index
(`Gc/CasBlobInDegree.cpp:556-561, 626`). A fresh transition does not know at send whether it has a row, so its index
cannot be reserved.

Change: a row enters `still_retired` when its record is written.
- A held record has one of three states: *unresolved* (job id, nomination), *with row* (the row by value, and the old
  token when the row replaces another incarnation), *without row* (an edge or a `Zero` marker).
- `writeRecord` appends the row to `still_retired`, then `ReplacedEntry{index, old_token}` to `replaced`, then the run
  record.
- `settleBlob` returns the row it decided instead of pushing it. `closeBlob` tests that result instead of comparing
  `still_retired.size()` with `retired_before` (`:880, 887, 896`).
- A create answer updates the row inside its held record. The record cannot be written before the answer is taken.

So `still_retired` stays "every row the output run holds, in run order" (`Gc/CasBlobInDegree.h:371`) by construction,
and `ReplacedEntry::row` and its consumer (`Gc/CasGc.cpp:1246-1248`) do not change. The lists filled at decide time
(`spared`, `to_standing`, `body_deletes`, `intent_deletes`, `spare_intent_deletes`, `adopted`) already hold values.

### Ordering {#ordering}

- **Per blob:** `HEAD` before `PUT`, in one job. Both after the round's cut: the job starts when the merge closes the
  blob, after intake.
- **Decision to go to zero:** depends only on the run and the deltas (`cur_edges`, `cur_touched`, the absent row), never
  on the `HEAD`. Whether the blob gets a row or a `Zero` marker depends on the answer; that is why its record is held.
- **Run bytes:** written in merge order. Given the same `HEAD` answers and create outcomes, the run is byte-identical at
  width 1 and width N.
- **Trail:** per blob, `IndegZero`, `GcRetireObserve`, then `CorruptDecode` or `BlobRetire`, adjacent, as today. They
  fire at take, so only for answers taken. Today `IndegZero` fires when the merge enters `head_blob`,
  before it takes the `HEAD` result, whose request may already have finished (`Gc/CasGc.cpp:2583-2584, 2636-2646`).
  With the job it fires when the answer is taken, after the `HEAD` and any `PUT`.
  Across blobs, events the merge emits synchronously for later blobs can come before a fresh transition's trail; no
  bound on that displacement is promised.
- **Post-fold order and first examples:** `adopted` is filled in adoption order, and `BlobIntentAdopt` events follow
  it (`Gc/CasGc.cpp:1205-1213`). A nominated fresh transition adopts at take, so at width N a later nomination-only blob
  can come first. Likewise the first example kept by `rejected_tokens` and `undecodable_bodies` (`Gc/CasBlobInDegree.h:350-355`) can
  come from a later blob. `unconfirmed_creates` keeps its order: it is only updated when a create answer is taken
  (`Gc/CasBlobInDegree.cpp:591-601`), in send order before and after. The sets and counts are the same at every width; only
  their order and the logged example can differ. Tests compare membership and counts, not order.
- **Counters:** `report.candidates`, `report.condemned` and `CASGCRetiredCondemned` move with `BlobRetire`. Totals per
  committed round do not change.

### Budget {#budget}

`GcRoundWorkBudget::intent_creates` is a count budget (`Gc/CasBlobInDegree.h:451-455`), default `0`, unbounded
(`docs/en/antalya/cas/configuration.md:282`). Today its slot is taken when a create is sent, after the `HEAD`
(`Gc/CasBlobInDegree.cpp:618-623`). With the job, the round thread learns whether a `PUT` was sent only at take.

**Rule:** the slot is charged at send when the job is admitted to create. It stays charged when the `HEAD` shows nothing
to condemn (absent, undecodable, token rejected).

Failure asymmetry:
- **Charge at send (chosen).** Over-charges only fresh transitions whose body is gone or unusable. Cost when the cap
  binds: a later blob of this round records `candidate(t)` and gets its create in a later round. Creates sent still
  never exceed the cap. Every charge happens on the round thread in run order, so admission is the same at width 1 and
  N, and `RotatingBudget::last_taken` stays monotonic (`Gc/CasBlobInDegree.h:425-449`).
- **Charge at take, if created.** Admissions in flight see a stale `used`: up to `create_window − 1` creates past the
  cap. Rejected: breaks the cap.
- **Reserve at send, release at take.** The cap holds, but a later blob is refused while an earlier job is unresolved,
  so rows differ between width 1 and N when the cap binds. Rejected.

**Behavior change.** With a cap set, a round can now send fewer creates than before: one fewer per admitted fresh
transition whose `HEAD` shows no body to condemn. This applies at width 1 too. The resume position is still published
only after a successful commit (`Gc/CasGc.cpp:1470-1475`). The docs bound "every candidate gets a create within
`ceil(N / B) + 1` rounds" (`configuration.md:282`) becomes "within `ceil((N + A) / B) + 1` rounds", where `A` is the
number of admitted fresh transitions with no body to condemn in those rounds. Both bounds hold only for a fixed
cohort of `N` eligible candidates, under a stable leader, over consecutive committing rounds that are not suppressed:
a suppressed round creates nothing for untouched candidates (`Gc/CasIntentRules.cpp:124-125`) yet still moves the
create resume position (`Gc/CasGc.cpp:1472-1475`), and new arrivals add to `N`. This limit is inherited; the docs
change states it.

No new count budget is added. The stage C deadline, when it lands, cuts this family like any other.

### Concurrency and memory {#memory}

- **Requests in flight:** at most the pool's `gc_io_concurrency` threads, plus one inline request of the round thread
  (`peek_head`, `adoptOrphan`). A job holds one thread for its `HEAD` and its `PUT` in turn.
- **Jobs sent, answer not taken:** at most `create_window`, shared by fresh-transition jobs and row creates. It is
  `max(1, GcReadAhead::window)` (`fold_jobs.window` in `Gc/CasGc.cpp`): `4 × cas_gc_io_concurrency` above width 1, 1 at
  width 1. Answers are taken in send order, so a finished job behind a slow one keeps its slot. Pool requests in
  flight are bounded by the item above, not by this window.
- **Queued on the pool by the reduce:** at most `create_window` jobs, plus the pending-row and spare-row hint windows
  (`4 × width` each). The pool's queue is unbounded (`Gc/CasGc.cpp:463-474`), and intake can leave requests in it: a
  walk that stops at an absent first manifest discards only its windowed hints, not the manifest edges it hinted
  without a window (`Gc/CasGc.cpp:3150-3157, 3652-3657, 3732-3736`). Jobs queue behind those too. This is inherited
  and not changed here.
- **Held records:** after each drain at most `kHeldRunRecords` per shard; transiently `kHeldRunRecords + 1`
  (`Gc/CasBlobInDegree.cpp:612-615`), as today. A record now carries its row by value; the row moves from `held` to
  `still_retired`, which holds every row of the shard anyway. Added memory: at most 16,385 rows in transit per shard.
- **Freed:** `head_candidates`, one `BlobRef` per candidate blob of the round across shards. The
  `last_verdict_is_remove` map (`Gc/CasGc.cpp:4482-4486`) is then built only when `keep_read_ahead_sets` holds, with
  the same rules: last verdict per `(blob, source_id)`, `orphan_source_retirements` counted as removals, any surviving
  activation excluding the blob.

### Pending-row and spare-row read-ahead {#pending-rows}

Unchanged in mechanism:
- `PendingHeadHints`, `pending_head_reserved`, `spare_head_reserved`, `settling_pending_head` and `redeleteBudgetFull`
  keep their windows and rules (`Gc/CasGc.cpp:4505-4575`).
- `touched_blobs` and `referenced_blobs` are built as today (`Gc/CasGc.cpp:4477-4503`); only the push into
  `head_candidates` goes. They keep the source-retirement overrides, which the touched-row reservation barrier needs
  (`:4514-4516`).
- `discardReservedReads` keeps the pending and spare discards and loses `discardLiveHeadHints`
  (`Gc/CasGc.cpp:4577-4586`).
- A blob is a fresh transition (no row) or has a row, never both, so a fresh-transition job and a row hint never
  target one key. A row-create job can follow a row hint on the same key: a pending row takes its hinted body `HEAD`,
  sees another incarnation, and starts a replacement create (`Gc/CasBlobInDegree.cpp:755-776, 795-801`). The hint is
  consumed before the job starts, so the two never overlap.
- Fresh-transition jobs never take a redelete slot: a slot is taken before a pending row's body `HEAD` (`Gc/CasBlobInDegree.cpp:762`),
  or for a `DeleteBody` or `Standing` decision (`Gc/CasBlobInDegree.cpp:784-786`), and all of these need a row.
- `ReadFamily::CandidateHead` hints are gone. The per-family windows of `97e1fd0bf4c4` stay for the two row kinds.

Jobs and hints share the pool's FIFO queue. A job waits behind every request queued before it: the reduce's two hint
windows and any intake leftovers above. See [measurement](#measurement).

### Code changes {#code}

- `Gc/CasBlobInDegree.h`: one job executor with two independent capabilities ([capabilities](#capabilities)); update
  the `ShardFoldOptions` and `foldDeltasIntoGeneration` contracts (`:558-607`).
- `Gc/CasBlobInDegree.cpp`: the fresh-transition branch of `settleBlob`, the three-state `HeldRecord`, `writeRecord`,
  `takeOldestAnswer`, `closeBlob`, the emit-then-start-then-drain order; `adoptOrphan`, `observedRow`,
  `noteTokenRejected`, `noteUndecodable` and `carryUndecodable` take the blob as an argument instead of `cur_blob`.
- `Gc/CasGcReadAhead.{h,cpp}`: `startCreate` generalised to start a job of either kind; width-1 accounting
  ([metrics](#metrics)); waits read through the `clock_ns` seam instead of `steadyNowNs`. The class comment says jobs
  are the fold's own requests, not read-ahead: never speculative, answers taken in send order.
- `Gc/CasGc.cpp`: remove `head_candidates`, `head_hint_shard`, `first_live_hint`, `next_head_hint`, `topUpHeadHints`,
  `discardLiveHeadHints`; split `head_blob` into the job (I/O and pure decision, value-owned) and the take-time side
  effects; rewrite the comment above the read-ahead sets (`:4469-4476`), which no longer describes candidates.

## Metrics {#metrics}

The metric surface shrinks to what the gate and the A/B need. The gate and the request A/B read the logical keys that
exist in both PR 3000 and the rework; [measurement](#measurement) says what carries the comparison with the base. The
gate test calibrates the candidate keys once against the store double's own `HEAD` count, so no key is trusted
unchecked.

**Kept or added on `fold_reduce`.** All are set after every shard's reduction drained (`Gc/CasGc.cpp:4752-4769`); the
fold can still fail later, in its checks and the seal write (`:4791-4830`). On a reduction that fails they are absent.

| Key | Meaning | Width 1 | Width N | Test |
|---|---|---|---|---|
| `candidate_head_reads_issued` | fresh-transition `HEAD`s sent, reported by each answer taken; equals `candidate_head_takes` by construction, so it is not an independent measurement | = takes | = takes | gate test, both widths |
| `candidate_head_takes` | fresh-transition answers taken | fresh transitions | fresh transitions | gate test, both widths |
| `pending_head_reads_issued` | pending-row body `HEAD`s sent, inline or ahead | = takes | ≥ takes: reservations discarded at shard end were sent | interleaved test: = takes at width 1, ≥ takes at width 8 |
| `pending_head_takes` | pending-row body `HEAD` answers taken | rows settled with a `HEAD` | same | width identity test, both widths |
| `pending_head_hinted_at_settle` | pending-row `HEAD` hints created when the merge settled a row that had no reservation (`Gc/CasGc.cpp:4561-4566`); inline takes are not counted | 0: `pending_hints` is null at width 1 (`Gc/CasGc.cpp:4575`) | ≤ 1 in the interleaved test | interleaved test, both widths |
| `reduce_wait_us` | diagnostic, not an A/B input: round-thread time waiting for answers from the executor (job answers, pending-row and spare-row `HEAD` takes, inline requests included) | the time of those requests, all inline | time blocked in takes | width identity test: exact at width 1 with a clock that advances per request; bounded by the requests' total at width 8 |
| `read_ahead_blobs` | unchanged, predates PR 3000: `touched_blobs.size() + referenced_blobs.size()` (`Gc/CasGc.cpp:4729`) | 0: the sets stay empty (`keep_read_ahead_sets`, `Gc/CasGc.cpp:4492`) | same sets; 0 in a suppressed round or with no `pending` or `standing` parent row | `gtest_cas_gc_intents.cpp:3431, 3446` at concurrency 4; adds concurrency 1, expecting 0 |

- **Removed:** `candidate_head_awaited`, `candidate_head_unhinted`, `candidate_head_discarded`, `candidate_head_wait_us`,
  `pending_head_awaited`, `pending_head_discarded`, `pending_head_wait_us`, `intent_creates_awaited`,
  `intent_create_wait_us`, `head_discard_wait_us`. They described the speculative candidate window or split one wait
  into parts the A/B does not use. All were added by PR 3000 and never released.
- **B is resolved by the cut:** `intent_create_wait_us` is gone, and `reduce_wait_us` has a defined width-1 value. The
  executor reads every wait through the `clock_ns` seam, inline runs included. `reduce_wait_us` explains a slow
  round; it is not compared across arms, because neither control arm has it.
- **Logical requests:** a store retry inside `Retry::standard()` is one logical `HEAD`.
- `CASGCReadAheadHit`, `Miss` and `Wasted` no longer count candidate `HEAD`s.

## Tests {#tests}

### The gate test (fails on `8a212b543b62`) {#gate-test}

`CASGCReadAhead.CandidateHeadsAreExactlyTheTakesOnALowTakeRatioShard`, in `src/Disks/tests/gtest_cas_gc_read_ahead.cpp`.

- **Shape:** one shard, 16 groups of one fresh blob followed by 64 stale blobs (`2 × kWindowAtEight`); a stale blob
  loses one edge and keeps one the baseline round folded. `mineStaleRunBlobs` (`:2628`) gains a grouped shape;
  `runStaleRun` (`:2740`) returns per-key `HEAD` counts from `CandidateHeadBackend` (`:2518`).
- **Run:** width 1 and width 8.
- **Oracle:** the `HEAD` calls `CandidateHeadBackend` records, counted per key. The gate does not read any GC key.
- **Assert, K = 0:** stale `HEAD`s = 0 and fresh `HEAD`s = 16 at both widths; per-key `HEAD` counts equal across
  widths; condemned rows, tokens and intents equal across widths.
- **Calibration, a separate assertion:** `candidate_head_reads_issued` equals the double's count of `HEAD`s on candidate
  keys, and `candidate_head_takes` = 16, at both widths. This checks the logical key once, so the soak gate can read it.
  It holds on `8a212b543b62` too, where `issued` counts accepted hints and inline requests and discarding does not
  subtract (`Gc/CasGcReadAhead.cpp:110-111, 150-155, 198-217`): 16 at width 1, where hints are off, and 512 at width
  8 (16 fresh + 496 stale). There two oracle assertions fail: stale `HEAD`s = 0 at width 8, and per-key `HEAD` counts
  equal across widths (0 stale at width 1, 496 at width 8). Calibration, fresh counts and decision equality pass.
- **Why K = 0:** no `HEAD` is sent for a blob the merge does not take. Any K > 0 would admit speculation again. The
  counts do not depend on scheduling: the fold sends exactly one job per take.
- **Red first:** the test uses only the backend double, the round API and keys that exist at `8a212b543b62`, and is
  run on that commit before the change. Expected there: 31 stale `HEAD`s per group, 496 in all, at width 8, because each take
  refills the 32-slot window and every discard waits for its request.

### Other tests {#other-tests}

- **Mixed fold with controlled completion** (`gtest_cas_blob_indegree.cpp`, extending the deferred test at
  `:1529-1596`): one shard interleaving fresh transitions of every [outcome](#outcomes), row creates, rows replaced by
  a new incarnation, carried rows, a nominated fresh transition with an absent body and one with a present body, and
  many edges behind the first unanswered job. The executor completes jobs in reverse order of start. Assert the run
  bytes; `still_retired` in run order; each row from its own answer; `ReplacedEntry::row` pointing at the replacing row;
  one adoption `HEAD` only for the nominated blob without a row; the trail per blob.
- **Capabilities:** the four combinations of [capabilities](#capabilities); rebuild sends no candidate `HEAD` and no
  intent write.
- **Failures:** pool refusal on the n-th job (`CannotAllocateThreadFaultInjector`, as
  `CreateThatCannotBeScheduledLeavesNoCreateBehind` does at `gtest_cas_gc_read_ahead.cpp:420-448`; the test asserts that
  this submission was the refused one), an inline job that throws, a pool job
  that throws, a fold that throws on a corrupt run row while jobs are outstanding and one worker is blocked on a
  barrier, and a replacement create for another incarnation that succeeds in a round that then fails (the next round
  decides the old incarnation's row again). Each: the round fails, no run of the failing shard, no commit, the blocked
  worker finishes before `Gc::fold` returns, and a following round recovers. Extend `src/Disks/tests/gtest_cas_gc_intents.cpp:1189-1229,
  2437-2492` to fresh-transition jobs.
- **Budget:** cap 1 with an absent fresh transition before a present one (the present one records `candidate(t)` and
  sends no `PUT`); mixed fresh transitions and candidate rows across two shards; a non-empty resume position; cap
  exhaustion and wrap-around over several rounds; a failed commit keeps the old resume position. Width 1 and 8 give the
  same rows.
- **Held bound:** a job held unanswered while more than `kHeldRunRecords` records follow: `held` stays at most
  `kHeldRunRecords + 1`, and at most `kHeldRunRecords` after each drain.
- **Width identity:** `FoldIsIdenticalAtConcurrencyOneAndEight` (`gtest_cas_gc_read_ahead.cpp:1000`) and
  `ReduceCondemnsTheSameBlobsWithTheSameHeadsAtConcurrencyOneAndEight` (`:1050`) stay, six rounds each. Their rounds
  create pending rows, so the pending-row look-ahead differs by width. `withoutTimes` (`:1016-1035`) keeps every
  intake exclusion, `_awaited` included, and for reduce also drops the width-dependent keys: `pending_head_reads_issued`,
  `pending_head_hinted_at_settle`, `read_ahead_blobs` and `reduce_wait_us`. The remaining reduce keys, among them
  `candidate_head_reads_issued`, `candidate_head_takes` and `pending_head_takes`, must be equal across widths;
  `pending_head_takes` > 0 in at least one round, as a positive control. The dropped keys are asserted per width and
  round: at width 1, `pending_head_reads_issued` = `pending_head_takes`, `pending_head_hinted_at_settle` = 0 and
  `read_ahead_blobs` = 0; at width 8, `pending_head_reads_issued` ≥ `pending_head_takes` and
  `pending_head_hinted_at_settle` ≤ `pending_head_takes`; `reduce_wait_us` as the metrics table says.
- **Trail:** in `gtest_cas_observability.cpp`, the per-blob event sequence of fresh transitions is the same at width 1
  and 8, with one `IndegZero` per take. A `HEAD` that throws and a `PUT` that throws each leave no trail event for the
  blob.
- **Width-1 request trace:** a fixture with a nominated absent fresh blob followed by a fresh blob, no create cap; the
  store's request journal at width 1 equals the one recorded on `8a212b543b62`. With cap 1 the same fixture differs only
  by the second blob's `PUT`, which is not sent; the test asserts that difference.
- **PR 3000's candidate tests** (`gtest_cas_gc_read_ahead.cpp:2831-2884`, `:2956-2975`) assert stale `HEAD`s = 0 instead
  of discard counts. The interleaved test, which has `pending` rows, asserts the width-dependent pending keys: at width
  1, `pending_head_hinted_at_settle` = 0 and `pending_head_reads_issued` = `pending_head_takes`; at width 8,
  `pending_head_hinted_at_settle` ≤ 1 and `pending_head_reads_issued` ≥ `pending_head_takes`.
- **Gates:** `CAS*` release and ASan + UBSan on the pushed tree.

## Measurement {#measurement}

Three runs per arm, workload and store.

### Arms {#arms}

| Arm | Commit | Carries the comparison |
|---|---|---|
| Treatment | the rework, on the same base as PR 3000 | all three below |
| Control A | PR 3000 at `8a212b543b62` | logical keys: `candidate_head_reads_issued`, `candidate_head_takes`, `pending_head_reads_issued` exist in both arms; plus server totals and time |
| Control B | the base without PR 3000, `c4d694a2e371` | server totals and time only: it lacks PR 3000's `fold_reduce` request keys |

Control B shows whether the rework still beats the code before PR 3000 on throughput (W3, W4). It does not enter the
gate, which is about candidate `HEAD`s per take.

**What carries each comparison:**
- **Logical requests (a):** the `fold_reduce` keys above, for the gate and the candidate `HEAD` A/B against control
  A. The gate test calibrated them against the store double.
- **Server totals (b), coarse:** the delta of `system.events` `DiskS3HeadObject` per condemned blob, over a GC-only
  window: GC stopped while the backlog loads, then rounds with no other load, as in the drain bench
  (`tmp/gc-bastille/REPORT.md`, section "Method"). It is process-wide and counts store retries; it is reported as one
  total per arm, never split by family or retry. W1, W3 and W4 only.
- **Time (c):** `fold_reduce` duration and blobs per second of round time; GC I/O pool occupancy from real-time stack
  samples (`global_profiler_real_time_period_ns`, as PR 3000's profiling did), not `LocalThreadActive`, which counts
  every local pool of the process.

### Acceptance gate, verbatim {#acceptance-gate}

From `tmp/intents/measure/phases/D052-VS-CAS-29.5.md`, section 4:

> local store check: S11 ci 300 s rounds, HEADs total/takes must stay under about 1.35 (September's figure).

"HEADs total" is `candidate_head_reads_issued`; "takes" is `candidate_head_takes`. The two are equal by construction in
the treatment, so their ratio is 1 whatever the store saw; the store's own `HEAD` count is the independent figure.

The gate is read from the logical keys of the soak's `fold_reduce` rows. It needs no GC-only window.

Not used: `blob_storage_log`, which has no `HEAD` event (`src/Interpreters/BlobStorageLog.h:19-28`); phase-row
`ProfileEvents`, which count the round thread only (`Gc/CasGcPhaseTimer.h:15-24`); intent `PUT` counts from the
server: one logical intent-create call per `Create` decision in every arm, whose physical `PUT`s may repeat
([outcomes](#outcomes)); only a create cap changes which rows get one ([budget](#budget)).

### Workloads {#workloads}

| Workload | What it shows | Prediction |
|---|---|---|
| W1, low take ratio: wide parts of 100 columns, `ALTER TABLE … UPDATE` of one column, GC folds the new parts, the measured round folds the old parts' removal. S3 and RustFS, width 48 | the waste this fixes | control A: candidate `HEAD`s near all candidates (≈ min(candidates, takes × 192)); treatment: = takes. `fold_reduce` not slower in treatment |
| W2, soak: ca-soak S11 ci, 300 s rounds (the gate's stand), and profile `main` on S3 | the gate and health under mixed load, by the logical keys and drain to zero only; not speed: identical soak stands made 2,970 and 580 inserts on S3 (`tmp/gc-bastille/REPORT.md`, section "Method") | treatment 1.00, which holds by construction and is checked by the unit test that counts `HEAD`s at the store double, not by this ratio (the soak files hold no `HEAD` count of GC alone); control A above 1 (September: 1.24-1.34) |
| W3, high take ratio: drain bench unique and mixed, S3 and GCS | throughput | see the measured result below |
| W4, skewed latency: drain bench unique and mixed on RustFS with `tc netem` on the store (20 ms delay, 10 % of packets 200 ms) | head-of-line blocking | see the measured result below |

Figures per run: candidate `HEAD`s / takes (treatment and control A), `DiskS3HeadObject` per condemned blob (W1, W3,
W4, all arms), `fold_reduce` seconds, blobs per second of round time, and GC I/O pool occupancy. `reduce_wait_us` is
recorded for treatment only, to explain a slow round.

**Head-of-line blocking, measured.** Answers are taken in send order, so a finished job behind a slow one keeps its slot
and pool threads idle. Window `width` (48) was measured against window `4 × width` (192) on a local store with added
latency, in blobs per second: unique drain 58.3 against 71.1, mixed drain 36.5 against 40.8; control A gave 63.4 and
38.4. The window is `create_window = max(1, GcReadAhead::window)`: `4 × width` above width 1 and 1 at width 1 (see
`GcReadAhead::window`), so the width-1 trace stays that of `8a212b543b62`. It adds no request and no pool thread, only
queued jobs and held records.

**Accept** when, for `create_window`:
- W1: candidate `HEAD`s / takes = 1.00; `DiskS3HeadObject` per condemned blob below control A; `fold_reduce` ≤ control A.
- W2: the gate holds, and treatment and control A drain to no blob and no intent.
- W3, W4: blobs per second at least 95 % of control A and of control B. (Two control runs on S3 differed by 2 %,
  `tmp/gc-bastille/REPORT.md`.)

If neither window passes W3 and W4, stop and report; do not tune further.

## Docs and PR text {#docs}

- `docs/en/operations/system-tables/cas_gc_log.md:95`: the `fold_reduce` keys per the [metrics table](#metrics), with
  the width-1 value of each (B); the removed keys are not mentioned.
- `docs/en/antalya/cas/architecture/garbage-collection.md:443-450, 477-485, 512-516`: candidate `HEAD`s are no longer
  read ahead; they run in the create job (the phase-10 text at 477-479 says the zero-transition `HEAD` is "read ahead
  when `cas_gc_io_concurrency` is above 1").
- `docs/en/antalya/cas/configuration.md:282`: the create slot of a fresh transition is charged when its `HEAD` is sent
  with a create admitted, and stays charged when the `HEAD` shows no body to condemn; the rotation bound and its
  conditions (fixed cohort, stable leader, unsuppressed committing rounds) per [budget](#budget).
- `configuration.md:109`: the covered requests list "zero-candidate HEADs" under read-ahead; say instead "the `HEAD` and
  intent create of a blob that lost its last reference". Its `cas-migrate-pool --concurrency` sentence is already
  right, as is `docs/en/antalya/cas/operations/migration.md:271`.
- PR body and changelog entry (D): name `cas-migrate-pool` in the default change (`Tools/CasMigratePool.cpp:152`
  falls back to the setting, so its default also becomes 48); replace "candidate `HEAD` slots are freed" with this
  design; drop the risk about dropped candidate hints; work the reduce queues becomes two hint windows plus `create_window` jobs;
  name the budget behavior change.

## Behavior changes {#behavior-changes}

- **Create budget, only with `cas_gc_round_intent_create_budget` set:** a slot is spent by an admitted fresh transition
  whose `HEAD` shows no body to condemn ([budget](#budget)). Also at width 1.
- **Trail timing:** `IndegZero` is emitted at take, after the job's `HEAD` and possibly its `PUT`; today it is emitted
  when the merge enters `head_blob`, before taking the result.
- **Order of adoption events and first examples** may differ at width N ([ordering](#ordering)).
- **Trail on a failed round:** today a failed `HEAD` leaves `IndegZero`, and a failed `PUT` leaves `IndegZero`,
  `GcRetireObserve` and `BlobRetire`, with `report.condemned` counted (`Gc/CasGc.cpp:2636-2674`). With the job, a failed
  job leaves no event and no take-time counter (`report.*`, `CASGCRetiredCondemned`) for its blob. Request counters of
  the store still count the requests it sent.
- **Read-ahead counters:** `CASGCReadAheadHit`, `Miss` and `Wasted` no longer count candidate `HEAD`s. The
  `fold_reduce` keys change per [metrics](#metrics); none of the removed keys was released.

## Limits {#limits}

- **Stop (C).** The reduce still polls no stop. The candidate discard wait is gone; takes still wait for their own jobs,
  at most `create_window` of them, and the shard end still waits for discarded pending-row and spare-row hints.
- **Other serial `HEAD`s stay:** `peek_head` for a touched key with a row, and the `adoptOrphan` `HEAD`, run inline on the
  round thread (`Gc/CasGc.cpp:2682-2685`).
- **Not covered:** the pending-row `HEAD` before a body delete and the spare-row `HEAD` keep their read-ahead.
- **Evidence:** the September figures, the S3 figures of PR 3000 and the cancellation result come from reports in this
  repository, not from the PR tree. The A/B above re-measures what the decision rests on.

## Owner decisions {#owner-decisions}

Decided 2026-12-08.

1. **`create_window` is `max(1, 4 × width)`**, the read-ahead window. Answers are taken in send order, so at window
   `width` a finished job behind a slow one idles pool threads. Measured on a local store with added latency, window 48
   gave 58.3 blobs/s on the unique drain and 36.5 on the mixed drain, window 192 gave 71.1 and 40.8, control A 63.4 and
   38.4. Decided 2026-12-09.
2. **The create budget is charged at send.** Absent, undecodable and rejected fresh transitions use budget, so a
   bounded round creates fewer intents, never more. It matters only when `cas_gc_round_intent_create_budget` is set.
3. **`IndegZero` is emitted when the answer is taken**, after the `HEAD`, in send order, only for decided blobs.
4. **Key names.** `work/antalya-26.8/cas-observability` (`eec0e755fb71`) publishes `candidate_head_reads_ahead`,
   `_reads_ahead_used`, `_reads_inline` and `_wait_microseconds`. Whichever of the two branches merges second adopts
   the other's names and adds the rows to `docs/superpowers/specs/2026-12-03-cas-observability-remap.tsv`.
5. **Run volume, trimmed.** This replaces "three runs per arm" in [measurement](#measurement). Treatment and control A
   get 2 runs per cell, with a third run when the two differ by more than 5 %. Control B gets 1 run per cell. Cloud runs
   past 30 need the owner's go-ahead.
