# CAS GC: fix each ref log's stopping point before a round folds it

Binding spec of the release slice. The rules, the hint seam, the tests, the cut order and the measurement below are the reviewed implementation contract (review of 2026-11-23). The full design it was cut from, with the safety argument and the later slices (per-life probe and LIST, removal of the global listing: backlog CAS-29.1), is `tmp/intents/frontier/SPEC-astra-r2.md`; its reviews are `tmp/intents/frontier/REVIEW-opus.md` and `REVIEW-opus-r2.md`. The proof it rests on is `2026-11-19-cas-gc-body-delete-zero-proof.md`.

Release candidate `528db6e88f4`. Paths relative to `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.
Scope as narrowed by the owner on 2026-11-23: no per-life LIST; the only hint source is the round's existing global
listing (`RefTableListing::logs` per catalog life, built before the catalog read `C`). Derived from `SPEC-astra-r2.md`
§2, §5 and §10 slice 1 and from `REVIEW-opus-r2.md`. Where a choice was open, the pick is marked **[pick]**.

**Goal.** A folding round fixes every life's stopping point with exact `GET`s sent after `C` and before the first
manifest read, then walks to those points. Writers that append later wait one round. The round deletes while writers
keep appending. The global `cas/ns/stream/` enumeration keeps all its roles: defer decision, witness / gap veto,
baseline guard, strict parsing, cleanup, diagnostics.

## 1. The hint seam (for CAS-29.1)

- `RefLifeHint`: the sorted `RefTxnId`s of one physical life's `_log` objects, possibly empty. No other fields.
- `hintFromListing(const RefTableListing &) -> RefLifeHint`: the only producer in this release. CAS-29.1 replaces it
  with a per-life producer (exact first probe, then a per-life LIST) and touches nothing else.
- `planRefStops(...)`: the planner. Takes the life, cursor, resolved first key and open transition, and a
  `const RefLifeHint &`; returns `RefStopPlan`. It never reads `RefTableListing`.
- `RefStopPlan`: per epoch reached, the last sequence observed present and, in the final epoch only, the stop
  observed absent; plus the hint ids, for read-ahead.
- The walk (`walkNamespace`) and read-ahead (`topUpLookahead`) read only `RefStopPlan`.
- Not part of the seam: `witnessAbove` keeps reading `s.target->listing`. That is the listing's veto role, unchanged in
  this release and decided separately in CAS-29.1 (spec §4).

## 2. Rules

Planner

1. `planRefStops` is a free function in `Gc/CasGc.cpp`, called from `Gc::fold` after the setup loop over `walk_targets` and before pass 1.
2. It runs for every intake with `s.expected` set or `s.resolve_start` true, including a life with a carried hold; it does not run for a life whose setup already ended its walk (no grounding, or a hold fired in setup) or that `gc_frontier_probe_budget` skipped.
3. A cold cursor is resolved by the existing `resolveStart` at the start of that life's planning, not in pass 1; a `Terminal` or `Hold` result ends planning with the existing outcome.
4. Every planner `GET` goes through the round's `GcReadAhead` (`hintRead`/`takeRead`, `ReadFamily::RefLog`); first keys of all lives may be hinted a window ahead; nothing else is hinted speculatively.
5. Every proof-making observation is an exact body `GET` answered `nullopt`; the planner never uses `HEAD`, never catches a read exception, and lets every error propagate.
6. The planner always `GET`s the resolved first key `F` first, whatever the hint says; a miss makes `F` the stop of `F`'s epoch and ends planning.
7. In each epoch the search starts at the greatest hint id in that epoch above the current known positive `lo` (else at `lo`), `GET`s it, then probes `lo + 1, lo + 2, lo + 4, …` to the first miss `hi`, then bisects strictly inside `(lo, hi)`; `hi` is only ever set from an observed miss, a saved miss is never re-read, and sequence arithmetic saturates at `UINT64_MAX`.
8. When `hi == lo + 1`, the planner decodes `lo`: ordinary makes `hi` the stop; terminal ends planning with no stop; a seal makes it `GET` the head the seal's body names and repeat rule 7 there; a decode failure ends planning with no stop (the walk mints the hold when it gets there).
9. The planner follows at most 64 seal crossings per life **[pick]**; past that it ends with no stop in the last epoch reached.
10. Planner bodies are retained by exact key under a 64 MiB aggregate cap **[pick]**; a body that does not fit, including one larger than the cap, is not retained and the walk re-reads it (counted); retention never fails a round.
11. A planner miss increments `intake_absent_probes` once; consuming a saved stop in the walk does not count again.

Walk

12. Pass 1 no longer issues first-walk hints (`topUpFirstWalkHints`); the planner already read or missed those keys.
13. Before any take or hint at `expected`, the walk checks the plan: if `expected` equals its epoch's stop, the walk ends there without a read and runs the existing absent path (`witnessAbove`, hold or `frontier_proven`, `ended_absent_at = stop`).
14. If `expected` lies in an epoch the plan did not reach, the walk ends unproven with a new reason `FrontierUnproven::DiscoveryIncomplete`, reads nothing, mints no hold and leaves no memo.
15. The walk takes a retained body when one exists for `expected`, else `reads.takeRead`; decode, chain-link validation and staging are unchanged.
16. An absence at `expected` at or below the last sequence the planner saw present in that epoch holds the life with `GapBelowWitness` and its own message ("probed present, read absent"); it never proves.
17. `topUpLookahead` hints only hint ids in `expected`'s epoch with `expected < id ≤` the last sequence the planner saw present there, skipping retained keys; no arithmetic fill, so a key written after the listing is taken inline and nothing at or past a seal or the stop is hinted.
18. `witnessAbove` and the rest of the global listing's roles are unchanged.
19. Passes 1 and 2, their order, the `round mod n` rotation and the `AfterNamespaceWalk` hook are unchanged.
20. `kRefIntakeBudgetMs` becomes 30 minutes **[pick: keep a cap]**; it still cuts only pass 2, and a cut life keeps its prefix and is unproven (`IntakeSliceCut`).

Visibility and test seam

21. One `INFO` line when planning ends: round, lives, quiet/hot counts, empty-hint lives, crossings followed, lives ended by the crossing limit, planner misses, retained bytes.
22. One rate-limited `INFO` progress line in pass 2 (at most one per 60 s, monotonic clock, pacing only): current life, applied id, its stop, logs applied, lives finished.
23. A new `RoundPointForTest::AfterDiscovery` fires once after the last planner read and before the first manifest read.

## 3. Code to change and code to leave alone

Change:
- `Gc/CasGc.h`: `kRefIntakeBudgetMs`; `FoldResult::FrontierUnproven::DiscoveryIncomplete` with its deficit counter and phase-row key; `RoundPointForTest::AfterDiscovery`.
- `Gc/CasGc.cpp`, `Gc::fold` intake section: `RefLifeHint`, `hintFromListing`, `RefStopPlan`, `planRefStops`; `NamespaceIntake` gains the plan; `resolveStart` call site; `topUpFirstWalkHints` leaves pass 1; `walkNamespace` (rules 13–16); `topUpLookahead` (rule 17); `finishNamespace` reason; `FrontierDeficit::count` and `total`; the two log lines.

Do not touch: `enumerateRefPrefix`, `listRefPrefix`, `RefScanSummary`, `RefPlan`, `shouldDeferRound`, `witnessAbove`,
the baseline guard, `readCheckpointWitnesses`, `chooseRecoveryGrounding`, `resolveRefCursorSuccessor` (body),
`cleanupRefObjects`, `planRefCleanup`, parent validation, the reduce, `Gc/CasIntentRules.cpp`,
`Gc/CasBlobInDegree.cpp`, `Gc/CasOrphanManifestSweep.*`, `GcReadAhead`, `Backend/*`, the `gc/state` codec, writer
code, anything under `src/IO`.

## 4. Tests (priority order, eight)

Directory `src/Disks/tests/`. "Guard" means the test passes on `528db6e88f4` and catches an error in the new path.
Thrown-code assertions use `expectThrowsCode` with the real code (`NETWORK_ERROR`); no `EXPECT_ANY_THROW`, no
`LOGICAL_ERROR`. "Hidden" means hidden from the global listing by `HintHoleBackendOn<CountingBackend>`
(`gtest_cas_list_liar_end_to_end.cpp`).

1. **A bucket-level 404 is not an end.** Life `L` has a new record `F` that adds an owner of a confirmed `pending(t)`;
   the backend throws `S3Exception(NO_SUCH_BUCKET)` on `GET F` for one round. Assert: that round throws
   `NETWORK_ERROR`, sends zero deletes, keeps the cursor; the next round folds `F`; `t` survives. Plus `ObjectStorageBackend`
   (native) over `ThrowingS3ObjectStorage`: `read` throws on `NO_SUCH_BUCKET`, returns `nullopt` on `NO_SUCH_KEY`.
   Guard for rule 5. Seam: `CountingBackend` override under `USE_AWS_S3`; fake retry clock as in
   `CASRequests.AMissingBucketOnAReadIsReissuedToTheDeadline`; `ThrowingS3ObjectStorage` from `gtest_cas_sentinel_probe.cpp`.
2. **A positive that later vanishes holds.** Records `{1,4..6}` exist before the round, `{1,5}` and `{1,6}` hidden,
   `{1,6}` owns `t`; `{1,5}` removed at `AfterDiscovery`. Assert: hold `GapBelowWitness` at `{1,5}`, cursor `{1,4}`,
   `suppress_destructive`, zero deletes. Rule 16. **Fails on the current code** with the removal at `AfterCatalogRead`:
   the walk proves `{1,5}` and `{1,6}` is never counted.
3. **A saved absence lives one attempt.** Round 1: `F` missed by the planner; the `AfterDiscovery` hook writes `F` (owner
   of `t`) and throws `NETWORK_ERROR`. Round 2 must `GET F`, fold it, keep `t`. Also: after a clean round the memo
   successor is `GET`-ed again. Guard against a saved miss cached across attempts.
4. **A seal redirects.** Cursor `{1,2}`; `{1,3}` seals to epoch 5; `{5,1}` (backlink `{1,3}`) owns `t`; `{5,2}`
   ordinary; epoch 5 hidden. Assert: zero `GET`s of `{1,4}`, cursor `{5,2}`, proven, `t` survives. Variant: `{5,1}`
   absent, proven with `absent_probes == 1`. Guard for rules 8 and 14.
5. **Leader loss between discovery and replay.** At `AfterDiscovery`, leader B takes the lease, folds, adopts and
   cleans logs at or below its cursor; leader A resumes. Assert: A sends no body delete, A's adoption is refused, B's
   state is unchanged by A, fsck reports zero dangling. Guard. Seam: the two-leader pattern in
   `CASCatalogLifecycleReconciler.ALeaderDeposedBetweenTwoCancelsSendsNoSecond`.
6. **A no-bytes copy between two lives' probes, both orders.** Hook the `GET` of the second life's first key: copy
   without bytes into the first life, drop the source in the second. Assert: no body delete while a part names it,
   reclaim after the last drop, zero dangling. Guard; restores what the `CASInterleaveMatrix` `AfterNamespaceWalk`
   cells no longer cover. Seam: a `CountingBackend` subclass with a one-shot hook before serving a `GET`.
7. **The round deletes while writers append past the stops and past 60 s.** Confirmed `pending(t)`, a live sentinel,
   two hot lives above one read window; every served `GET` of a hot life's log appends one record to that life and
   advances the clock 10 s. Assert: `frontier_proven == frontier_namespaces`, `t` deleted, sentinel readable, adopted
   cursors equal the stops minus one, appended records not folded, no `GET` of a stop during the walk. **Fails on the
   current code.** Seam: a `SteppingClock`-style backend (`gtest_cas_gc_bounded_walk.cpp`).
8. **Empty and stale hints.** (a) A life with 300 new records, all hidden (empty `RefLifeHint`). Assert: all 300
   applied, proven, and zero read-ahead hints for that life (`RefLog` `reads_issued` equals takes, journal shows no
   speculative `GET`). (b) The top 200 records hidden (hint 200 behind); the slot of the first doubling miss is written
   right after that miss. Assert: the stop is the observed miss, the late record is not folded, planner misses at most
   `2·⌈log2(201)⌉ + 2`. Rules 7 and 17; the owner-required empty-hint test.

Existing tests to rewrite: `CASGCBoundedWalk.PassOneIsNeverCutAndPassTwoRotatesByRound`,
`CASGcRoundPoint.BetweenNamespacesInPassOneFiresBetweenTheTwoWalks`,
`CASGcRoundPoint.BetweenNamespacesInPassTwoFiresInBothOrders` (retarget their marks to manifest reads or
`AfterDiscovery`). Run and re-read: the rest of the table in the review, 3(iii).

## 5. Cut order if the day runs out

Cut first, in order:
1. The progress line (rule 22); keep the planning line.
2. Test 8(b); parallel first-key hints (rule 4 becomes sequential takes).
3. Bisection: the first doubling miss becomes the stop (still an observed miss). Saves about `log2 d` 404s per stale
   life; costs up to about twice the hot work when writers fill the gap.
4. Seal following in the planner: plan only the first epoch; a crossing ends the life with `DiscoveryIncomplete`
   (fail-closed: one suppressed round per remount in range, prefix kept).

Never cut: rules 2, 5, 6, 10, 11, 13–18, 20; tests 1, 2, 5, 7, 8(a). Never remove the stop without the 30-min bound.

## 6. The one measurement

On the 80 ms delayed stand, same seed for control (`528db6e88f4`) and candidate: about 2,000 unapplied records of the
measured mix, a confirmed untouched `pending(t)`, an admitting delete budget, a live sentinel. Writers start before
`C`, sustain more than 18 logs/s and run through the delete.

Expect on the candidate: the planning line on the first measured round; intake complete in roughly 2–3 minutes with
`frontier_proven == frontier_namespaces`; `t` deleted; fsck zero dangling. The control stays suppressed. Refuted if
any adopted cursor passes its logged stop, a fault-free candidate round is suppressed, `t` survives with a matching
token, or the sentinel is unreadable. A round with an injected fault is inconclusive for progress.
