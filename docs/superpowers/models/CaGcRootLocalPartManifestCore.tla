-------------------- MODULE CaGcRootLocalPartManifestCore --------------------
(* Root-local part-manifest GC core — spec: 2026-06-26-cas-gc-streaming-sharded-redesign-design.md.
   Branch of CaIncarnationCore.tla: blobs keep incarnation tokens + exact-token delete + fence/recheck;
   trees are REPLACED by unique single-owner ManifestIds with owner transitions and blob-only in-degree.
   Sabotage* flags each break exactly one load-bearing rule and MUST yield a counterexample. *)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
    Namespaces, Writers, Leaders, Blobs, ManifestInstances, Refs, Builds, Paths,
    BuildPrefixes,                                    \* sweep-eligibility grouping (writer_instance_id/build_sequence locator)
    MaxToken, MaxRound, MaxLog,
    EnablePrecommit, EnableMissingBody, EnableOrphanSweep, EnableMutablePayload,
    \* one per negative control (Task 8-10); all FALSE in positive stages:
    SabotageReuseManifestId, SabotageTwoOwners, SabotageSplitPromote,
    SabotageMissingBodyActivated, SabotageCommitSkipBlobReval, SabotagePrecommitlessProtect,
    SabotageNoOrphanSweep, SabotageWholesalePrefixDelete, SabotageFrozenSeqAuthority,
    SabotageMissingCommittedEmpty, SabotageDeleteBodyBeforeDecrements, SabotageCutOverclaim,
    SabotageRoundVisibilityEarly, SabotageNoFence, SabotageTrimUnincorporated,
    SabotageUncondDelete, SabotageReusedTag, SabotageBareNonce, SabotageKeyByRefNotId,
    SabotageAcceptNamespaceMismatch, SabotageAcceptRefMismatch,
    SabotageMutableAsReachability, SabotagePromoteAfterMissingBody,
    SabotageAdvancePastMissingBodyPrecommit,
    \* ---- Phase 2: token-diff discovery (rev.15 token split) — RETIRED, no active config sets EnableTokenDiff = TRUE ----
    EnableTokenDiff,            \* TRUE -> discover MAY skip an unchanged shard's body read
    TokenObservable,            \* TRUE -> LIST surfaces a per-shard token (supportsListTokens); FALSE -> always read
    SabotageSkipChangedShard,   \* skip a shard whose listed root token actually advanced past the folded token (must dangle)
    SabotageSkipParksDeadPrecommit,  \* TRUE = discover still SKIPs a token-stable shard even when it holds a live precommit the watermark has proven dead (the shipped bug); the reclaim never runs and the manifest orphans
    \* ---- Phase 3: lazy trim ----
    EnableLazyTrim,             \* TRUE -> lazy-trim arm enabled (trim work may lag; fence stays all-shard fresh)
    SabotageLazyFenceUnsafe,    \* reuse a stale fence position for a shard that got a publish between discovery and recheck (must dangle)
    \* ---- Phase 4: target-sharded reducers (R2) ----
    Shards,                          \* the set of target blob shards; gc_shards>1 lets two leaders reduce DISJOINT shards concurrently
    EnableSharding,                  \* TRUE -> the sharded scatter/reduce/coord path; FALSE -> the existing single-shard fold path (new vars stay inert)
    SabotageReducerOwnsFence,        \* a target reducer writes an independent per-shard fence instead of the single coordinator's global fence (cross-shard publish races past -> INV_NO_DANGLE)
    SabotageCrossShardDisplacement,  \* the scatter drops the displaced old-binding -1 deltas (infers the old target from the new ref alone) -> cross-shard last-op-wins leak (INV_NO_LOSS)
    \* ---- Phase 5: retire-token optimization ----
    EnableRetireTokenSource,         \* TRUE -> retire sources the RetiredEntry.token from the token observed+sealed at fold time (storedTok), dropping the per-candidate backend.head read; FALSE -> the existing tokOf[b] head read (storedTok stays inert)
    SabotageStaleTokenOverDelete,    \* the destructive Land guard ALSO fires when d.t = storedTok[d.h] (a stale stored token), modeling an over-delete that matches a RE-INCARNATED object -> INV_NO_RETURN
    \* ---- attempt-scoping (a non-adopted GC attempt's artifact is never reader-visible) ----
    EnableAttemptScoping,                 \* TRUE = the fix: only the adopted attempt is reader-visible
    SabotageDeposedLeaderWritesFinalGen,  \* TRUE = a deposed leader makes a non-adopted attempt viewable (the bug)
    MaxAttempt,                           \* bound on the attempt counter (TLC finiteness)
    \* ---- catalog rows + split orphan sweep (CAS-36: rowless-namespace nomination) ----
    EnableCatalogRows,          \* TRUE = namespaces have a catalog row the writer creates (`CasRefLedger::namespaceLife`),
                                \*        the orphan sweep is the split code pipeline (`planManifestCursorPage` + post-CAS delete),
                                \*        and the lease floor is a build-ended fact (`WEndBuild`). FALSE = every legacy row, unchanged.
    EnableNsRemoval,            \* TRUE = an emptied namespace's row can be removed (`dropNamespace`), so a later write rebirths it
    MaxLife,                    \* bound on namespace lives (TLC finiteness)
    FixStageAfterBirth,         \* (A)   `stageManifest` requires the namespace row (call `namespaceLife` before staging)
    FixPinLife,                 \* (A)   precommit/promote/publish require the life the body was staged under (no silent rebirth)
    FixFloorAll,                \* (A')  the mount-lease floor is applied to every listed key, catalog row or not
    FixFloorBeforeCatalog,      \* (A'') the floor is read BEFORE the catalog cut, not after it
    FixIfMatch,                 \* (C)   the post-CAS delete is conditional on the token recorded at the body GET
    \* ---- mount epochs, fence-out and late admitted requests (CAS-36 residual); inert unless EnableFenceEpochs ----
    EnableFenceEpochs,          \* TRUE = writer requests run inside an admitted operation of a mount epoch;
                                \*        GC may fence the epoch and the operation may keep issuing requests
    GcFencedEligible,           \* TRUE = the floor reports every build of a `gc_fenced` epoch as retired (proposed,
                                \*        AC #6). FALSE = base `prefixEligibleUnder`, which ignores the flag
    EnableRemount,              \* TRUE = a superseding remount (`claimMountAwaitingExpiry`, writer_epoch + 1)
    AdmissionBound,             \* TRUE = an operation admitted before the fence ends before GC acts on the fence;
                                \* FALSE = its requests may land at any later time
    MaxEpoch,                   \* bound on mount epochs (TLC finiteness)
    \* ---- PR #2528 sweep shape (https://github.com/Altinity/ClickHouse/pull/2528) ----
    FixRecheckAfterFloor,       \* order LIST, cut C, floor, owner view, then re-read the catalog (C') for
                                \* candidates rowless at C; retain one whose row appeared in C'
    ViewByCutLife,              \* the owner view reads the namespace life named by cut C
                                \* (`NamespaceLifeId::fromCatalogEntry`), not every live owner
    PromoteSkipsOwnBodyReread,  \* `PartWriteTxn::promote` trusts its own `staged_manifests` record and does
                                \* not re-read the body (PR #2528); blob dependencies are still checked
    RecheckLifeChange,          \* candidate fix on top of FixRecheckAfterFloor: C' is applied to every candidate,
                                \* and one whose namespace life differs between C and C' is retained
    \* ---- CAS-358 stage 2: the owner view is the writer's checkpoint-named snapshot ----
    SnapshotView,               \* TRUE = `GSwView` decides from the snapshot position `snapPos` (spec §4.1 rules 3-5)
                                \* instead of the live owner set; FALSE = the owner view as today
    SabotageSnapCursorTerm,     \* drop rule 5 (`cursor >= snapPos`): a removal in (cursor, snapPos] is unprotected
    SabotageSnapEpochTerm,      \* drop rule 4 (`mEpoch < epochOf(snapPos)`): a build granted after the snapshot in
                                \* the snapshot's epoch is unprotected
    SabotageSnapMissingAsEmpty, \* a namespace with no snapshot is treated as an empty owner set instead of retained
    SabotageGrantCrossEpoch,    \* a precommit grant may name a manifest of an older epoch than the admitted
                                \* operation's (the writer gap CAS-391 closes)
    SabotageSweepUnfoldedRemoval \* the live owner view drops the tail-removal protection (`tail_removal_targets`):
                                \* a removed body whose -1 is unfolded is nominated (CAS-310)

\* A ManifestId is (namespace, manifest_instance_id). manifest_instance_id is drawn from
\* ManifestInstances and is NEVER reused once visible (NoManifestIdReuse). Two namespaces may
\* hold the same instance id; they are DIFFERENT ManifestIds (the SabotageKeyByRefNotId hazard).
ManifestIds == Namespaces \X ManifestInstances
\* ---- abstraction note: two identities ----
\* The model's SAFETY identity is ManifestSafetyId = (namespace, manifest_instance_id) = the
\* ManifestIds tuple above; it is what owner/blobEdges/cleanup key on and what every safety
\* invariant ranges over. The PROTOCOL identity (on the wire) is ManifestId = (root_namespace,
\* ManifestRef); writer_instance_id / build_sequence are a LOCATOR + sweep-eligibility grouping,
\* modeled here as mPrefix \in [ManifestIds -> BuildPrefixes] with per-prefix sweepEligible. The
\* model collapses the protocol ManifestId onto ManifestSafetyId (single visible binding per id),
\* so "ManifestId" below names the safety identity unless the prose says protocol identity.
ManifestSafetyId == ManifestIds   \* alias: the safety identity the invariants range over
Toks == 1..MaxToken
None == "none"
NoBlob == "noblob"   \* per-path sentinel: that path has no blob entry (inline / absent)
\* Source edges are keyed by (ManifestId, path), NOT by a SUBSET Blobs. A manifest referencing the
\* same blob at two paths therefore contributes in-degree 2 — multiplicity that SUBSET Blobs cannot
\* express and that controls #18 (KeyByRefNotId), #21 (MutableAsReachability), and
\* MutablePayloadNotReachability require. mEntries[m] and mActiveEdges[m] are [Paths -> Blobs \cup {NoBlob}].
BlobsOf(g) == { g[p] : p \in {q \in Paths : g[q] \in Blobs} }   \* set of blobs a per-path map references

VARIABLES
    present, tokOf, nextTok, deadTok,         \* blob objects (as in CaIncarnationCore)
    mBody, mEntries, mRef, mNs,               \* manifest body: present?, PER-PATH blob refs [Paths->Blobs∪{NoBlob}], self-ref, self-ns
    owner, mActiveEdges,                       \* structural owner; per-path edges actually emitted at activation [Paths->Blobs∪{NoBlob}]
    journal,                                   \* [Namespaces -> Seq(OwnerTransition)]
    blobIndeg, blobEdges, everEdged,           \* folded blob in-degree; blobEdges ⊆ ManifestIds×Paths (folded active source edges); journal-known
    foldSeal,                                  \* per-(ns,shard) FOLD coverage: classification/folded_token/folded_cursor (SabotageCutOverclaim defense lives here)
    completionSeal,                            \* per-round COMPLETION fence: fence positions, recheck, delete outcomes, trim, adoptable
    gcRound, gcPhase, roundOf, fencePos, cursor, trimBase, fenceVersion,
    retired, inflight, wView,                  \* GC pipeline (carried from core)
    mfCleanup, mfDeleted, mPrefix, sweepEligible,  \* part-manifest cleanup work; deleted-bodies set; per-manifest build-prefix; per-prefix orphan-sweep eligibility
    extraShared,                                   \* #2: ManifestIds carrying a SECOND shared committed owner (SabotageTwoOwners only)
    \* ---- Phase 2: token-diff discovery (rev.15 token split) ----
    listedTok,   \* [Namespaces -> 0..MaxToken] live root-shard token discovery observes from LIST; any owner transition advances it (discovery MAY set it)
    foldedTok,   \* [Namespaces -> 0..MaxToken] persisted ShardCoverage.folded_token; advanced ONLY by the fold-seal write, NEVER by discovery
    \* ---- Phase 3: lazy trim ----
    foldTok,     \* [Namespaces -> 0..MaxToken] abstract persisted folded token a fence was recorded against; bumped by every writer publish so shardUnchanged tracks publishes
    prevFencePos,\* [Namespaces -> 0..MaxLog] the parent generation's fence position; SabotageLazyFenceUnsafe copies this stale value instead of advancing the fence
    \* ---- Phase 4: target-sharded reducers (R2) ----
    shardIndeg,  \* [Shards -> [Blobs -> 0..??]] per-target-shard folded blob in-degree; written ONLY by the EnableSharding scatter/reduce path; inert (all 0) when EnableSharding=FALSE
    coordFence,  \* 0..MaxLog the SINGLE global fence position the ONE coordinator advances over the whole fence universe; a per-shard reducer NEVER writes it (SabotageReducerOwnsFence breaks that)
    reducerOwner,\* [Shards -> Leaders] which leader owns (folds/reduces) each target shard; DisjointShardOwnership; lets two leaders reduce DISJOINT shards concurrently while ONE coordinator owns the fence/seal
    \* ---- Phase 5: retire-token optimization ----
    storedTok,   \* [Blobs -> 0..MaxToken] the token OBSERVED at fold time when a +1 blob-edge was sealed into the generation; retire sources RetiredEntry.token from HERE instead of a per-candidate backend.head read. Written ONLY by the EnableRetireTokenSource-gated seal branch; inert (all 0) when EnableRetireTokenSource=FALSE
    \* ---- attempt-scoping: self-contained bookkeeping; touches none of the existing vars (provably inert when off) ----
    attemptSeq,    \* global monotone attempt counter; each minted attempt id is attemptSeq'
    adopted,       \* [0..MaxRound -> 0..MaxAttempt] the adopted attempt id per round (0 = none)
    sealAt,        \* [0..MaxRound -> SUBSET (1..MaxAttempt)] minted attempts that wrote artifacts for the round
    retiredAt,     \* [0..MaxRound -> SUBSET (1..MaxAttempt)] minted attempts that wrote a retired set
    attViewable,   \* [0..MaxRound -> SUBSET (1..MaxAttempt)] attempts a decision path may consult
    \* ---- catalog rows + split orphan sweep (CAS-36); all constant unless EnableCatalogRows ----
    nsRow,         \* [Namespaces -> BOOLEAN] the namespace has a catalog row (`CasRefCatalog`)
    nsLife,        \* [Namespaces -> 0..MaxLife] the current life (incarnation) counter; bumped by each birth
    stagedLife,    \* [ManifestIds -> 0..MaxLife] nsLife at the moment the body was staged (0 = rowless)
    mTok,          \* [ManifestIds -> 0..1] incarnation of the manifest body object (write-once key: at most one)
    swStep,        \* 0..6 how many steps of the current sweep page are done (order: SweepOrder)
    swListed,      \* manifest bodies the page's LIST returned
    swRowless,     \* namespaces with no row in the page's catalog cut
    swFloor,       \* build prefixes the page's mount-lease floor read says are ended
    swOwned,       \* the owner view (`activeManifestKeys`) read for catalog-named namespaces
    swNom,         \* nominated manifests awaiting the post-`gc/state`-CAS delete
    swTok,         \* [ManifestIds -> 0..1] token recorded at the nomination's body GET
    swRowlessGone, \* manifests the sweep deleted while their namespace was rowless in the cut (witness only)
    \* ---- mount epochs + admitted operations (inert unless EnableFenceEpochs) ----
    mountEpoch,    \* 1..MaxEpoch the writer_epoch of the current mount lease
    fencedEp,      \* SUBSET 1..MaxEpoch epochs GC fenced out (`gc_fenced = true`)
    opEp,          \* 0..MaxEpoch the epoch the writer's in-flight operation was admitted under (0 = none)
    mEpoch,        \* [ManifestIds -> 0..MaxEpoch] writer_epoch baked into the manifest key at staging
    swFloorEp,     \* the writer_epoch the page's floor read returned
    swFenced,      \* the fenced epochs the page's floor read returned
    \* ---- PR #2528 sweep shape ----
    ownLife,       \* [ManifestIds -> 0..MaxLife] the namespace life whose journal holds m's owner transition
    swCutLife,     \* [Namespaces -> 0..MaxLife] the life each namespace had in cut C (0 = rowless)
    swRecheck,     \* [Namespaces -> 0..MaxLife] the life each namespace had in the post-floor re-read C' (0 = rowless)
    \* ---- CAS-358 stage 2 ----
    snapPos,       \* [Namespaces -> 0..MaxLog] the writer's checkpoint-named snapshot position (0 = none)
    swSnapGone     \* manifests the snapshot view's sweep deleted under a catalog row (witness only)

\* SrcEdges(m): the active source edges currently emitted by m's activation map. Derived operator,
\* NOT a constant, so it follows mActiveEdges as the fold mutates it.
SrcEdges(m) == { <<m, p>> : p \in {q \in Paths : mActiveEdges[m][q] \in Blobs} }
\* A RootOwnerEvent (journal record) names an OLD manifest binding and a NEW one for one ref. To keep
\* the journal UNIFORMLY TYPED for TLC fingerprinting (string-vs-tuple equality is rejected), the
\* old/new bindings are SUBSETs of ManifestIds: {} = no binding, a singleton = that ManifestId.
\* Owner-move dispatch (rev.15) compares the two: SAME ManifestId on both sides => pure owner
\* move (precommit->committed), NO blob deltas, NO mfCleanup. Different ids => a removal of old
\* (-1 + mfCleanup) and/or an activation of new (+1). Helper predicates over a journal record e:
Bind(m) == {m}                 \* a binding to manifest m
NoBind  == {}                  \* no binding
TheM(s) == CHOOSE m \in s : TRUE   \* extract the single ManifestId from a singleton binding
OwnerMoveSameManifest(e) == e.old # {} /\ e.old = e.new
IsRemoval(e)             == e.old # {} /\ e.old # e.new
IsActivation(e)          == e.new # {} /\ e.old # e.new

origVars == << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, mActiveEdges,
           journal, blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound, gcPhase,
           roundOf, fencePos, cursor, trimBase, fenceVersion, retired, inflight, wView,
           mfCleanup, mfDeleted, mPrefix, sweepEligible, extraShared, listedTok, foldedTok,
           foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
attemptVars == << attemptSeq, adopted, sealAt, retiredAt, attViewable >>
epVars == << mountEpoch, fencedEp, opEp, mEpoch, swFloorEp, swFenced >>
\* A flat tuple literal: TLC cannot evaluate `UNCHANGED` over a `\o`-composed tuple.
catVars == << nsRow, nsLife, stagedLife, mTok, swStep, swListed, swRowless, swFloor, swOwned, swNom, swTok,
               swRowlessGone, mountEpoch, fencedEp, opEp, mEpoch, swFloorEp, swFenced >>
prVars == << ownLife, swCutLife, swRecheck, snapPos, swSnapGone >>
vars == origVars \o attemptVars \o catVars \o prVars

\* ---- helpers (filled across tasks) ----
NoOp == UNCHANGED vars

\* The attempt-scoping layer is live iff either of its two flags is set; otherwise it is provably inert.
AttemptActive == EnableAttemptScoping \/ SabotageDeposedLeaderWritesFinalGen

\* Phase 3 (lazy trim): a shard is UNCHANGED since the fence's recorded folded token iff its abstract
\* persisted folded token has not moved. A writer publish bumps foldTok[n], so a publish between fence
\* discovery and recheck makes ~shardUnchanged(n) true — which is exactly the precondition the unsafe
\* lazy-fence reuse (SabotageLazyFenceUnsafe) must NOT ignore.
shardUnchanged(n) == foldTok'[n] = foldTok[n]
\* A publish in namespace n advances the abstract folded token (capped at MaxToken for TypeOK).
\* foldTok exists ONLY to let SabotageLazyFenceUnsafe express "a shard got a publish since the fence",
\* so the bump is gated on that flag: in every non-sabotage stage foldTok stays constant 0 (no state-space
\* cost, and the pre-Phase-3 stages remain byte-for-byte the same reachable space).
BumpFoldTok(n) == foldTok' = IF SabotageLazyFenceUnsafe
                             THEN [foldTok EXCEPT ![n] = IF foldTok[n] < MaxToken THEN foldTok[n] + 1 ELSE foldTok[n]]
                             ELSE foldTok

\* Phase 2 (rev.15 token split): an owner transition in namespace n advances the LIST-observable live
\* root-shard token (capped at MaxToken so TypeOK holds). Only the fold-seal write (GDiscoverRead) ever
\* advances foldedTok. When EnableTokenDiff is FALSE the token machinery is inert (listedTok stays at its
\* zero init), so every pre-Phase-2 stage is unaffected and its state space is unchanged.
BumpListed(n) == listedTok' = IF EnableTokenDiff
                              THEN [listedTok EXCEPT ![n] = IF listedTok[n] < MaxToken THEN listedTok[n] + 1 ELSE listedTok[n]]
                              ELSE listedTok

\* A blob token stops being current when displaced or deleted (INV_NO_RETURN oracle).
CondemnedTok(b, t) == t \in deadTok[b]

\* RefMatchesBody / ManifestNamespaceMatches: the body self-describes its ref + ns; a sabotage may
\* publish a manifest whose body disagrees. BodyValid is the TRUE predicate (the structural invariants
\* use it). BodyAccepted is what the gate/fold USE to decide acceptance: the honest path equals
\* BodyValid, but SabotageAcceptRefMismatch / SabotageAcceptNamespaceMismatch make the gate ACCEPT a
\* mismatched body (the unsafe "accept it" of controls #19/#20), so a committed binding becomes visible
\* over a body that names the wrong ref/ns.
BodyValid(m)    == mRef[m] = m /\ mNs[m] = m[1]
BodyAccepted(m) == \/ BodyValid(m)
                   \/ (SabotageAcceptRefMismatch /\ mNs[m] = m[1])        \* accept ref mismatch (ns still ok)
                   \/ (SabotageAcceptNamespaceMismatch /\ mRef[m] = m)    \* accept ns mismatch (ref still ok)

\* ---- catalog-row gates (CAS-36). Each is TRUE when EnableCatalogRows = FALSE, so legacy rows are unchanged. ----
\* The build that owns prefix p is still active: the lease floor has not passed it. Once `WEndBuild(p)`
\* has run, no writer request of that build is issued again (the floor is the writer's promise of that).
BuildActive(m) == ~EnableCatalogRows \/ ~sweepEligible[mPrefix[m]]
\* An owner transition into m's namespace needs its row: `precommitAdd`/`promote` append through
\* `CasRefLedger::acquireMutableRefTableRuntime` -> `namespaceLife`, which births the row first (`WCreateNamespace`).
\* FixPinLife additionally refuses a life other than the one the body was staged under.
RowGate(m) == ~EnableCatalogRows
              \/ ( nsRow[m[1]] /\ (FixPinLife => nsLife[m[1]] = stagedLife[m]) )

\* ---- mount epochs + admitted operations (inert unless EnableFenceEpochs) ----
\* The mount lease of epoch e admits new work: it is the current epoch and GC has not fenced it out.
\* Code: `CasRequests::admit` -> `Fence::admit` against the mount incarnation.
LeaseLive(e) == e = mountEpoch /\ e \notin fencedEp
\* A writer request belongs to the in-flight operation that was admitted under m's epoch. The request
\* itself is not re-admitted against the store's fence: once admitted, the operation's requests may keep
\* landing after GC fenced or superseded its epoch. This replaces the `BuildActive` promise for that case.
\* Code: the precommit closure in `PartWriteTxn::precommitAdd` refuses a build whose epoch is not the live
\* writer epoch (equality, retry later); `CasRefLedger::flushRefBatch` asserts the one-sided form.
OpIssue(m) == ~EnableFenceEpochs \/ (opEp # 0 /\ mEpoch[m] = opEp)
OpIssueAny == ~EnableFenceEpochs \/ opEp # 0
\* What the floor (`prefixEligibleUnder` over the mount lease) reports for an epoch other than the lease's
\* own: an older writer_epoch is retired; a `gc_fenced` epoch is retired only under GcFencedEligible.
FloorRetiresEpoch(e, leaseEp, fenced) == e < leaseEp \/ (GcFencedEligible /\ e \in fenced)

\* WStageManifest: write a part-manifest body BEFORE any owner transition (the pre-precommit object).
\* Code: `PartWriteTxn::stageManifest` (one `stagingPutIfAbsent`). It does not resolve the namespace life:
\* on `CachedPartFolderAccess::prepareEntries` and `ContentAddressedTransaction::publishStaging` the row is
\* born only later, inside `precommitAdd`. FixStageAfterBirth (A) requires the row before the PUT.
\* everEdged tracks ManifestIds (ns, instance) that have ever been bound to a body lineage;
\* NoManifestIdReuse forbids re-binding a visible ManifestId to a new body. Note it keys by the FULL
\* ManifestId, NOT the bare instance id: two namespaces may legitimately hold the same instance id as
\* DIFFERENT ManifestIds (the #18 KeyByRefNotId hazard). SabotageReuseManifestId drops the freshness
\* guard. SabotageAcceptRefMismatch / SabotageAcceptNamespaceMismatch write a mismatched body.
WStageManifest(m, f) ==
    /\ owner[m] = None /\ ~mBody[m]
    /\ BuildActive(m) /\ OpIssueAny
    /\ (EnableCatalogRows /\ FixStageAfterBirth) => nsRow[m[1]]
    /\ (m \notin everEdged \/ SabotageReuseManifestId)   \* fresh ManifestId (never-reused) unless sabotaged
    /\ mBody' = [mBody EXCEPT ![m] = TRUE]
    /\ mEntries' = [mEntries EXCEPT ![m] = f]
    /\ mRef' = [mRef EXCEPT ![m] = IF SabotageAcceptRefMismatch THEN (CHOOSE x \in ManifestIds : x # m) ELSE m]
    /\ mNs' = [mNs EXCEPT ![m] = IF SabotageAcceptNamespaceMismatch THEN (CHOOSE n \in Namespaces : n # m[1]) ELSE m[1]]
    /\ everEdged' = everEdged \cup {m}
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, owner, mActiveEdges, journal, blobIndeg,
                    blobEdges, foldSeal, completionSeal, gcRound, gcPhase, roundOf, fencePos,
                    cursor, trimBase, fenceVersion, retired, inflight, wView, mfCleanup,
                    mfDeleted, mPrefix, sweepEligible, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ stagedLife' = IF EnableCatalogRows /\ nsRow[m[1]] THEN [stagedLife EXCEPT ![m] = nsLife[m[1]]]
                     ELSE IF EnableCatalogRows THEN [stagedLife EXCEPT ![m] = 0] ELSE stagedLife
    /\ mTok' = IF EnableCatalogRows THEN [mTok EXCEPT ![m] = 1] ELSE mTok
    /\ mEpoch' = IF EnableFenceEpochs THEN [mEpoch EXCEPT ![m] = opEp] ELSE mEpoch
    /\ UNCHANGED << nsRow, nsLife, swStep, swListed, swRowless, swFloor, swOwned, swNom, swTok, swRowlessGone >>
    /\ UNCHANGED << mountEpoch, fencedEp, opEp, swFloorEp, swFenced >>

\* ---- owner transitions (spec §Build And Precommit Protocol; §Fold Owner Transitions) ----
PresentBlobs == { b \in Blobs : present[b] }
\* The publish-gate FLOOR for namespace n: the highest round at which n was globally fenced. A writer
\* must have refreshed its retire-view to at least this round before it may publish into n (so it sees
\* the round's retired set). Derived from fenceVersion (the per-round fence record); 0 if never fenced.
PubFloor(n) == IF \E r \in 0..MaxRound : fenceVersion[r][n] > 0
               THEN CHOOSE r \in 0..MaxRound : fenceVersion[r][n] > 0 /\ \A r2 \in 0..MaxRound : fenceVersion[r2][n] > 0 => r2 <= r
               ELSE 0
\* A blob's CURRENT token is condemned in the WRITER'S retire-view: GC has a retired entry for that
\* exact token at a round the writer has refreshed to (e.r <= wView[w]), or the token is already
\* physically dead. This is the W-PUBLISH-GATE retire-view. The GLOBAL FENCE is load-bearing: a publish
\* requires wView[w] >= PubFloor(n), so a writer cannot publish without first observing the fence-round's
\* retired set — that is exactly what SabotageNoFence removes (PubFloor stays 0, the racing publish slips
\* through over a blob GC is about to delete). Inflight is GC-internal and NOT writer-visible here.
BlobCondemnedInView(b, w) ==
    \/ CondemnedTok(b, tokOf[b])
    \/ \E e \in retired : e.b = b /\ e.t = tokOf[b] /\ e.r <= wView[w]
\* A committed owner's fail-closed gate: body present+valid AND every named blob present and not
\* condemned-in-view. SabotageCommitSkipBlobReval drops the blob revalidation; SabotageMissingCommittedEmpty
\* belongs to the FOLD path (a missing committed body treated as empty), not here.
\* SabotagePrecommitlessProtect (#6): the writer assumes a speculatively-uploaded blob is protected by
\* the future build and skips revalidating that it is still live (present + not condemned). GC may have
\* deleted it before PrecommitAdd, so the committed publish dangles. (Distinct from #5: #5 skips body+blob
\* entirely; #6 keeps the present check but drops the condemned/retired-view recheck, modeling the
\* "assume protection" error.)
CommitGateBody(m, w, skipBody) ==
    \/ SabotageCommitSkipBlobReval
    \/ ( (skipBody \/ (mBody[m] /\ BodyAccepted(m)))
         /\ wView[w] >= PubFloor(m[1])            \* must have observed the namespace's fence round
         /\ \A b \in BlobsOf(mEntries[m]) : present[b] /\ (SabotagePrecommitlessProtect \/ ~BlobCondemnedInView(b, w)) )
CommitGate(m, w) == CommitGateBody(m, w, FALSE)
\* Append one OwnerTransition [ver, ref, old, new] to journal[ns]; version = new length (monotone).
AppendEvt(j, ns, rf, o, nw) ==
    [j EXCEPT ![ns] = Append(@, [ver |-> Len(@) + 1, ref |-> rf, old |-> o, new |-> nw,
                                 ep |-> IF ~EnableFenceEpochs THEN 0 ELSE IF opEp # 0 THEN opEp ELSE mountEpoch])]   \* the appending runtime's writer epoch
\* A committed ref names exactly one manifest (SingleManifestOwner): a ref may newly own m only when it
\* owns nothing else, except under SabotageTwoOwners (the sharing hazard #2). A repoint moves a ref off
\* its current manifest atomically, so the ref is considered free of everything other than mFrom.
RefFreeFor(ref, mFrom) ==
    SabotageTwoOwners \/ (\A x \in ManifestIds : owner[x] = ref => x = mFrom)

\* A blob upload: mint a fresh token (never the condemned one unless SabotageReusedTag); present.
WUploadBlob(b) ==
    /\ nextTok[b] <= MaxToken
    /\ LET newt == IF SabotageReusedTag /\ deadTok[b] # {} THEN (CHOOSE t \in deadTok[b] : TRUE) ELSE nextTok[b] IN
       /\ present' = [present EXCEPT ![b] = TRUE]
       /\ tokOf' = [tokOf EXCEPT ![b] = newt]
       /\ nextTok' = [nextTok EXCEPT ![b] = IF SabotageReusedTag /\ deadTok[b] # {} THEN @ ELSE @ + 1]
    /\ UNCHANGED << deadTok, mBody, mEntries, mRef, mNs, owner, mActiveEdges, journal, blobIndeg,
                    blobEdges, everEdged, foldSeal, completionSeal, gcRound, gcPhase, roundOf,
                    fencePos, cursor, trimBase, fenceVersion, retired, inflight, wView, mfCleanup,
                    mfDeleted, mPrefix, sweepEligible, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* The round a retire-view refresh may CLAIM COVERAGE of. The retired-token view is writer-visible only
\* AFTER the round's retire barrier (all retired sets durable). While a leader is still RETIRING at the
\* current round, a refresh can claim only gcRound-1 (the previous round's complete view). This is the
\* ViewableRound / retire-visibility-barrier (spec §Retire Visibility Barrier). SabotageRoundVisibilityEarly
\* (#13) makes the round visible after only partial retire work, so a refresh claims gcRound too early
\* and a later same-round retire+delete slips past the writer's gate -> a committed dangle.
ViewableRound == IF SabotageRoundVisibilityEarly THEN gcRound
                 ELSE IF \E l \in Leaders : gcPhase[l] = "retiring" /\ roundOf[l] = gcRound
                      THEN gcRound - 1 ELSE gcRound
WRefreshView(w) ==
    /\ wView' = [wView EXCEPT ![w] = ViewableRound]
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, mActiveEdges,
                    journal, blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound,
                    gcPhase, roundOf, fencePos, cursor, trimBase, fenceVersion, retired, inflight,
                    mfCleanup, mfDeleted, mPrefix, sweepEligible, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* PrecommitAdd: owner[m] := build bld. A precommit MAY have a missing body only when EnableMissingBody
\* (the missing-body fail-closed intent). A precommit ACTIVATES (emits edges) iff its body is present
\* and valid; SabotageMissingBodyActivated forces edges even with the body absent. The intent record
\* (final_ref_name, manifest_ref, INTENDED entries) is known at PrecommitAdd even before the body is
\* uploaded, so a missing-body precommit may name intended blob entries f while mBody stays FALSE; GC
\* must NOT emit those as edges (non-activating intent) until the body is present.
WPrecommitAdd(m, bld, f) ==
    /\ EnablePrecommit
    /\ owner[m] = None
    /\ BuildActive(m) /\ RowGate(m) /\ (OpIssue(m) \/ (SabotageGrantCrossEpoch /\ OpIssueAny))
    /\ (m \notin mfDeleted \/ SabotageReuseManifestId)   \* a swept/deleted id is retired forever
    /\ (mBody[m] \/ EnableMissingBody)                  \* missing body only when allowed
    /\ Len(journal[m[1]]) < MaxLog
    /\ owner' = [owner EXCEPT ![m] = bld]
    /\ mEntries' = IF mBody[m] THEN mEntries ELSE [mEntries EXCEPT ![m] = f]  \* record intended entries when no body yet
    /\ journal' = AppendEvt(journal, m[1], bld, NoBind, Bind(m))
    /\ BumpListed(m[1])
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mRef, mNs, mActiveEdges,
                    blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound, gcPhase,
                    roundOf, fencePos, cursor, trimBase, fenceVersion, retired, inflight, wView,
                    mfCleanup, mfDeleted, mPrefix, sweepEligible, extraShared, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ ownLife' = IF EnableCatalogRows THEN [ownLife EXCEPT ![m] = nsLife[m[1]]] ELSE ownLife
    /\ UNCHANGED << swCutLife, swRecheck, snapPos, swSnapGone >>
    /\ UNCHANGED catVars

\* Promote precommit -> committed: the atomic PURE owner move. Same ManifestId, blob Δ=0, NO new
\* edges (the activation +1 was emitted when the precommit's body arrived, or is still pending if the
\* precommit is non-activated -- in which case promote must FAIL CLOSED). Single transition
\* owner[m]: bld -> ref, journal old=m,new=m (a promotion event). Fail-closed gate ON ACTIVATION.
\* SabotagePromoteAfterMissingBody emits +edges after a missing-body precommit (treats the move as an
\* activation that adds reachability never folded). SabotageSplitPromote splits the move into
\* remove-then-add with an interleaving gap (here: drops the owner first, leaving a window).
\* Split-promote (#3): the move becomes two CAS with a gap and NO fail-closed retry on the add. The
\* gap lets the precommit be reclaimed / a blob lapse; the non-fail-closed add then publishes a
\* committed owner WITHOUT revalidating the blob bodies -> a committed ref over an absent blob.
WPromote(m, bld, ref, w) ==
    /\ EnablePrecommit
    /\ owner[m] = bld
    /\ BuildActive(m) /\ RowGate(m) /\ (OpIssue(m) \/ (SabotageGrantCrossEpoch /\ OpIssueAny))
    /\ RefFreeFor(ref, m)
    \* split-promote and promote-after-missing-body both drop the atomic fail-closed activation gate:
    \* PromoteSkipsOwnBodyReread: the writer staged the body itself (`staged_manifests`), so promote skips the
    \* body GET and checks only the blob dependencies.
    /\ (SabotageSplitPromote \/ SabotagePromoteAfterMissingBody \/ CommitGateBody(m, w, PromoteSkipsOwnBodyReread))
    /\ Len(journal[m[1]]) < MaxLog
    /\ owner' = [owner EXCEPT ![m] = ref]
    /\ journal' = AppendEvt(journal, m[1], ref, Bind(m), Bind(m))
    /\ BumpListed(m[1])
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, mActiveEdges,
                    blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound, gcPhase,
                    roundOf, fencePos, cursor, trimBase, fenceVersion, retired, inflight, wView,
                    mfCleanup, mfDeleted, mPrefix, sweepEligible, extraShared, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* #2 (SabotageTwoOwners): a SECOND committed owner is attached to an already-committed ManifestId
\* (sharing a manifest across refs/namespaces). The single-owner rule (RefFreeFor / owner being a
\* function) forbids this on the honest path; the sabotage records the shared second owner in
\* extraShared. The manifest's blobs are now reachable from TWO owners, but GC tracks only one — so
\* dropping the tracked owner removes the manifest's blob edges still needed by the shared owner, and
\* the blob is over-deleted (INV_NO_LOSS). SingleManifestOwner also flags the shared state directly.
WShareOwner(m) ==
    /\ SabotageTwoOwners
    /\ owner[m] \in Refs /\ mBody[m]
    /\ m \notin extraShared
    /\ extraShared' = extraShared \cup {m}
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, mActiveEdges,
                    journal, blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound,
                    gcPhase, roundOf, fencePos, cursor, trimBase, fenceVersion, retired, inflight,
                    wView, mfCleanup, mfDeleted, mPrefix, sweepEligible, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* Direct committed publish (no precommit). Same fail-closed body+blob gate as promote. Sets the
\* committed owner and activates the edges (committed manifests are always activated).
WPublishCommitted(m, ref, w) ==
    /\ ~EnableCatalogRows   \* the code always commits through `precommitAdd` + `promote`
    /\ owner[m] = None
    /\ BuildActive(m) /\ RowGate(m)
    /\ (m \notin mfDeleted \/ SabotageReuseManifestId)
    /\ RefFreeFor(ref, m)
    /\ CommitGate(m, w)
    /\ Len(journal[m[1]]) < MaxLog
    /\ owner' = [owner EXCEPT ![m] = ref]
    /\ journal' = AppendEvt(journal, m[1], ref, NoBind, Bind(m))
    /\ BumpListed(m[1])
    /\ BumpFoldTok(m[1])
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, mActiveEdges,
                    blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound, gcPhase,
                    roundOf, fencePos, cursor, trimBase, fenceVersion, retired, inflight, wView,
                    mfCleanup, mfDeleted, mPrefix, sweepEligible, extraShared, foldedTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* Drop a committed ref: owner[m]: ref -> None; a true removal (-1 + mfCleanup queued at fold).
WDropRef(m) ==
    /\ owner[m] \in Refs
    /\ Len(journal[m[1]]) < MaxLog
    /\ owner' = [owner EXCEPT ![m] = None]
    /\ journal' = AppendEvt(journal, m[1], owner[m], Bind(m), NoBind)
    /\ BumpListed(m[1])
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, mActiveEdges,
                    blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound, gcPhase,
                    roundOf, fencePos, cursor, trimBase, fenceVersion, retired, inflight, wView,
                    mfCleanup, mfDeleted, mPrefix, sweepEligible, extraShared, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* Abandon a precommit owner: owner[m]: bld -> None; a true removal.
WAbandonPrecommit(m) ==
    /\ owner[m] \in Builds
    /\ Len(journal[m[1]]) < MaxLog
    /\ owner' = [owner EXCEPT ![m] = None]
    /\ journal' = AppendEvt(journal, m[1], owner[m], Bind(m), NoBind)
    /\ BumpListed(m[1])
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, mActiveEdges,
                    blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound, gcPhase,
                    roundOf, fencePos, cursor, trimBase, fenceVersion, retired, inflight, wView,
                    mfCleanup, mfDeleted, mPrefix, sweepEligible, extraShared, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* A missing-body precommit's manifest body ARRIVES asynchronously (the upload completes after
\* PrecommitAdd). Only meaningful under EnableMissingBody. Sets the body + entries; if the precommit is
\* still build-owned, it ACTIVATES and its edges become emittable at the next fold of the parked event.
WManifestBodyArrives(m, f) ==
    /\ EnableMissingBody
    /\ ~mBody[m] /\ owner[m] \in Builds
    /\ mBody' = [mBody EXCEPT ![m] = TRUE]
    /\ mEntries' = [mEntries EXCEPT ![m] = f]
    /\ mRef' = [mRef EXCEPT ![m] = m]
    /\ mNs' = [mNs EXCEPT ![m] = m[1]]
    /\ everEdged' = everEdged \cup {m}
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, owner, mActiveEdges, journal, blobIndeg,
                    blobEdges, foldSeal, completionSeal, gcRound, gcPhase, roundOf, fencePos,
                    cursor, trimBase, fenceVersion, retired, inflight, wView, mfCleanup, mfDeleted,
                    mPrefix, sweepEligible, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* Repoint a committed ref from mOld to mNew (last-op-wins at the root source): removes mOld and
\* activates mNew under the SAME ref, in one event (old=mOld, new=mNew). Both must be in the same ns.
WRepoint(mOld, mNew, ref, w) ==
    /\ mOld # mNew /\ mOld[1] = mNew[1]
    /\ owner[mOld] = ref /\ ref \in Refs /\ owner[mNew] = None
    /\ BuildActive(mNew) /\ RowGate(mNew) /\ OpIssue(mNew)
    /\ (mNew \notin mfDeleted \/ SabotageReuseManifestId)
    /\ RefFreeFor(ref, mOld)
    /\ CommitGate(mNew, w)
    /\ Len(journal[mOld[1]]) < MaxLog
    /\ owner' = [owner EXCEPT ![mOld] = None, ![mNew] = ref]
    /\ journal' = AppendEvt(journal, mOld[1], ref, Bind(mOld), Bind(mNew))
    /\ BumpListed(mOld[1])
    /\ BumpFoldTok(mOld[1])
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, mActiveEdges,
                    blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound, gcPhase,
                    roundOf, fencePos, cursor, trimBase, fenceVersion, retired, inflight, wView,
                    mfCleanup, mfDeleted, mPrefix, sweepEligible, extraShared, foldedTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ ownLife' = IF EnableCatalogRows THEN [ownLife EXCEPT ![mNew] = nsLife[mNew[1]]] ELSE ownLife
    /\ UNCHANGED << swCutLife, swRecheck, snapPos, swSnapGone >>
    /\ UNCHANGED catVars

\* ============================ GC pipeline (spec §Round Protocol) ============================
\* blobIndeg is ALWAYS the exact count of folded source edges by referenced blob (the
\* BlobInDegreeMatchesActiveManifests accounting). Recompute it from any (edges, activeMap) pair.
IndegFrom(edges, ae) == [b \in Blobs |-> Cardinality({ ed \in edges : ae[ed[1]][ed[2]] = b })]
\* The folded source edges of m. Control #18 (SabotageKeyByRefNotId) keys edges/cleanup by the bare
\* manifest_instance_id (the ManifestRef-without-namespace) instead of the full ManifestId, so a removal
\* in one namespace also strips an edge of a DIFFERENT namespace's manifest sharing the instance id —
\* merging unrelated blob edges and under-counting in-degree.
EdgesFor(m) == IF SabotageKeyByRefNotId
               THEN { ed \in blobEdges : ed[1][2] = m[2] }   \* match by instance id only (drops namespace)
               ELSE { ed \in blobEdges : ed[1] = m }
\* m has an owner-removal recorded in the journal but not yet folded (the fold lags the owner change).
HasUnfoldedRemoval(m) ==
    \E i \in (cursor[m[1]] + 1)..Len(journal[m[1]]) :
        LET ev == journal[m[1]][i] IN ev.old = {m} /\ ev.new # {m}
\* The same, for a removal of a COMMITTED owner (the fold reads the body to emit its -1; a bodiless
\* precommit removal is skipped, `CasGc.cpp` ref intake). CAS-310.
HasUnfoldedCommittedRemoval(m) ==
    \E i \in (cursor[m[1]] + 1)..Len(journal[m[1]]) :
        LET ev == journal[m[1]][i] IN ev.old = {m} /\ ev.new # {m} /\ ev.ref \in Refs
\* ---- CAS-358 stage 2: the snapshot as the owner view ----
\* m is bound (precommit or committed) in namespace n's state at journal position p: some grant at or
\* before p with no later removal at or before p. The code reads this set from `_snap` (committed rows
\* plus precommits); the model derives it from the journal prefix.
OwnedAt(n, p, m) ==
    \E i \in 1..p :
        /\ journal[n][i].new = {m} /\ journal[n][i].old # {m}
        /\ ~(\E j \in (i + 1)..p : journal[n][j].old = {m} /\ journal[n][j].new # {m})
\* The writer epoch of the transaction at position p (`P.writer_epoch`); 0 when there is no position.
EpochOf(n, p) == IF p = 0 THEN 0 ELSE journal[n][p].ep
\* Spec §4.1 rules 3-5 for a key of a catalog-named namespace (rules 1-2 are the floor and the row, which
\* `SwNominable` applies): RETAIN m unless the snapshot exists, m is absent from it, m's epoch is strictly
\* below the snapshot's, and the fold cursor has reached the snapshot.
SnapRetain(m) ==
    LET n == m[1] IN
    IF snapPos[n] = 0
    THEN ~SabotageSnapMissingAsEmpty   \* no snapshot: retain (the sabotage treats the owner set as empty)
    ELSE \/ OwnedAt(n, snapPos[n], m)
         \/ (~SabotageSnapEpochTerm /\ ~(mEpoch[m] < EpochOf(n, snapPos[n])))
         \/ (~SabotageSnapCursorTerm /\ cursor[n] < snapPos[n])
\* A live precommit binding whose manifest body is not yet present+valid (the FIX-1 fold barrier).
LiveMissingBodyPrecommit(e) ==
    e.new # {} /\ owner[TheM(e.new)] \in Builds /\ ~(mBody[TheM(e.new)] /\ BodyValid(TheM(e.new)))

\* There is GC-collectable work pending: a present in-degree-0 blob not yet retired at its token, or
\* an unfolded journal event, or queued part-manifest cleanup. Used to let GC start another round even
\* at the round cap (re-using the top round number) so liveness is not an artifact of MaxRound — the
\* round COUNTER stays bounded (<= MaxRound) but GC may always make progress when work remains.
CollectableWorkPending ==
    \/ \E b \in Blobs : present[b] /\ blobIndeg[b] = 0 /\ ~(\E r \in retired : r.b = b /\ r.t = tokOf[b])
    \/ \E n \in Namespaces : cursor[n] < Len(journal[n])
    \/ mfCleanup # {}
GStartRound(l) ==
    /\ gcPhase[l] = "idle"
    /\ (gcRound < MaxRound \/ CollectableWorkPending)
    /\ gcRound' = IF gcRound < MaxRound THEN gcRound + 1 ELSE gcRound   \* counter capped at MaxRound
    /\ roundOf' = [roundOf EXCEPT ![l] = gcRound']
    /\ gcPhase' = [gcPhase EXCEPT ![l] = "retiring"]
    \* Reset this round's completion-seal phase state (fresh fence/recheck/delete coverage). At a real
    \* round increment the slot is already fresh; at a cap re-use this clears the prior round's marks.
    /\ completionSeal' = [completionSeal EXCEPT ![gcRound'] = [fenced |-> {}, rechecked |-> {}, deleted |-> {}, adoptable |-> FALSE]]
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, mActiveEdges,
                    journal, blobIndeg, blobEdges, everEdged, foldSeal, fencePos,
                    cursor, trimBase, fenceVersion, retired, inflight, wView, mfCleanup, mfDeleted,
                    mPrefix, sweepEligible, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* Fold one RootOwnerEvent at cursor[n], dispatching by old-vs-new manifest comparison (rev.15).
GFoldTransition(n) ==
    /\ cursor[n] < Len(journal[n])
    /\ LET e == journal[n][cursor[n] + 1] IN
       \* FOLD BARRIER (control #23): do NOT advance past a live missing-body precommit. Bypassed by
       \* SabotageAdvancePastMissingBodyPrecommit (#23, fold-it-as-non-activated) and by
       \* SabotageMissingBodyActivated (#4, fold-it-AS-activated, emitting its intended edges).
       /\ (~LiveMissingBodyPrecommit(e) \/ SabotageAdvancePastMissingBodyPrecommit \/ SabotageMissingBodyActivated)
       /\ LET
            mo == IF e.old # {} THEN TheM(e.old) ELSE TheM(e.new)   \* old manifest (guarded by IsRemoval)
            mn == IF e.new # {} THEN TheM(e.new) ELSE TheM(e.old)   \* new manifest (guarded by IsActivation)
            \* The activation edge map of e.new, decided by body validity (committed fail-closed; a
            \* missing committed body fails closed unless SabotageMissingCommittedEmpty treats it empty;
            \* SabotageMissingBodyActivated forces edges for an absent precommit body). SabotageBareNonce
            \* (#17): the journal carried only a bare manifest_instance_id (no writer/build locator), so GC
            \* fold cannot build the manifest key — it emits NO edges for the committed activation, leaving
            \* the committed ref's blobs unprotected (over-delete -> INV_NO_LOSS).
            \* SabotageMissingCommittedEmpty (#10): a committed new-binding whose body the fold cannot
            \* read is treated as an EMPTY manifest (no edges) instead of failing closed — undercounts the
            \* committed ref's blob edges and permits over-delete (INV_NO_LOSS). Modeled by emitting empty
            \* edges for a committed activation.
            committedActivation == IsActivation(e) /\ owner[mn] \in Refs
            actMap == IF SabotageBareNonce THEN [p \in Paths |-> NoBlob]
                      ELSE IF SabotageMissingCommittedEmpty /\ committedActivation THEN [p \in Paths |-> NoBlob]
                      ELSE IF mBody[mn] /\ BodyValid(mn) THEN mEntries[mn]
                      ELSE [p \in Paths |-> NoBlob]
            \* promote-of-never-activated: this owner-move event re-emits edges (the #22 fold hazard).
            promoteReEmit == SabotagePromoteAfterMissingBody /\ OwnerMoveSameManifest(e)
                             /\ (\A p \in Paths : mActiveEdges[mn][p] = NoBlob)
            \* Apply the REMOVAL of e.old first (clears its edges), THEN the ACTIVATION of e.new. A
            \* repoint event is BOTH a removal and an activation, so the two steps compose; a pure
            \* owner move (equal refs) is neither. (Using CASE here would wrongly do only one.)
            \* A removal seals its -1 decrements from the body, which MUST still be readable at fold
            \* (the spec's ordering: read the body / sealed edges while present, THEN allow body delete).
            \* If the body was deleted before this fold (only reachable under
            \* SabotageDeleteBodyBeforeDecrements), the decrement is LOST — the edges stay, indeg stays
            \* elevated, and the blobs leak forever (control #11, NoLeakForever).
            canDecrement == mBody[mo] \/ ~SabotageDeleteBodyBeforeDecrements
            aeRem == IF IsRemoval(e) /\ canDecrement THEN [mActiveEdges EXCEPT ![mo] = [p \in Paths |-> NoBlob]] ELSE mActiveEdges
            beRem == IF IsRemoval(e) /\ canDecrement THEN blobEdges \ EdgesFor(mo) ELSE blobEdges
            ae1 == IF IsActivation(e)    THEN [aeRem EXCEPT ![mn] = actMap]
                   ELSE IF promoteReEmit THEN [aeRem EXCEPT ![mn] = mEntries[mn]]
                   ELSE aeRem
            be1 == IF IsActivation(e)    THEN beRem \cup { <<mn, p>> : p \in {q \in Paths : actMap[q] \in Blobs} }
                   ELSE IF promoteReEmit THEN beRem \cup { <<mn, p>> : p \in {q \in Paths : mEntries[mn][q] \in Blobs} }
                   ELSE beRem
            \* #4 (SabotageMissingBodyActivated): a missing-body precommit was treated as ACTIVATED (folded
            \* past the barrier) but emitted NO edge (body absent, nothing to read). Its REMOVAL nonetheless
            \* emits -1 deltas from the intended entries — edges that were NEVER added — so a SHARED blob's
            \* in-degree is pushed below its true committed count and the blob is over-deleted (INV_NO_LOSS).
            sabUndercount == SabotageMissingBodyActivated /\ IsRemoval(e) /\ ~mBody[mo]
            ix0 == IndegFrom(be1, ae1)
            ix1 == IF sabUndercount
                   THEN [b \in Blobs |-> IF b \in BlobsOf(mEntries[mo]) /\ ix0[b] > 0 THEN ix0[b] - 1 ELSE ix0[b]]
                   ELSE ix0
            \* Phase 5: the blobs newly EDGED by this activation that are PRESENT now — the +1 blob-edge
            \* delta is being sealed into the sealed generation, so we record the token OBSERVED at this
            \* fold time (tokOf[b]) into storedTok. Retire later sources RetiredEntry.token from HERE
            \* instead of a per-candidate backend.head read. GATED on EnableRetireTokenSource so storedTok
            \* stays inert (constant 0) in every pre-Phase-5 stage.
            sealedBlobs == { b \in BlobsOf(actMap) : present[b] }
          IN
            /\ mActiveEdges' = ae1
            /\ blobEdges' = be1
            /\ blobIndeg' = ix1
            /\ storedTok' = IF EnableRetireTokenSource /\ IsActivation(e)
                            THEN [b \in Blobs |-> IF b \in sealedBlobs THEN tokOf[b] ELSE storedTok[b]]
                            ELSE storedTok
            \* a true removal queues part-manifest cleanup keyed by ManifestId; an owner move does not.
            /\ mfCleanup' = IF IsRemoval(e) THEN mfCleanup \cup {mo} ELSE mfCleanup
            /\ everEdged' = IF IsActivation(e) THEN everEdged \cup {mn} ELSE everEdged
    \* SabotageCutOverclaim (#12) advances the durable cursor PAST the unfolded suffix (to the journal
    \* end) while emitting deltas for only THIS one event — the cut outruns the deltas it claims to
    \* cover. The skipped activations' +1 source edges are never emitted, so their committed/precommit
    \* blobs look in-degree 0 and get over-deleted (a committed dangle). The honest cursor advances by 1.
    /\ cursor' = [cursor EXCEPT ![n] = IF SabotageCutOverclaim THEN Len(journal[n]) ELSE @ + 1]
    /\ foldSeal' = [foldSeal EXCEPT ![gcRound].foldedCursor[n] = cursor'[n]]
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, journal,
                    completionSeal, gcRound, gcPhase, roundOf, fencePos, trimBase, fenceVersion,
                    retired, inflight, wView, mfDeleted, mPrefix, sweepEligible, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* ============================ Phase 4: target-sharded reducers (R2) ============================
\* gc_shards > 1 lets two replicas fold/reduce DISJOINT blob target shards concurrently, while exactly
\* ONE coordinator owns the registry fence, input seal, round visibility, global fence, and the
\* generation-pointer advance. The new vars (shardIndeg, coordFence, reducerOwner) are GATED on
\* EnableSharding: every write lives inside an EnableSharding-gated action, so when EnableSharding=FALSE
\* they stay at their Init constants and add NO state — every pre-Phase-4 stage keeps its EXACT space.
\*
\* The active-edge in-degree of a blob (the BlobInDegreeMatchesActiveManifests accounting), as a named
\* helper so the sharded invariant can reuse the SAME quantity the single-shard accounting uses.
ActiveEdgeCount(b) == Cardinality({ e \in blobEdges : mActiveEdges[e[1]][e[2]] = b })
\* A FIXED total deterministic partition of Blobs across Shards. NOT a vacuous CHOOSE: we pick the
\* lexicographically-first bijection from a canonical index of Blobs onto an index of Shards, then map
\* each blob to shard (idx(b) mod |Shards|). Determinism + disjoint + total coverage are the modeled
\* facts the C++ scatter (Task 3) must satisfy: every blob has exactly one owning shard, and the shards
\* partition Blobs. CHOOSE is evaluated once (TLC memoizes a deterministic order over a finite set).
BlobOrder == CHOOSE seq \in [1..Cardinality(Blobs) -> Blobs] :
                \A i, j \in 1..Cardinality(Blobs) : i # j => seq[i] # seq[j]
ShardOrder == CHOOSE seq \in [1..Cardinality(Shards) -> Shards] :
                \A i, j \in 1..Cardinality(Shards) : i # j => seq[i] # seq[j]
LeaderOrder == CHOOSE seq \in [1..Cardinality(Leaders) -> Leaders] :
                \A i, j \in 1..Cardinality(Leaders) : i # j => seq[i] # seq[j]
BlobIdx(b) == CHOOSE i \in 1..Cardinality(Blobs) : BlobOrder[i] = b
ShardIdx(s) == CHOOSE i \in 1..Cardinality(Shards) : ShardOrder[i] = s
BlobShard(b) == ShardOrder[((BlobIdx(b) - 1) % Cardinality(Shards)) + 1]
\* A FIXED deterministic round-robin of shards onto leaders: distinct shards go to distinct leaders when
\* there are enough leaders, so two leaders reduce DISJOINT shards concurrently. Deterministic (a single
\* CHOOSE order, evaluated once) => no state-space cost, and inert when EnableSharding=FALSE.
FixedShardOwner(s) == LeaderOrder[((ShardIdx(s) - 1) % Cardinality(Leaders)) + 1]
\* Each target shard is owned by some leader (the disjoint-ownership fact two reducers rely on).
DisjointShardOwnership == \A s \in Shards : reducerOwner[s] \in Leaders
ReducerOwns(l, s) == reducerOwner[s] = l
\* The fence universe the single coordinator must record before any recheck/delete is sound: the per-root-
\* shard (per-namespace) journal end. coordFence is a PER-NAMESPACE map (one global fence covering every
\* root shard). The honest coordinator records EVERY namespace's journal end in one global fence; a per-shard
\* reducer (SabotageReducerOwnsFence) records only its own shard's namespace, leaving the rest stale-low.
\* Recompute per-shard in-degree from an (edges, activeMap) pair, restricted to each shard's blobs.
\* SabotageCrossShardDisplacement DROPS the old-binding -1 for blobs that the new ref displaced into a
\* DIFFERENT target shard: it infers the displaced old target from the new ref alone, so the stale edge
\* of the old target's blob is never decremented OUT but the recompute over-counts the NEW shard while
\* the OLD shard's blob is left looking referenced — modeling cross-shard last-op-wins. We model the
\* leak as the inverse: the displaced old blob's shard count is forced to its NEW (post-removal) value
\* WITHOUT the -1 ever being applied, so a blob that lost its only edge still reads in-degree > 0 only
\* on the honest path; the sabotage instead drops it to 0 prematurely across the shard boundary, over-
\* deleting a blob a surviving cross-shard ref still references -> INV_NO_LOSS.
ShardIndegFrom(edges, ae) ==
    [s \in Shards |-> [b \in Blobs |->
        IF BlobShard(b) = s
        THEN Cardinality({ e \in edges : ae[e[1]][e[2]] = b })
        ELSE 0 ]]
\* The cross-shard sabotage recompute: for blobs whose owning shard differs from the record's new-ref
\* shard, drop one unit of in-degree (the displaced old -1 inferred from the new ref alone), so a blob
\* still referenced by a surviving cross-shard manifest is under-counted and over-deleted.
ShardIndegSab(edges, ae, dispBlobs) ==
    [s \in Shards |-> [b \in Blobs |->
        IF BlobShard(b) = s
        THEN LET base == Cardinality({ e \in edges : ae[e[1]][e[2]] = b }) IN
             IF b \in dispBlobs /\ base > 0 THEN base - 1 ELSE base
        ELSE 0 ]]

\* Under EnableSharding the recheck reads the per-TARGET-SHARD in-degree (the sharded accounting) and
\* trusts the SINGLE coordinator's global fence (coordFence) as covering the whole fence universe. When
\* sharding is off both reduce to the existing single-shard quantities, so the non-sharded space is exact.
EffIndeg(b)    == IF EnableSharding THEN shardIndeg[BlobShard(b)][b] ELSE blobIndeg[b]
\* The single coordinator's GLOBAL fence covers every root shard: the fold must have reached each
\* namespace's recorded coordFence position. A stale-low coordFence[n] (left behind by a per-shard
\* reducer that only fenced its OWN shard) lets the gate pass before the fold consumed n's racing publish.
ShardedFenceOK == \A n \in Namespaces : cursor[n] >= coordFence[n]
\* Retire a folded, present, in-degree-0 blob candidate at its CURRENT token (the HEAD). The fold must
\* be CAUGHT UP first (cursor at journal end for every ns): otherwise a pending unfolded activation
\* (+1) referencing the blob has not been counted, and retiring it would race that activation — the
\* protocol order is discover -> fold -> retire. (Found by TLC: retiring an in-degree-0 blob whose
\* precommit/committed activation was still unfolded let a later promote keep a committed ref over a
\* blob GC then deleted -> CommittedNoMissingBlob.)
\* Phase 5: the SOURCE of the retired entry's token. When EnableRetireTokenSource the retire sources the
\* token from the value SEALED into the generation at fold time (storedTok[b]) — dropping the per-candidate
\* backend.head read; otherwise it reads the current head (tokOf[b]) as before. The single destructive site
\* (Land) still matches an EXACT token; only its SOURCE moves. A stale storedTok can only FAIL the exact
\* match (under-delete, spares live bytes — safe) and can NEVER match a re-incarnated object on the honest
\* path (the over-delete that SabotageStaleTokenOverDelete forces, violating INV_NO_RETURN).
RetireTokOf(b) == IF EnableRetireTokenSource THEN storedTok[b] ELSE tokOf[b]
GRetireBlob(l, b) ==
    /\ gcPhase[l] = "retiring"
    /\ \A n \in Namespaces : cursor[n] = Len(journal[n])
    /\ present[b] /\ EffIndeg(b) = 0
    /\ ~\E r \in retired : r.b = b /\ r.t = RetireTokOf(b)
    /\ retired' = retired \cup { [b |-> b, t |-> RetireTokOf(b), r |-> roundOf[l]] }
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, mActiveEdges,
                    journal, blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound,
                    gcPhase, roundOf, fencePos, cursor, trimBase, fenceVersion, inflight, wView,
                    mfCleanup, mfDeleted, mPrefix, sweepEligible, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* Global fence: fence every namespace this round. SabotageNoFence skips the fence write (a racing
\* publish is never blocked). SabotageRoundVisibilityEarly marks the round adoptable before the fence.
\* The round order is discover -> fold -> retire -> fence. The fence begins only after the fold has
\* caught up (cursor at journal end for every ns) AND every present in-degree-0 blob has been retired
\* this round (the retire phase completed). This ordering is what gives retire fairness teeth: a leak
\* candidate is always retired before the round can move past retiring. (A missing-body precommit can
\* park the fold; the watermark reclaim fairness unblocks it.)
RetirePhaseComplete ==
    /\ \A n \in Namespaces : cursor[n] = Len(journal[n])
    /\ \A b \in Blobs : (present[b] /\ blobIndeg[b] = 0) => (\E r \in retired : r.b = b /\ r.t = tokOf[b])
GFenceRegistry(l) ==
    /\ gcPhase[l] = "retiring"
    /\ RetirePhaseComplete
    /\ gcPhase' = [gcPhase EXCEPT ![l] = "fencing"]
    /\ completionSeal' = [completionSeal EXCEPT ![roundOf[l]].adoptable =
                            IF SabotageRoundVisibilityEarly THEN TRUE ELSE @]
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, mActiveEdges,
                    journal, blobIndeg, blobEdges, everEdged, foldSeal, gcRound, roundOf, fencePos,
                    cursor, trimBase, fenceVersion, retired, inflight, wView, mfCleanup, mfDeleted,
                    mPrefix, sweepEligible, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* Phase 3 (lazy trim): the per-shard fence. The ONLY non-sabotage behavior is the FRESH all-shard
\* fence — advance fencePos[n] to the current journal end (capturing every publish), capping the
\* superseded position into prevFencePos[n] so it is available as a STALE reference, and leaving foldTok
\* alone (a fence is not a publish). EnableLazyTrim does NOT add a positive lazy-fence arm: lazy trim may
\* let TRIM work lag, but the fence stays all-shard fresh every round — there is deliberately no honest
\* "reuse the parent fence" path, because reusing a fence across a publish is unsafe.
\*
\* SabotageLazyFenceUnsafe models exactly that dropped guard: for a shard that got a publish between
\* fence discovery and recheck (~shardUnchanged(n): a concurrent publish bumps foldTok in this step),
\* it REUSES the parent generation's stale fence position prevFencePos[n] (which is strictly below the
\* current journal end, so it predates the racing publish's activation) WITHOUT advancing fencePos.
\* GRecheckDelete's FoldedThroughFence gate (cursor[n] >= fencePos[n]) then passes against the stale
\* low fencePos before the fold has consumed the racing activation, so GC over-deletes a blob a freshly
\* committed ref still references -> INV_NO_DANGLE. This is WHY a lazy (reused) fence is deliberately
\* not implemented: the all-shard fresh fence is load-bearing.
GFenceShard(l, n) ==
    /\ gcPhase[l] \in {"fencing"}
    /\ n \notin completionSeal[roundOf[l]].fenced
    /\ IF SabotageNoFence
       THEN /\ fencePos' = fencePos
            /\ fenceVersion' = fenceVersion
            /\ prevFencePos' = prevFencePos
            /\ foldTok' = foldTok
       ELSE IF SabotageLazyFenceUnsafe /\ prevFencePos[n] < Len(journal[n])
            \* unsafe lazy fence: a publish raced this fence (~shardUnchanged), but we reuse the stale
            \* parent fence position instead of advancing -> the racing activation is left below the fence.
            THEN /\ BumpFoldTok(n)                                       \* the racing publish bumps the token
                 /\ ~shardUnchanged(n)                                   \* so this shard is NOT unchanged
                 /\ fencePos' = [fencePos EXCEPT ![n] = prevFencePos[n]] \* REUSE the stale fence (no advance)
                 /\ prevFencePos' = prevFencePos
                 /\ fenceVersion' = [fenceVersion EXCEPT ![roundOf[l]][n] = roundOf[l]]
            ELSE /\ prevFencePos' = IF SabotageLazyFenceUnsafe
                                    THEN [prevFencePos EXCEPT ![n] = fencePos[n]]  \* cap the superseded position
                                    ELSE prevFencePos                              \* inert outside the sabotage control
                 /\ fencePos' = [fencePos EXCEPT ![n] = Len(journal[n])]
                 /\ fenceVersion' = [fenceVersion EXCEPT ![roundOf[l]][n] = roundOf[l]]
                 /\ foldTok' = foldTok
    /\ completionSeal' = [completionSeal EXCEPT ![roundOf[l]].fenced = @ \cup {n}]
    /\ gcPhase' = [gcPhase EXCEPT ![l] = IF Namespaces \subseteq (completionSeal[roundOf[l]].fenced \cup {n})
                                         THEN "fenced" ELSE "fencing"]
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, mActiveEdges,
                    journal, blobIndeg, blobEdges, everEdged, foldSeal, gcRound, roundOf, cursor,
                    trimBase, retired, inflight, wView, mfCleanup, mfDeleted, mPrefix, sweepEligible, extraShared, listedTok, foldedTok,
                    shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* Recheck + issue exact-token delete. Requires the fold to have provably reached every fence
\* position (SabotageNoRecheckFold-equivalent: SabotageRoundVisibilityEarly opens an early-visibility
\* hole that lets recheck run before the fold caught up). Delete only a still-in-degree-0 candidate.
FoldedThroughFence == \A n \in Namespaces : cursor[n] >= fencePos[n]
GRecheckDelete(l, e) ==
    /\ gcPhase[l] = "fenced" /\ e \in retired /\ e.r = roundOf[l]
    \* Under sharding the recheck is gated by the SINGLE coordinator's SEAL (completionSeal.adoptable, set
    \* by GCoordSeal once the global fence covers every root shard) AND the fold reaching the recorded
    \* global fence (cursor >= coordFence). On the honest path the seal forces coordFence to cover every
    \* journal, so the gate degenerates to full fold catch-up. A per-shard reducer that SEALS from its own
    \* shard alone (SabotageReducerOwnsFence) leaves another root shard's coordFence stale-low, so the
    \* cursor>=coordFence gate passes there before the fold consumed that shard's racing publish -> dangle.
    \* Outside sharding the existing all-shard fresh fencePos gate is unchanged.
    /\ (SabotageRoundVisibilityEarly
        \/ (IF EnableSharding
            THEN completionSeal[roundOf[l]].adoptable /\ ShardedFenceOK
            ELSE FoldedThroughFence))
    \* Spare only if the in-degree recovered AND no delete is already in flight for this exact token.
    \* Once a delete is inflight, the entry is KEPT until the landing confirms the outcome (drop-on-
    \* confirmed-outcome): a spare that dropped an entry with a pending delete would make a writer stop
    \* seeing the blob as condemned while GC still deletes it — a committed dangle.
    /\ IF EffIndeg(e.b) > 0 /\ [b |-> e.b, t |-> e.t] \notin inflight
       THEN /\ retired' = retired \ {e}                       \* spared
            /\ inflight' = inflight
            /\ completionSeal' = completionSeal
       ELSE /\ [b |-> e.b, t |-> e.t] \notin inflight
            /\ EffIndeg(e.b) = 0                              \* only send a delete when still unreferenced
            /\ retired' = retired                             \* kept until the landing confirms
            /\ inflight' = inflight \cup { [b |-> e.b, t |-> e.t] }
            /\ completionSeal' = [completionSeal EXCEPT ![roundOf[l]].deleted = @ \cup {e.b}]
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, mActiveEdges,
                    journal, blobIndeg, blobEdges, everEdged, foldSeal, gcRound, gcPhase, roundOf,
                    fencePos, cursor, trimBase, fenceVersion, wView, mfCleanup, mfDeleted, mPrefix,
                    sweepEligible, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

GEndRound(l) ==
    /\ gcPhase[l] = "fenced"
    /\ ~\E e \in retired : e.r = roundOf[l]
    /\ gcPhase' = [gcPhase EXCEPT ![l] = "idle"]
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, mActiveEdges,
                    journal, blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound,
                    roundOf, fencePos, cursor, trimBase, fenceVersion, retired, inflight, wView,
                    mfCleanup, mfDeleted, mPrefix, sweepEligible, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* A delete message lands: exact-token (412 = no-op). SabotageUncondDelete ignores the token match.
\* The landing is the confirmed outcome: the matching retired entry drops HERE. Any token stopping
\* being current joins deadTok (INV_NO_RETURN).
Land(d) ==
    /\ d \in inflight
    /\ inflight' = inflight \ {d}
    /\ retired' = { e \in retired : ~(e.b = d.b /\ e.t = d.t) }
    \* Phase 5: the destructive guard stays EXACT — the ONLY honest destructive condition is
    \* tokOf[d.b] = d.t. SabotageStaleTokenOverDelete adds an UNSAFE disjunct that ALSO fires when the
    \* delete's token equals the STORED (possibly stale) token storedTok[d.b]: if the object was
    \* re-incarnated since the seal, the stored token may match a token that is no longer the head, so the
    \* delete destroys a re-incarnated object's live bytes -> INV_NO_RETURN. The honest path (sabotage
    \* FALSE) is byte-for-byte the existing exact-token delete.
    /\ IF present[d.b] /\ (SabotageUncondDelete \/ tokOf[d.b] = d.t \/ (SabotageStaleTokenOverDelete /\ d.t = storedTok[d.b]))
       THEN /\ present' = [present EXCEPT ![d.b] = FALSE]
            /\ deadTok' = [deadTok EXCEPT ![d.b] = @ \cup {tokOf[d.b]}]
       ELSE /\ UNCHANGED << present, deadTok >>
    /\ UNCHANGED << tokOf, nextTok, mBody, mEntries, mRef, mNs, owner, mActiveEdges, journal,
                    blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound, gcPhase,
                    roundOf, fencePos, cursor, trimBase, fenceVersion, wView, mfCleanup, mfDeleted,
                    mPrefix, sweepEligible, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* Journal trim: INV_JOURNAL_COVERAGE — only below the durable folded cursor. SabotageTrimUnincorporated
\* trims below an unfolded transition (cursor).
Trim(n) ==
    /\ IF SabotageTrimUnincorporated THEN trimBase[n] < Len(journal[n]) ELSE trimBase[n] < cursor[n]
    /\ trimBase' = [trimBase EXCEPT ![n] = @ + 1]
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, mActiveEdges,
                    journal, blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound,
                    gcPhase, roundOf, fencePos, cursor, fenceVersion, retired, inflight, wView,
                    mfCleanup, mfDeleted, mPrefix, sweepEligible, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* ---- part-manifest cleanup ordering + orphan sweep + mutable update (Task 5) ----
\* Delete an unowned manifest body (exact-token abstracted). NORMAL: only after its owner-removal
\* blob decrements are sealed into the generation (its folded edges are gone: EdgesFor(m) = {}) AND it
\* was queued for cleanup. SabotageDeleteBodyBeforeDecrements deletes the body BEFORE the removal is
\* folded (edges still present) — so the later removal fold can no longer read the body to decrement.
GDeleteManifest(m) ==
    /\ mBody[m] /\ owner[m] = None
    /\ IF SabotageDeleteBodyBeforeDecrements
       THEN m \in mfCleanup \/ HasUnfoldedRemoval(m)   \* delete eagerly, possibly before the decrement
       ELSE m \in mfCleanup /\ EdgesFor(m) = {}        \* only after decrements are sealed
    /\ mBody' = [mBody EXCEPT ![m] = FALSE]
    /\ mfDeleted' = mfDeleted \cup {m}
    /\ mfCleanup' = mfCleanup \ {m}
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mEntries, mRef, mNs, owner, mActiveEdges,
                    journal, blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound,
                    gcPhase, roundOf, fencePos, cursor, trimBase, fenceVersion, retired, inflight,
                    wView, mPrefix, sweepEligible, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* Stale part-manifest cleanup replay (control #1). When a ManifestId is REUSED (SabotageReuseManifestId),
\* a cleanup bundle queued for the OLD incarnation (m \in mfCleanup) cannot tell the id was rebound to a
\* NEW live owner. Replaying it strips the NEW incarnation's folded source edges — applying old blob
\* decrements to the new owner — so the still-referenced blob falls to in-degree 0 and is over-deleted
\* (INV_NO_LOSS). The unique-never-reused-id rule (NoManifestIdReuse) is exactly what forbids this.
GStaleReuseCleanup(m) ==
    /\ SabotageReuseManifestId
    /\ m \in mfCleanup /\ owner[m] # None /\ EdgesFor(m) # {}   \* reused: queued for cleanup yet live again
    /\ LET be1 == blobEdges \ EdgesFor(m)
           ae1 == [mActiveEdges EXCEPT ![m] = [p \in Paths |-> NoBlob]] IN
       /\ blobEdges' = be1
       /\ mActiveEdges' = ae1
       /\ blobIndeg' = IndegFrom(be1, ae1)
    /\ mfCleanup' = mfCleanup \ {m}
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, journal,
                    everEdged, foldSeal, completionSeal, gcRound, gcPhase, roundOf, fencePos, cursor,
                    trimBase, fenceVersion, retired, inflight, wView, mfDeleted, mPrefix, sweepEligible, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* A durable watermark fact makes a build prefix conservatively sweep-eligible (the writer incarnation
\* can no longer publish from it). SabotageFrozenSeqAuthority sets it from a frozen-seq heuristic
\* (modeled by allowing eligibility for a prefix that still has a LIVE owner in it — judged-dead while
\* still active), which the orphan sweep then uses as deletion authority.
GMarkSweepEligible(p) ==
    /\ EnableOrphanSweep
    /\ ~EnableCatalogRows        \* replaced by WEndBuild under catalog rows
    /\ ~sweepEligible[p]
    /\ ( SabotageFrozenSeqAuthority \/ (\A m \in ManifestIds : mPrefix[m] = p => owner[m] = None) )
    /\ sweepEligible' = [sweepEligible EXCEPT ![p] = TRUE]
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, mActiveEdges,
                    journal, blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound,
                    gcPhase, roundOf, fencePos, cursor, trimBase, fenceVersion, retired, inflight,
                    wView, mfCleanup, mfDeleted, mPrefix, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* Orphan pre-precommit sweep: deletes a staged-but-unowned manifest body whose build prefix is
\* sweep-eligible AND whose id is absent from the sealed owner view (owner = None). Emits NO blob
\* deltas (a pre-precommit manifest never contributed any). SabotageNoOrphanSweep disables the sweep
\* (debris leaks). SabotageWholesalePrefixDelete deletes the WHOLE eligible prefix regardless of the
\* owner view (so a live committed ref's manifest body is dropped -> committed dangle).
GOrphanSweep(n) ==
    /\ EnableOrphanSweep
    /\ ~EnableCatalogRows        \* replaced by the split GSw* pipeline under catalog rows
    /\ ~SabotageNoOrphanSweep
    /\ IF SabotageWholesalePrefixDelete
       THEN \E m \in ManifestIds :
              /\ m[1] = n /\ mBody[m] /\ sweepEligible[mPrefix[m]]
              /\ LET grp == { x \in ManifestIds : mPrefix[x] = mPrefix[m] } IN
                 /\ mBody' = [x \in ManifestIds |-> IF x \in grp THEN FALSE ELSE mBody[x]]
                 /\ mfDeleted' = mfDeleted \cup grp
       ELSE \E m \in ManifestIds :
              \* Honest sweep: per-object owner-view check (owner = None). SabotageFrozenSeqAuthority uses
              \* the frozen-seq prefix eligibility as the SOLE deletion authority, dropping the per-object
              \* owner check — so it deletes a still-live (committed) manifest body -> committed dangle.
              /\ m[1] = n /\ mBody[m] /\ sweepEligible[mPrefix[m]]
              /\ (SabotageFrozenSeqAuthority \/ owner[m] = None)
              /\ mBody' = [mBody EXCEPT ![m] = FALSE]
              /\ mfDeleted' = mfDeleted \cup {m}
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mEntries, mRef, mNs, owner, mActiveEdges,
                    journal, blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound,
                    gcPhase, roundOf, fencePos, cursor, trimBase, fenceVersion, retired, inflight,
                    wView, mfCleanup, mPrefix, sweepEligible, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* ============== catalog rows + split orphan sweep (CAS-36; inert unless EnableCatalogRows) ==============
\* The namespace row is born by a writer. Code: `CasRefLedger::namespaceLife` -> `resolveNamespaceLife`
\* (the catalog CAS that adds the row). On the INSERT and RENAME paths it runs inside `precommitAdd`, i.e.
\* AFTER `stageManifest`; FixStageAfterBirth moves it before.
WCreateNamespace(n) ==
    /\ EnableCatalogRows
    /\ ~nsRow[n] /\ nsLife[n] < MaxLife
    /\ OpIssueAny
    /\ nsRow' = [nsRow EXCEPT ![n] = TRUE]
    /\ nsLife' = [nsLife EXCEPT ![n] = @ + 1]
    /\ snapPos' = [snapPos EXCEPT ![n] = 0]   \* a new life has no checkpoint-named snapshot yet
    /\ UNCHANGED origVars
    /\ UNCHANGED attemptVars
    /\ UNCHANGED << ownLife, swCutLife, swRecheck, swSnapGone >>
    /\ UNCHANGED << stagedLife, mTok, swStep, swListed, swRowless, swFloor, swOwned, swNom, swTok, swRowlessGone >>
    /\ UNCHANGED epVars

\* An emptied namespace's row goes away. Code: `CasRefLedger::dropNamespace` (row -> `Removing`) and the GC's
\* terminal catalog removal, abstracted to one step: the sweep consumes only "row absent in the cut".
WRemoveNamespace(n) ==
    /\ EnableCatalogRows /\ EnableNsRemoval
    /\ nsRow[n]
    /\ \A m \in ManifestIds : m[1] = n => owner[m] = None
    /\ cursor[n] = Len(journal[n])
    /\ nsRow' = [nsRow EXCEPT ![n] = FALSE]
    /\ UNCHANGED origVars
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED << nsLife, stagedLife, mTok, swStep, swListed, swRowless, swFloor, swOwned, swNom, swTok, swRowlessGone >>
    /\ UNCHANGED epVars

\* The build ends and the lease floor passes it. Code: the `PartWriteTxn` leaves the active-build set (its
\* precommits abandoned first), and the next mount-lease renewal publishes `min_active_build_sequence` above
\* its `build_sequence` -- the fact `prefixEligibleUnder` reads. After this no request of the build is issued
\* (`BuildActive`).
WEndBuild(p) ==
    /\ EnableCatalogRows
    /\ ~sweepEligible[p]
    /\ \A m \in ManifestIds : mPrefix[m] = p => owner[m] \notin Builds
    \* the build's own requests have returned, and the live lease's renewal publishes the floor
    /\ EnableFenceEpochs => (opEp = 0 /\ LeaseLive(mountEpoch))
    /\ sweepEligible' = [sweepEligible EXCEPT ![p] = TRUE]
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, mActiveEdges,
                    journal, blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound,
                    gcPhase, roundOf, fencePos, cursor, trimBase, fenceVersion, retired, inflight,
                    wView, mfCleanup, mfDeleted, mPrefix, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* The writer publishes a checkpoint-named snapshot of its ref table at its committed frontier
\* (`admitSnapshotPublishUnderStateLock` -> `_snap` + `_ckpt.checkpoint_snapshot_id`). Any committed position
\* is a frontier at some moment, so the model lets the position be any later one. Only a live (rowed)
\* namespace snapshots. CAS-358 stage 2.
WSnapshot(n) ==
    /\ EnableCatalogRows /\ SnapshotView
    /\ nsRow[n]
    /\ snapPos[n] < Len(journal[n])
    /\ \E p \in (snapPos[n] + 1)..Len(journal[n]) : snapPos' = [snapPos EXCEPT ![n] = p]
    /\ UNCHANGED origVars
    /\ UNCHANGED attemptVars
    /\ UNCHANGED << ownLife, swCutLife, swRecheck, swSnapGone >>
    /\ UNCHANGED catVars

\* The split sweep page, `planManifestCursorPage` then the post-`gc/state`-CAS delete in `CasGc.cpp`
\* (PHASE 18 `orphan_sweep`). Each step is one observation. Code order: LIST, then the catalog cut
\* (`CasRefCatalog::read`), then per namespace the floor (`floorForNamespace`) and the owner view
\* (`activeManifestKeys`). FixFloorBeforeCatalog reads the floor before the catalog cut.
\* FixRecheckAfterFloor (PR #2528): the cut C stays before the floor; the catalog is read again (C') after
\* every floor read, only for candidates whose namespace was rowless at C.
SweepOrder == IF FixFloorBeforeCatalog THEN << "list", "floor", "cut", "view" >>
              ELSE IF FixRecheckAfterFloor THEN << "list", "cut", "floor", "view", "recheck" >>
              ELSE << "list", "cut", "floor", "view" >>
SwSteps == Len(SweepOrder)
SwNext == IF swStep < SwSteps THEN SweepOrder[swStep + 1] ELSE "none"
SwUnchangedExcept == << nsRow, nsLife, stagedLife, mTok, swRowlessGone, mountEpoch, fencedEp, opEp, mEpoch >>

\* `op.list(casManifestsPrefix)`: the keys present now.
GSwList ==
    /\ EnableCatalogRows /\ EnableOrphanSweep
    /\ SwNext = "list"
    /\ swListed' = { m \in ManifestIds : mBody[m] }
    /\ swStep' = swStep + 1
    /\ UNCHANGED origVars
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED SwUnchangedExcept
    /\ UNCHANGED << swRowless, swFloor, swOwned, swNom, swTok, swFloorEp, swFenced >>

\* `CasRefCatalog::read`: which namespaces have no row.
GSwCatalog ==
    /\ EnableCatalogRows /\ EnableOrphanSweep
    /\ SwNext = "cut"
    /\ swRowless' = { n \in Namespaces : ~nsRow[n] }
    /\ swStep' = swStep + 1
    /\ UNCHANGED origVars
    /\ UNCHANGED attemptVars
    /\ swCutLife' = [n \in Namespaces |-> IF nsRow[n] THEN nsLife[n] ELSE 0]
    /\ UNCHANGED << ownLife, swRecheck, snapPos, swSnapGone >>
    /\ UNCHANGED SwUnchangedExcept
    /\ UNCHANGED << swListed, swFloor, swOwned, swNom, swTok, swFloorEp, swFenced >>

\* `floorForNamespace` (the mount-lease GET) feeding `prefixEligibleUnder`: which builds have ended.
\* Under EnableFenceEpochs the read also returns the lease's writer_epoch and `gc_fenced` flag.
\* AdmissionBound: GC acts on a fence or a supersede only after every operation admitted under the
\* retired epoch has ended. This is the lease-admission assumption (request deadline shorter than the
\* wait before GC acts); FALSE drops it.
GSwFloor ==
    /\ EnableCatalogRows /\ EnableOrphanSweep
    /\ SwNext = "floor"
    /\ (EnableFenceEpochs /\ AdmissionBound) =>
           ~(opEp # 0 /\ FloorRetiresEpoch(opEp, mountEpoch, fencedEp))
    /\ swFloor' = { p \in BuildPrefixes : sweepEligible[p] }
    /\ swFloorEp' = IF EnableFenceEpochs THEN mountEpoch ELSE swFloorEp
    /\ swFenced' = IF EnableFenceEpochs THEN fencedEp ELSE swFenced
    /\ swStep' = swStep + 1
    /\ UNCHANGED origVars
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED SwUnchangedExcept
    /\ UNCHANGED << swListed, swRowless, swOwned, swNom, swTok >>

\* `activeManifestKeys` (`_ckpt` + committed-tail walk): the owner view of catalog-named namespaces.
GSwView ==
    /\ EnableCatalogRows /\ EnableOrphanSweep
    /\ SwNext = "view"
    \* ViewByCutLife: the view replays the life cut C named; an owner transition journaled under a later life
    \* of the same namespace is not in it.
    \* SnapshotView (CAS-358 stage 2): the view is the checkpoint-named snapshot plus the epoch and cursor
    \* guards (`SnapRetain`); no live owner set, no tail walk. The live view keeps the tail-removal
    \* protection (`tail_removal_targets`): a body whose -1 is unfolded is retained (CAS-310).
    /\ swOwned' = IF SnapshotView
                  THEN { m \in ManifestIds : SnapRetain(m) }
                  ELSE { m \in ManifestIds :
                           \/ (owner[m] # None /\ (ViewByCutLife => ownLife[m] = swCutLife[m[1]]))
                           \/ (~SabotageSweepUnfoldedRemoval /\ HasUnfoldedRemoval(m)) }
    /\ swStep' = swStep + 1
    /\ UNCHANGED origVars
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED SwUnchangedExcept
    /\ UNCHANGED << swListed, swRowless, swFloor, swNom, swTok, swFloorEp, swFenced >>

\* PR #2528: the post-floor `CasRefCatalog::read` (C'), taken once per page when some candidate's namespace
\* was rowless at C. A candidate whose namespace has a row in C' is retained.
GSwRecheck ==
    /\ EnableCatalogRows /\ EnableOrphanSweep
    /\ SwNext = "recheck"
    /\ swRecheck' = [n \in Namespaces |-> IF nsRow[n] THEN nsLife[n] ELSE 0]
    /\ swStep' = swStep + 1
    /\ UNCHANGED origVars
    /\ UNCHANGED attemptVars
    /\ UNCHANGED SwUnchangedExcept
    /\ UNCHANGED << swListed, swRowless, swFloor, swOwned, swNom, swTok, swFloorEp, swFenced >>
    /\ UNCHANGED << ownLife, swCutLife, snapPos, swSnapGone >>

\* The nomination rule of `planManifestCursorPage`. A rowless namespace skips the floor (the `if (catalog_entry)`
\* around `prefixEligibleUnder`), the owner view and the section-6 premise; FixFloorAll applies the floor to it.
\* The page's floor read says m's build ended: its build passed min_active in m's own epoch, or the
\* floor retires m's whole epoch (superseded, or `gc_fenced` under GcFencedEligible).
SwFloorEnded(m) ==
    IF ~EnableFenceEpochs THEN mPrefix[m] \in swFloor
    ELSE \/ (mEpoch[m] = swFloorEp /\ mPrefix[m] \in swFloor)
         \/ FloorRetiresEpoch(mEpoch[m], swFloorEp, swFenced)
SwNominable(m) ==
    IF m[1] \in swRowless
    THEN /\ FixFloorAll => SwFloorEnded(m)
         /\ FixRecheckAfterFloor => swRecheck[m[1]] = 0
    ELSE /\ SwFloorEnded(m) /\ m \notin swOwned
         /\ (FixRecheckAfterFloor /\ RecheckLifeChange) => swRecheck[m[1]] = swCutLife[m[1]]

\* The candidates' body GETs plus the `gc/state` CAS that records the nominations. The GET records the
\* token (`PersistedEtag::capture`); an absent body is skipped. The same CAS folds the nominations'
\* `orphan_source_retirements` (`CasGc.cpp` PHASE 18 -> `foldDeltasIntoGeneration`): every blob source edge
\* (m, path) the body names is retired, after the round's deltas. A later activation of m re-adds it;
\* a promote (owner move, no deltas) does not.
GSwNominate ==
    /\ EnableCatalogRows /\ EnableOrphanSweep
    /\ swStep = SwSteps
    /\ LET nom == { m \in swListed : SwNominable(m) /\ mBody[m] }
           be1 == { ed \in blobEdges : ed[1] \notin nom }
           ae1 == [m \in ManifestIds |-> IF m \in nom THEN [p \in Paths |-> NoBlob] ELSE mActiveEdges[m]]
       IN /\ swNom' = nom
          /\ blobEdges' = be1
          /\ mActiveEdges' = ae1
          /\ blobIndeg' = IndegFrom(be1, ae1)
    /\ swTok' = [m \in ManifestIds |-> IF m \in swListed /\ mBody[m] THEN mTok[m] ELSE swTok[m]]
    /\ swStep' = SwSteps + 1
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner,
                    journal, everEdged, foldSeal, completionSeal, gcRound,
                    gcPhase, roundOf, fencePos, cursor, trimBase, fenceVersion, retired, inflight,
                    wView, mfCleanup, mfDeleted, mPrefix, sweepEligible, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED SwUnchangedExcept
    /\ UNCHANGED << swListed, swRowless, swFloor, swOwned, swFloorEp, swFenced >>

\* The post-CAS delete of one nomination, with no re-check of the row, floor or owner view. FixIfMatch makes
\* it conditional on the recorded token; the manifest key is write-once, so the token cannot have changed.
GSwDelete(m) ==
    /\ EnableCatalogRows /\ EnableOrphanSweep
    /\ swStep = SwSteps + 1 /\ m \in swNom
    /\ swNom' = swNom \ {m}
    /\ IF mBody[m] /\ (FixIfMatch => mTok[m] = swTok[m])
       THEN /\ mBody' = [mBody EXCEPT ![m] = FALSE]
            /\ mfDeleted' = mfDeleted \cup {m}
            /\ swRowlessGone' = IF m[1] \in swRowless THEN swRowlessGone \cup {m} ELSE swRowlessGone
            /\ swSnapGone' = IF SnapshotView /\ m[1] \notin swRowless THEN swSnapGone \cup {m} ELSE swSnapGone
       ELSE UNCHANGED << mBody, mfDeleted, swRowlessGone, swSnapGone >>
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mEntries, mRef, mNs, owner, mActiveEdges,
                    journal, blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound,
                    gcPhase, roundOf, fencePos, cursor, trimBase, fenceVersion, retired, inflight,
                    wView, mfCleanup, mPrefix, sweepEligible, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED << ownLife, swCutLife, swRecheck, snapPos >>
    /\ UNCHANGED << nsRow, nsLife, stagedLife, mTok, swStep, swListed, swRowless, swFloor, swOwned, swTok >>
    /\ UNCHANGED epVars

\* The page ends; the next page starts from fresh observations.
GSwFinish ==
    /\ EnableCatalogRows /\ EnableOrphanSweep
    /\ swStep = SwSteps + 1 /\ swNom = {}
    /\ swStep' = 0
    /\ swListed' = {} /\ swRowless' = {} /\ swFloor' = {} /\ swOwned' = {}
    /\ swTok' = [m \in ManifestIds |-> 0]
    /\ swFloorEp' = 0 /\ swFenced' = {}
    /\ UNCHANGED origVars
    /\ UNCHANGED attemptVars
    /\ swCutLife' = [n \in Namespaces |-> 0] /\ swRecheck' = [n \in Namespaces |-> 0]
    /\ UNCHANGED << ownLife, snapPos, swSnapGone >>
    /\ UNCHANGED << nsRow, nsLife, stagedLife, mTok, swNom, swRowlessGone >>
    /\ UNCHANGED << mountEpoch, fencedEp, opEp, mEpoch >>

\* ---- mount epochs, fence-out, remount, admitted operations (inert unless EnableFenceEpochs) ----
\* The writer admits an operation (an INSERT's `PartWriteTxn`) under the live lease of its epoch.
\* Code: `CasRequests::admit` -> `Fence::admit(generation, needed_ms)`. One operation at a time.
WAdmitOp ==
    /\ EnableFenceEpochs
    /\ opEp = 0 /\ LeaseLive(mountEpoch)
    /\ opEp' = mountEpoch
    /\ UNCHANGED origVars
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED << nsRow, nsLife, stagedLife, mTok, swStep, swListed, swRowless, swFloor, swOwned, swNom, swTok,
                    swRowlessGone, mountEpoch, fencedEp, mEpoch, swFloorEp, swFenced >>

\* The operation ends: its last request returned or failed. No further request of it is issued.
WResolveOp ==
    /\ EnableFenceEpochs
    /\ opEp # 0
    /\ opEp' = 0
    /\ UNCHANGED origVars
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED << nsRow, nsLife, stagedLife, mTok, swStep, swListed, swRowless, swFloor, swOwned, swNom, swTok,
                    swRowlessGone, mountEpoch, fencedEp, mEpoch, swFloorEp, swFenced >>

\* GC fences out the current mount epoch: `computeHeartbeatFloor`'s fence-out `readModifyWrite`
\* (`gc_fenced = true`, body otherwise kept). New operations of the epoch are refused; one already
\* admitted is not stopped by the store.
GFence ==
    /\ EnableFenceEpochs
    /\ mountEpoch \notin fencedEp
    /\ fencedEp' = fencedEp \cup {mountEpoch}
    /\ UNCHANGED origVars
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED << nsRow, nsLife, stagedLife, mTok, swStep, swListed, swRowless, swFloor, swOwned, swNom, swTok,
                    swRowlessGone, mountEpoch, opEp, mEpoch, swFloorEp, swFenced >>

\* A superseding remount: `claimMountAwaitingExpiry` takes the lease with writer_epoch + 1. The old
\* process may still hold an operation admitted under the old epoch. `sweepEligible` keeps the old
\* epoch's ended builds: the new epoch's builds use fresh prefixes, which the single manifest instance
\* of the epoch configs never stages (resetting it would wrongly revive an ended old-epoch build).
WRemount ==
    /\ EnableFenceEpochs /\ EnableRemount
    /\ mountEpoch < MaxEpoch
    /\ mountEpoch' = mountEpoch + 1
    /\ UNCHANGED origVars
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED << nsRow, nsLife, stagedLife, mTok, swStep, swListed, swRowless, swFloor, swOwned, swNom, swTok,
                    swRowlessGone, fencedEp, opEp, mEpoch, swFloorEp, swFenced >>

\* Mutable per-ref payload update: changes only mutable payload — NO owner transition, NO blob delta,
\* NO id change (MutablePayloadNotReachability). Modeled as a no-op stutter on every reachability var,
\* touching only an unmodeled payload. SabotageMutableAsReachability mints reachability: it emits a
\* spurious blob decrement (drops a folded edge) for a committed manifest, hiding a real transition.
WMutableUpdate(m) ==
    /\ EnableMutablePayload
    /\ owner[m] \in Refs
    /\ IF SabotageMutableAsReachability
       THEN /\ EdgesFor(m) # {}
            /\ LET be1 == blobEdges \ EdgesFor(m)
                   ae1 == [mActiveEdges EXCEPT ![m] = [p \in Paths |-> NoBlob]] IN
               /\ blobEdges' = be1
               /\ mActiveEdges' = ae1
               /\ blobIndeg' = IndegFrom(be1, ae1)
       ELSE /\ blobEdges' = blobEdges /\ mActiveEdges' = mActiveEdges /\ blobIndeg' = blobIndeg
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, journal,
                    everEdged, foldSeal, completionSeal, gcRound, gcPhase, roundOf, fencePos,
                    cursor, trimBase, fenceVersion, retired, inflight, wView, mfCleanup, mfDeleted,
                    mPrefix, sweepEligible, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* ---- Phase 2: token-diff discovery (spec §Discovery; the rev.15 token split) — RETIRED ----
\* Never adopted: no production seam skips the fold-discovery read on a LIST-derived token match. The
\* landed intake design instead keeps that read unconditional (the exact-key GET at the durable cursor
\* is itself the frontier proof of "nothing new"), because a hot LIST is untrusted for a correctness
\* decision — it may only offer candidates, diagnostics, or garbage nominations, never elide a read this
\* premise treats as safe to skip. `EnableTokenDiff`/`TokenObservable`/`GDiscoverSkip`/`GDiscoverRead` and
\* their two Sabotage* controls stay as a historical negative-space record (no active config sets
\* `EnableTokenDiff = TRUE` any longer); the four configs that once exercised this arm are removed.
\* The token-diff skip CLAIMS a shard's fold coverage WITHOUT reading its body: it advances the durable
\* fold cursor to the journal end (the shard is declared "covered this round") while emitting NO source
\* edges and NOT re-sealing foldedTok. This is exactly the "elide the body read / re-fold" of §Discovery.
\* A shard is skippable iff LIST surfaces a token (TokenObservable) AND the observed listed token equals
\* the persisted folded token (listedTok[n] = foldedTok[n]). When that guard holds the shard is UNCHANGED
\* since the last fold (no owner transition advanced listedTok, so the journal did not grow), hence the
\* cursor is already at the journal end and the skip is a true no-op — it folds nothing because there is
\* nothing left to fold. The cursor jump only ever has teeth on a CHANGED shard, which the equality guard
\* forbids on the honest path.
\*
\* The negative control SabotageSkipChangedShard DROPS the equality guard, so the skip may fire on a shard
\* whose listed token advanced past the folded token (listedTok[n] # foldedTok[n]) — i.e. with unfolded
\* owner transitions still in the journal. Claiming coverage then jumps the cursor PAST those unfolded
\* activations without ever emitting their +1 source edges (the SabotageCutOverclaim failure mode reached
\* through token-diff): the newly-committed manifest's blobs look in-degree 0 and GC over-deletes them ->
\* INV_NO_DANGLE. This is what proves the skip rule unsafe unless gated by listedTok = foldedTok.
\*
\* The skip governs ONLY the body read / re-fold cursor; it does NOT touch the fence (the all-shard fence
\* is orthogonal and still fences every shard every round, GFenceShard).
\* ---- watermark-dead live precommit: the dangling-precommit manifest orphan (SkipParksDeadPrecommit) ----
\* The DEATH FACT. A precommit is dead by the namespace watermark once GC has advanced the round barrier
\* over its namespace (some completed fence exists for n) — the model's abstraction of "other builds
\* retiring advance min_active past this precommit's build_sequence." This is the SAME durable-watermark
\* fact reclaimAbandonedPrecommit/prefixEligible use in the C++ (control #9); it is INDEPENDENT of the
\* lingering binding (an abandoned precommit stays owner \in Builds while its build is proven dead). The
\* model's other watermark fact, sweepEligible, is binding-coupled (GMarkSweepEligible requires every
\* binding in the prefix already removed), so it cannot express a still-bound dead precommit — hence the
\* death fact is keyed on the fence barrier, which CAN hold while owner[m] \in Builds.
BuildDead(n, m) == \E r \in 1..MaxRound : fenceVersion[r][n] > 0
\* A shard (root-shard = namespace n) holds a LIVE precommit binding (un-removed, un-promoted, body
\* present) whose build the watermark has already proven dead — the exact orphan reclaimAbandonedPrecommit
\* must reclaim. This is the fact the fix consults before letting discover Skip a token-stable shard.
HasDeadLivePrecommit(n) ==
    \E m \in ManifestIds :
        /\ m[1] = n
        /\ owner[m] \in Builds             \* still a precommit owner (never promoted/removed)
        /\ mBody[m]                         \* body present (classification 1, skip-eligible), not the clamped-4 path
        /\ BuildDead(n, m)                  \* the fence-barrier death fact (see BuildDead above); the C++ side keys reclaim/guard on the analogous durable-watermark predicate isPrecommitDead/prefixEligible
\* A token-stable shard is skip-eligible ONLY when it does not hold a live precommit the watermark has
\* already proven dead — forcing a re-Read so reclaimAbandonedPrecommit can run. SabotageSkipParksDeadPrecommit
\* DROPS this conjunct = the shipped bug (the static shard is parked forever and its dead precommit is never
\* reclaimed). The SabotageSkipChangedShard disjunct isolates the OTHER token-diff sabotage: when that control
\* is on, CanSkipShard degenerates EXACTLY to the pre-existing guard so that sabotage's counterexample is
\* preserved byte-for-byte.
CanSkipShard(n) ==
    /\ (listedTok[n] = foldedTok[n] \/ SabotageSkipChangedShard)
    /\ (SabotageSkipParksDeadPrecommit \/ SabotageSkipChangedShard \/ ~HasDeadLivePrecommit(n))

GDiscoverSkip(n) ==
    /\ EnableTokenDiff
    /\ TokenObservable
    /\ CanSkipShard(n)
    \* Claim coverage to the journal end WITHOUT folding the body. On the honest path (listedTok =
    \* foldedTok) the shard is unchanged since the last fold, so cursor is already at Len(journal) and
    \* this is a harmless no-op (the skip elides only the I/O of re-reading already-folded bytes). Under
    \* SabotageSkipChangedShard it may jump the cursor PAST unfolded activations (cut-overclaim) -> dangle.
    /\ cursor' = [cursor EXCEPT ![n] = Len(journal[n])]
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, mActiveEdges,
                    journal, blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound, gcPhase,
                    roundOf, fencePos, trimBase, fenceVersion, retired, inflight, wView,
                    mfCleanup, mfDeleted, mPrefix, sweepEligible, extraShared, listedTok, foldedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* The body read + fold-seal write. Always legal (fail-closed to a read). The FOLD-SEAL WRITE is the
\* ONLY thing that advances the persisted folded token, bringing foldedTok[n] up to the listed token
\* observed at fold time so a later round may skip. Discovery itself never advances foldedTok — only
\* this seal write does. The fold of the journal records it covers is the existing GFoldTransition; this
\* action models ONLY the fold-seal folded-token write that follows a caught-up read, leaving the edge
\* fold (cursor/edges/blobIndeg) to GFoldTransition. Sealing only when the fold has actually caught up
\* (cursor at the journal end) keeps foldedTok an HONEST record of what was folded — never a claim that
\* outruns the deltas, which is what the skip guard then relies on.
GDiscoverRead(n) ==
    /\ EnableTokenDiff
    /\ cursor[n] = Len(journal[n])                       \* the body read folded through the journal end (GFoldTransition caught up)
    /\ foldedTok' = [foldedTok EXCEPT ![n] = listedTok[n]]
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, mActiveEdges,
                    journal, blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound, gcPhase,
                    roundOf, fencePos, cursor, trimBase, fenceVersion, retired, inflight, wView,
                    mfCleanup, mfDeleted, mPrefix, sweepEligible, extraShared, listedTok, foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* The fold-visit reclaim of a dead abandoned precommit (reclaimAbandonedPrecommit). It runs ONLY on a
\* Read visit — i.e. when discover does NOT Skip the shard (~CanSkipShard): the Read path is what calls
\* reclaimAbandonedPrecommit before readShard. Its EFFECT is exactly WAbandonPrecommit's (owner: bld ->
\* None, a removal event, listed-token bump) — reclaim IS an abandon — so it introduces NO new reachable
\* state (every GReclaimDeadPrecommit step is a WAbandonPrecommit step); the extra guards only restrict WHEN
\* it fires. Under the fix the shard holding a watermark-dead live precommit is force-Read (~CanSkipShard
\* holds), so weak fairness drives this reclaim and the manifest drains. Under SabotageSkipParksDeadPrecommit
\* the token-stable shard stays skip-eligible (CanSkipShard holds), this action is DISABLED, and the dead
\* precommit is parked forever -> LiveDeadPrecommitReclaimed is violated. Gated on EnableTokenDiff so it is
\* provably inert (never enabled) in every pre-token-diff stage.
GReclaimDeadPrecommit(m) ==
    /\ EnableTokenDiff
    /\ mBody[m]
    /\ BuildDead(m[1], m)
    /\ ~CanSkipShard(m[1])
    /\ WAbandonPrecommit(m)

\* GScatterDelta(n, s): the MAPPER. Consume the next unfolded journal[n] record at cursor[n] and apply
\* the paired old/new-binding deltas. It performs the SAME journal fold as GFoldTransition (edges,
\* mActiveEdges, blobIndeg, mfCleanup, cursor) and additionally scatters the deltas into shardIndeg by
\* target shard (BlobShard): +1 for a NewEdge, -1 for an OldEdge; an owner move (equal old/new
\* manifest_ref) contributes none. SabotageCrossShardDisplacement drops the old-binding -1 deltas.
GScatterDelta(n, s) ==
    /\ EnableSharding
    /\ cursor[n] < Len(journal[n])
    /\ LET e == journal[n][cursor[n] + 1] IN
       /\ ~LiveMissingBodyPrecommit(e)
       /\ LET
            mo == IF e.old # {} THEN TheM(e.old) ELSE TheM(e.new)
            mn == IF e.new # {} THEN TheM(e.new) ELSE TheM(e.old)
            committedActivation == IsActivation(e) /\ owner[mn] \in Refs
            actMap == IF mBody[mn] /\ BodyValid(mn) THEN mEntries[mn] ELSE [p \in Paths |-> NoBlob]
            canDecrement == mBody[mo]
            aeRem == IF IsRemoval(e) /\ canDecrement THEN [mActiveEdges EXCEPT ![mo] = [p \in Paths |-> NoBlob]] ELSE mActiveEdges
            beRem == IF IsRemoval(e) /\ canDecrement THEN blobEdges \ EdgesFor(mo) ELSE blobEdges
            ae1 == IF IsActivation(e) THEN [aeRem EXCEPT ![mn] = actMap] ELSE aeRem
            be1 == IF IsActivation(e) THEN beRem \cup { <<mn, p>> : p \in {q \in Paths : actMap[q] \in Blobs} } ELSE beRem
            \* the OLD-binding blobs whose -1 the sabotage drops (the displaced old targets):
            dispBlobs == IF IsRemoval(e) /\ canDecrement THEN BlobsOf(mEntries[mo]) ELSE {}
          IN
            /\ mActiveEdges' = ae1
            /\ blobEdges' = be1
            /\ blobIndeg' = IndegFrom(be1, ae1)
            /\ shardIndeg' = IF SabotageCrossShardDisplacement
                             THEN ShardIndegSab(be1, ae1, dispBlobs)
                             ELSE ShardIndegFrom(be1, ae1)
            /\ mfCleanup' = IF IsRemoval(e) THEN mfCleanup \cup {mo} ELSE mfCleanup
            /\ everEdged' = IF IsActivation(e) THEN everEdged \cup {mn} ELSE everEdged
    /\ cursor' = [cursor EXCEPT ![n] = @ + 1]
    /\ foldSeal' = [foldSeal EXCEPT ![gcRound].foldedCursor[n] = cursor'[n]]
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, journal,
                    completionSeal, gcRound, gcPhase, roundOf, fencePos, trimBase, fenceVersion,
                    retired, inflight, wView, mfDeleted, mPrefix, sweepEligible, extraShared,
                    listedTok, foldedTok, foldTok, prevFencePos, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* GReduceShard(l, s): the REDUCER. Leader l owning shard s (ReducerOwns) folds its shard's deltas —
\* a work-dedup no-op on shardIndeg (the deltas were already scattered); its only job is to assert that
\* a DIFFERENT leader may own a DIFFERENT shard concurrently (the disjoint-ownership concurrency story).
\* Modeled as a stutter that requires ownership, so two leaders reducing two shards do not conflict.
GReduceShard(l, s) ==
    /\ EnableSharding
    /\ ReducerOwns(l, s)
    /\ UNCHANGED vars

\* GCoordFence(l): the ONE coordinator owns the single GLOBAL fence (coordFence, a per-root-shard map).
\* The honest path records EVERY namespace's current journal end in ONE atomic global fence, so a publish
\* into ANY root shard is captured before any recheck/delete. SabotageReducerOwnsFence lets a TARGET
\* REDUCER write only ITS OWN shard's namespace into coordFence (an independent per-shard fence), leaving
\* every other namespace's coordFence STALE-LOW. A publish into one of those stale root shards then races
\* past the missing global fence: ShardedFenceOK passes against the stale-low coordFence before the fold
\* consumed the racing publish, and GC over-deletes a blob the freshly-committed cross-shard ref still
\* references -> INV_NO_DANGLE. (The reducer fences only the root shard whose target shard it owns.)
GCoordFence(l) ==
    /\ EnableSharding
    /\ gcPhase[l] \in {"fencing", "fenced"}
    /\ IF SabotageReducerOwnsFence
       THEN \* a target reducer advances coordFence for only ONE namespace (its own root shard), leaving
            \* the rest stale-low — there is NO single coordinator owning the whole-universe fence.
            \E n \in Namespaces : coordFence' = [coordFence EXCEPT ![n] = Len(journal[n])]
       ELSE \* the single coordinator records EVERY root shard's journal end in one global fence, and ONLY
            \* after the fold has caught up on every namespace (so the recorded fence never outruns the fold):
            /\ \A n \in Namespaces : cursor[n] = Len(journal[n])
            /\ coordFence' = [n \in Namespaces |-> Len(journal[n])]
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, mActiveEdges,
                    journal, blobIndeg, blobEdges, everEdged, foldSeal, completionSeal, gcRound, gcPhase,
                    roundOf, fencePos, cursor, trimBase, fenceVersion, retired, inflight, wView,
                    mfCleanup, mfDeleted, mPrefix, sweepEligible, extraShared, listedTok, foldedTok,
                    foldTok, prevFencePos, shardIndeg, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* GCoordSeal(l): the SINGLE input seal gates internal products + adoption — every shard's product
\* durable + cleanup bundles durable BEFORE adoption. The retired-token view stays gated on
\* ViewableRound, NOT this seal. The honest single coordinator seals (marks the round adoptable) ONLY
\* once the global fence covers EVERY root shard (coordFence[n] >= journal end for all n). Under
\* SabotageReducerOwnsFence a TARGET REDUCER seals from its OWN shard alone — it requires only ONE
\* namespace's fence to be complete, leaving the rest of coordFence stale-low while declaring the round
\* adoptable, so GRecheckDelete proceeds over a root shard the global fence never covered -> dangle.
GCoordSeal(l) ==
    /\ EnableSharding
    /\ gcPhase[l] = "fenced"
    /\ IF SabotageReducerOwnsFence
       THEN \E n \in Namespaces : coordFence[n] >= Len(journal[n])   \* seal from ONE shard's fence alone
       ELSE \A n \in Namespaces : coordFence[n] >= Len(journal[n])   \* the global fence covers every root shard
    /\ completionSeal' = [completionSeal EXCEPT ![roundOf[l]].adoptable = TRUE]
    /\ UNCHANGED << present, tokOf, nextTok, deadTok, mBody, mEntries, mRef, mNs, owner, mActiveEdges,
                    journal, blobIndeg, blobEdges, everEdged, foldSeal, gcRound, gcPhase,
                    roundOf, fencePos, cursor, trimBase, fenceVersion, retired, inflight, wView,
                    mfCleanup, mfDeleted, mPrefix, sweepEligible, extraShared, listedTok, foldedTok,
                    foldTok, prevFencePos, shardIndeg, coordFence, reducerOwner, storedTok >>
    /\ UNCHANGED attemptVars
    /\ UNCHANGED prVars
    /\ UNCHANGED catVars

\* ============================ attempt-scoping (self-contained) ============================
\* A SELF-CONTAINED attempt-bookkeeping layer. Every action below holds origVars UNCHANGED, so it
\* perturbs none of the existing safety machinery; it is gated on AttemptActive, so when both flags
\* are FALSE these actions never fire and the new vars stay at their zero init (provably inert).

\* Mint a fresh attempt id for round r and record its artifacts (a candidate fold by some leader).
\* Multiple leaders may mint candidates for the same round. Gated on AttemptActive; inert otherwise.
GMintAttempt(r) ==
    /\ AttemptActive
    /\ attemptSeq < MaxAttempt
    /\ attemptSeq' = attemptSeq + 1
    /\ sealAt'    = [sealAt    EXCEPT ![r] = @ \cup {attemptSeq'}]
    /\ retiredAt' = [retiredAt EXCEPT ![r] = @ \cup {attemptSeq'}]
    /\ UNCHANGED << adopted, attViewable >>
    /\ UNCHANGED origVars
    /\ UNCHANGED catVars
    /\ UNCHANGED prVars

\* Adopt a minted candidate a for round r (the lease-guarded CAS #1). Exactly one attempt is adopted per
\* round; ONLY the adopted attempt becomes viewable. Fires in BOTH the fix and the sabotage worlds.
GAdopt(r, a) ==
    /\ AttemptActive
    /\ adopted[r] = 0
    /\ a \in sealAt[r]
    /\ adopted'     = [adopted     EXCEPT ![r] = a]
    /\ attViewable' = [attViewable EXCEPT ![r] = {a}]
    /\ UNCHANGED << attemptSeq, sealAt, retiredAt >>
    /\ UNCHANGED origVars
    /\ UNCHANGED catVars
    /\ UNCHANGED prVars

\* A deposed leader holding a STALE (non-adopted) minted attempt a writes its artifacts for round r.
\* FIX (EnableAttemptScoping): it stays attempt-scoped — NEVER added to attViewable (invisible).
\* SABOTAGE (SabotageDeposedLeaderWritesFinalGen): it writes the shared/final slot -> a NON-ADOPTED
\* attempt becomes viewable (the wedge/divergence bug).
GDeposedFinalWrite(r, a) ==
    /\ AttemptActive
    /\ adopted[r] # 0
    /\ a \in 1..MaxAttempt
    /\ a # adopted[r]
    /\ a <= attemptSeq            \* a was actually minted (a real prior candidate)
    /\ sealAt'    = [sealAt    EXCEPT ![r] = @ \cup {a}]
    /\ retiredAt' = [retiredAt EXCEPT ![r] = @ \cup {a}]
    /\ attViewable' = IF SabotageDeposedLeaderWritesFinalGen
                      THEN [attViewable EXCEPT ![r] = @ \cup {a}]
                      ELSE attViewable
    /\ UNCHANGED << attemptSeq, adopted >>
    /\ UNCHANGED origVars
    /\ UNCHANGED catVars
    /\ UNCHANGED prVars

Init ==
    /\ present = [b \in Blobs |-> FALSE]
    /\ tokOf = [b \in Blobs |-> 0]
    /\ nextTok = [b \in Blobs |-> 1]
    /\ deadTok = [b \in Blobs |-> {}]
    /\ mBody = [m \in ManifestIds |-> FALSE]
    /\ mEntries = [m \in ManifestIds |-> [p \in Paths |-> NoBlob]]
    /\ mRef = [m \in ManifestIds |-> m]      \* body self-ref equals id until sabotaged
    /\ mNs = [m \in ManifestIds |-> m[1]]    \* body self-ns equals owning ns until sabotaged
    /\ owner = [m \in ManifestIds |-> None]
    /\ mActiveEdges = [m \in ManifestIds |-> [p \in Paths |-> NoBlob]]
    /\ journal = [n \in Namespaces |-> << >>]
    /\ blobIndeg = [b \in Blobs |-> 0]
    /\ blobEdges = {}
    /\ everEdged = {}
    \* foldSeal: per-round fold classification + folded_cursor (the SabotageCutOverclaim defense — a
    \* cut may not outrun the deltas it claims to cover):
    /\ foldSeal = [r \in 0..MaxRound |-> [classified |-> {}, foldedCursor |-> [n \in Namespaces |-> 0]]]
    \* completionSeal: per-round fence positions, recheck status, delete outcomes, trim base, adoptable:
    /\ completionSeal = [r \in 0..MaxRound |-> [fenced |-> {}, rechecked |-> {}, deleted |-> {}, adoptable |-> FALSE]]
    /\ gcRound = 0
    /\ gcPhase = [l \in Leaders |-> "idle"]
    /\ roundOf = [l \in Leaders |-> 0]
    /\ fencePos = [n \in Namespaces |-> 0]
    /\ cursor = [n \in Namespaces |-> 0]
    /\ trimBase = [n \in Namespaces |-> 0]
    /\ fenceVersion = [r \in 0..MaxRound |-> [n \in Namespaces |-> 0]]
    /\ retired = {}
    /\ inflight = {}
    /\ wView = [w \in Writers |-> 0]
    /\ mfCleanup = {}
    /\ mfDeleted = {}
    /\ mPrefix \in [ManifestIds -> BuildPrefixes]   \* each manifest belongs to one build-prefix (any assignment)
    /\ sweepEligible = [p \in BuildPrefixes |-> FALSE]   \* per-prefix eligibility from a durable watermark fact
    /\ extraShared = {}
    \* Phase 2: a fresh pool has a zero live listed token and no folded token (the rev.15 token split):
    /\ listedTok = [n \in Namespaces |-> 0]
    /\ foldedTok = [n \in Namespaces |-> 0]
    \* Phase 3: a fresh pool has a zero abstract folded token and no recorded parent fence position:
    /\ foldTok = [n \in Namespaces |-> 0]
    /\ prevFencePos = [n \in Namespaces |-> 0]
    \* Phase 4: per-shard in-degree starts all 0; the single global fence starts 0; each shard gets a
    \* FIXED owner leader (a deterministic CHOOSE). Inert when EnableSharding=FALSE (never written).
    /\ shardIndeg = [s \in Shards |-> [b \in Blobs |-> 0]]
    /\ coordFence = [n \in Namespaces |-> 0]
    /\ reducerOwner = [s \in Shards |-> FixedShardOwner(s)]
    \* Phase 5: no token has been observed/sealed yet; inert (all 0) unless EnableRetireTokenSource:
    /\ storedTok = [b \in Blobs |-> 0]
    \* attempt-scoping: no attempts minted/adopted yet; inert (empty) unless AttemptActive:
    /\ attemptSeq = 0
    /\ adopted = [r \in 0..MaxRound |-> 0]
    /\ sealAt = [r \in 0..MaxRound |-> {}]
    /\ retiredAt = [r \in 0..MaxRound |-> {}]
    /\ attViewable = [r \in 0..MaxRound |-> {}]
    \* catalog rows + split sweep: no namespace has a row, nothing staged, no page in progress:
    /\ nsRow = [n \in Namespaces |-> FALSE]
    /\ nsLife = [n \in Namespaces |-> 0]
    /\ stagedLife = [m \in ManifestIds |-> 0]
    /\ mTok = [m \in ManifestIds |-> 0]
    /\ swStep = 0
    /\ swListed = {} /\ swRowless = {} /\ swFloor = {} /\ swOwned = {} /\ swNom = {}
    /\ swTok = [m \in ManifestIds |-> 0]
    /\ swRowlessGone = {}
    /\ mountEpoch = 1
    /\ fencedEp = {}
    /\ opEp = 0
    /\ mEpoch = [m \in ManifestIds |-> 0]
    /\ swFloorEp = 0
    /\ swFenced = {}
    /\ ownLife = [m \in ManifestIds |-> 0]
    /\ swCutLife = [n \in Namespaces |-> 0]
    /\ swRecheck = [n \in Namespaces |-> 0]
    /\ snapPos = [n \in Namespaces |-> 0]
    /\ swSnapGone = {}

TypeOK ==
    /\ extraShared \in SUBSET ManifestIds
    /\ present \in [Blobs -> BOOLEAN]
    /\ tokOf \in [Blobs -> 0..MaxToken]
    /\ owner \in [ManifestIds -> Refs \cup Builds \cup {None}]
    /\ mBody \in [ManifestIds -> BOOLEAN]
    /\ mEntries \in [ManifestIds -> [Paths -> Blobs \cup {NoBlob}]]
    /\ blobEdges \in SUBSET (ManifestIds \X Paths)
    /\ blobIndeg \in [Blobs -> 0..(Cardinality(ManifestIds) * Cardinality(Paths))]
    /\ cursor \in [Namespaces -> 0..MaxLog]
    /\ trimBase \in [Namespaces -> 0..MaxLog]
    /\ foldSeal \in [0..MaxRound -> [classified : SUBSET ManifestIds, foldedCursor : [Namespaces -> 0..MaxLog]]]
    /\ completionSeal \in [0..MaxRound -> [fenced : SUBSET Namespaces, rechecked : SUBSET Blobs, deleted : SUBSET Blobs, adoptable : BOOLEAN]]
    /\ mPrefix \in [ManifestIds -> BuildPrefixes]
    /\ sweepEligible \in [BuildPrefixes -> BOOLEAN]
    /\ listedTok \in [Namespaces -> 0..MaxToken]
    /\ foldedTok \in [Namespaces -> 0..MaxToken]
    /\ foldTok \in [Namespaces -> 0..MaxToken]
    /\ prevFencePos \in [Namespaces -> 0..MaxLog]
    /\ shardIndeg \in [Shards -> [Blobs -> 0..(Cardinality(ManifestIds) * Cardinality(Paths))]]
    /\ coordFence \in [Namespaces -> 0..MaxLog]
    /\ reducerOwner \in [Shards -> Leaders]
    /\ storedTok \in [Blobs -> 0..MaxToken]
    /\ attemptSeq \in 0..MaxAttempt
    /\ adopted \in [0..MaxRound -> 0..MaxAttempt]
    /\ sealAt \in [0..MaxRound -> SUBSET (1..MaxAttempt)]
    /\ retiredAt \in [0..MaxRound -> SUBSET (1..MaxAttempt)]
    /\ attViewable \in [0..MaxRound -> SUBSET (1..MaxAttempt)]
    /\ nsRow \in [Namespaces -> BOOLEAN]
    /\ nsLife \in [Namespaces -> 0..MaxLife]
    /\ stagedLife \in [ManifestIds -> 0..MaxLife]
    /\ mTok \in [ManifestIds -> 0..1]
    /\ swStep \in 0..6
    /\ swListed \in SUBSET ManifestIds /\ swNom \in SUBSET ManifestIds /\ swOwned \in SUBSET ManifestIds
    /\ swRowless \in SUBSET Namespaces /\ swFloor \in SUBSET BuildPrefixes
    /\ swTok \in [ManifestIds -> 0..1]
    /\ swRowlessGone \in SUBSET ManifestIds
    /\ mountEpoch \in 1..MaxEpoch
    /\ fencedEp \in SUBSET (1..MaxEpoch)
    /\ opEp \in 0..MaxEpoch
    /\ mEpoch \in [ManifestIds -> 0..MaxEpoch]
    /\ swFloorEp \in 0..MaxEpoch
    /\ swFenced \in SUBSET (1..MaxEpoch)
    /\ ownLife \in [ManifestIds -> 0..MaxLife]
    /\ swCutLife \in [Namespaces -> 0..MaxLife]
    /\ swRecheck \in [Namespaces -> 0..MaxLife]
    /\ snapPos \in [Namespaces -> 0..MaxLog]
    /\ swSnapGone \in SUBSET ManifestIds

INV_JOURNAL_COVERAGE == \A n \in Namespaces : trimBase[n] <= cursor[n]

\* once a body is staged for an instance id, no DIFFERENT body lineage rebinds it (self-ref stays = id):
NoManifestIdReuse ==
    \A m \in ManifestIds : mBody[m] => (mRef[m] = m \/ SabotageAcceptRefMismatch)
RefMatchesBody == \A m \in ManifestIds : (mBody[m] /\ owner[m] # None) => mRef[m] = m
ManifestNamespaceMatches == \A m \in ManifestIds : (mBody[m] /\ owner[m] # None) => mNs[m] = m[1]
INV_NO_RETURN == \A b \in Blobs : present[b] => tokOf[b] \notin deadTok[b]

\* Phase 5: every retired entry's token (sourced from the seal-time storedTok under EnableRetireTokenSource)
\* NEVER EXCEEDS the blob's current head token. storedTok[b] is sealed FROM tokOf[b] at fold time, and
\* tokOf[b] is monotone (WUploadBlob only ever mints a higher token, never wraps), so a retired entry's
\* stored-sourced token e.t is always <= the present head tokOf[e.b]. This is EXACTLY the safety thesis of
\* the optimization: a stale stored token can only UNDER-match the exact-token delete (it stays strictly
\* below a re-incarnated head, sparing the live bytes — safe) and can NEVER match a re-incarnated object's
\* higher head (the over-delete SabotageStaleTokenOverDelete forces, which violates INV_NO_LOSS by deleting
\* live referenced bytes).
RetireTokenSourceComplete ==
    EnableRetireTokenSource => \A e \in retired : e.t <= tokOf[e.b]

\* ---- ownership / dangle invariants (spec §Safety Invariants) ----
\* Each visible ManifestId has at most one structural committed owner: no two committed refs share a
\* manifest (extraShared empty), and no ref names two manifests. (Builds may legitimately appear on
\* multiple precommits.) SabotageTwoOwners populates extraShared and is flagged directly.
SingleManifestOwner ==
    /\ extraShared = {}
    /\ \A m1, m2 \in ManifestIds :
        (owner[m1] # None /\ owner[m1] = owner[m2] /\ m1 # m2) => owner[m1] \in Builds
\* BUG 1 (promote-over-committed): a ref owns AT MOST ONE committed manifest. The WPromote /
\* WPublishCommitted RefFreeFor guard maintains this; the shipped C++ promote diverged by not enforcing
\* it (silent overwrite -> two committed bindings for one ref -> the old manifest T_old is leaked). This
\* invariant makes the property TLC-checked so the model is a regression gate for the C++ fail-close fix.
AtMostOneCommittedManifestPerRef ==
    \A r \in Refs : Cardinality({m \in ManifestIds : owner[m] = r}) <= 1
CommittedManifestBodyRequired ==
    \A m \in ManifestIds : (owner[m] \in Refs) => (mBody[m] /\ BodyValid(m))
PrecommitMayReferenceMissingManifest == TRUE   \* witnessed reachable, not an invariant to hold
\* Every blob actually emitted as an active edge of a committed manifest is present and live.
CommittedNoMissingBlob ==
    \A m \in ManifestIds : (owner[m] \in Refs) =>
        (\A b \in BlobsOf(mActiveEdges[m]) : present[b] /\ ~CondemnedTok(b, tokOf[b]))
\* Every blob a committed manifest names stays present, whether or not its body does. Isolates blob
\* loss (a retired source edge) from body loss (`NoCommittedDangle` checks both, body first).
INV_COMMITTED_BLOBS_PRESENT ==
    \A m \in ManifestIds : (owner[m] \in Refs) => (\A b \in BlobsOf(mEntries[m]) : present[b])
NoCommittedDangle ==
    \A m \in ManifestIds : (owner[m] \in Refs) => (mBody[m] /\ \A b \in BlobsOf(mEntries[m]) : present[b])
INV_NO_DANGLE == NoCommittedDangle
\* Blobs reachable from a committed ref OR from a SHARED second owner (#2 extraShared) — both must
\* keep their blobs present; a manifest shared across owners but tracked by only one loses blobs when
\* the tracked owner is dropped.
ReachableBlobs == UNION { BlobsOf(mEntries[m]) :
                           m \in {x \in ManifestIds : (owner[x] \in Refs \/ x \in extraShared) /\ mBody[x]} }
INV_NO_LOSS == \A b \in ReachableBlobs : present[b]

\* ---- Phase 4: sharded-reducer invariants ----
\* Per-target-shard in-degree equals the active-edge count of each blob in its OWNING shard, and is 0
\* for blobs that do not belong to the shard (disjoint coverage). Reuses the SAME ActiveEdgeCount the
\* single-shard accounting uses, so the sharded fold is held to the exact same in-degree truth.
ShardedInDegreeMatchesActiveManifests ==
    EnableSharding => (\A b \in Blobs : shardIndeg[BlobShard(b)][b] = ActiveEdgeCount(b))
\* A recheck/delete was issued for a blob in shard s this round (a delete is in flight for it).
RecheckDeleteIssued(s) == \E d \in inflight : BlobShard(d.b) = s
\* Whenever ANY shard has issued a recheck/delete, the SINGLE coordinator's global fence must already
\* cover the whole fence universe — a per-shard reducer must NOT have driven the delete off a partial
\* (per-shard) fence. This is the single-coordinator-owns-the-global-fence rule.
\* Whenever ANY shard has issued a recheck/delete, the fold must have provably reached the SINGLE
\* coordinator's recorded global fence on EVERY root shard (cursor[n] >= coordFence[n] for all n). The
\* honest coordinator only records a fence it has folded through, so this holds; a per-shard reducer that
\* sealed/fenced from its own shard alone leaves another root shard whose racing publish is unfolded
\* below the recorded fence with a delete in flight -> violated.
SingleCoordinatorFence ==
    EnableSharding =>
        ((\E s \in Shards : RecheckDeleteIssued(s)) => (\A n \in Namespaces : cursor[n] >= coordFence[n]))

\* ---- GC accounting (spec §GC Authority Model) ----
\* Durable blob in-degree equals the multiset of folded source edges by referenced blob.
BlobInDegreeMatchesActiveManifests ==
    \A b \in Blobs :
        blobIndeg[b] = Cardinality({ e \in blobEdges : mActiveEdges[e[1]][e[2]] = b })
\* Every folded source edge belongs to a manifest that is still owned, OR whose owner-removal is
\* recorded in the journal but not yet folded (the fold lags the owner change by design — the
\* removal -1 is pending). Without the pending-removal disjunct this would falsely flag the legitimate
\* drop-then-fold window. Fence+recheck protect the blob across exactly this window.
FoldedEdgesAreActive == \A e \in blobEdges : owner[e[1]] # None \/ HasUnfoldedRemoval(e[1])
MonotoneGC == [][ /\ gcRound' >= gcRound
                  /\ \A n \in Namespaces : /\ cursor'[n]   >= cursor[n]
                                           /\ trimBase'[n] >= trimBase[n] ]_vars

\* ---- part-manifest cleanup / sweep / mutable invariants ----
MutablePayloadNotReachability == TRUE   \* enforced by WMutableUpdate touching no reachability var on
                                        \* the honest path; SabotageMutableAsReachability violates INV_NO_LOSS
                                        \* by a spurious decrement that over-deletes a committed blob.
\* A manifest's emitted active edges are a sub-map of its body entries (or its body is gone/missing).
ManifestActivationMatchesEdges ==
    \A m \in ManifestIds : (\A p \in Paths : mActiveEdges[m][p] \in Blobs => mActiveEdges[m][p] = mEntries[m][p]) \/ ~mBody[m]

\* ---- non-vacuity witnesses (Task 9). Each W_x == ~(interesting reachable state); TLC must report it
\* VIOLATED, proving the dangerous-but-safe interleaving is actually reached (the positive stages are
\* not vacuously true). An UNEXPECTED PASS means the state is unreachable — a modeling bug.
W_PrecommitMissingBodyReached == ~(\E m \in ManifestIds : owner[m] \in Builds /\ ~mBody[m])
W_CommittedOverFoldedBlob == ~(\E m \in ManifestIds : owner[m] \in Refs /\ mBody[m]
                                  /\ \E p \in Paths : mActiveEdges[m][p] \in Blobs)
W_OrphanDeleted == ~(\E m \in ManifestIds : ~mBody[m] /\ owner[m] = None /\ m \in everEdged /\ m \in mfDeleted)

\* Non-vacuity witness for the CAS-36 fixes: the split sweep still deletes debris of a namespace that had
\* no row in its catalog cut (a fix that never deletes rowless debris would be vacuously safe).
W_RowlessDebrisSwept == swRowlessGone = {}
\* Non-vacuity witness for the snapshot view: the sweep deleted a catalog-named body on the snapshot rule.
W_SnapshotDebrisSwept == swSnapGone = {}
\* Non-vacuity witness for rebirth: the snapshot view deleted a body staged under an OLDER life of its
\* namespace (the key sits under the reborn name; the old stream's removals were folded before the row went).
W_RebirthDebrisSwept == ~(\E m \in swSnapGone : stagedLife[m] # 0 /\ stagedLife[m] < nsLife[m[1]])
\* CAS-310 / CAS-358: a body the fold still needs for a committed removal's -1 is never deleted.
INV_COMMITTED_REMOVAL_BODY == \A m \in ManifestIds : HasUnfoldedCommittedRemoval(m) => mBody[m]
\* Non-vacuity witness for the fence-out arm: the sweep deletes debris whose build never ended through
\* `WEndBuild`, on the floor's fenced-epoch report alone.
W_FencedDebrisSwept ==
    ~(\E m \in mfDeleted : mEpoch[m] \in fencedEp /\ ~sweepEligible[mPrefix[m]])

\* ---- attempt-scoping safety + witness ----
\* The governing property: a non-adopted attempt's artifact is NEVER reader-visible. Unguarded so the
\* sabotage (scoping OFF) violates it; harmlessly vacuous in every existing cfg (attViewable stays empty
\* when both flags are FALSE). attViewable is only ever populated with adopted[r] under the fix.
INV_ONLY_ADOPTED_VIEWABLE ==
    \A r \in 0..MaxRound : \A a \in attViewable[r] : (adopted[r] # 0) => (a = adopted[r])

\* Non-vacuity witness (TLC must report VIOLATED = the state is reachable): two attempts wrote a seal for
\* the same round and exactly one is adopted.
W_TwoLeadersOneAdopt ==
    ~(\E r \in 0..MaxRound : \E a1, a2 \in 1..MaxAttempt :
        a1 # a2 /\ a1 \in sealAt[r] /\ a2 \in sealAt[r] /\ adopted[r] \in {a1, a2})

\* ---- liveness (under FairSpec) ----
\* A staged-unowned body in a sweep-eligible prefix eventually either DRAINS (deleted) or is ADOPTED
\* (gets an owner). The adoption disjunct is essential: a staged body a writer later promotes to a
\* committed ref must NOT be swept — the sweep only reclaims bodies that stay unowned.
OrphanManifestDebrisDrains ==
    \A m \in ManifestIds :
        (mBody[m] /\ owner[m] = None /\ sweepEligible[mPrefix[m]]) ~> (~mBody[m] \/ owner[m] # None)
\* A blob is referenced by some manifest that still has an owner (committed or precommit) — i.e. it is
\* reachable / protected and must NOT be reclaimed. The owner-transition fold may lag this, so the
\* protection is via the owner's body entries, not the (possibly not-yet-folded) blobEdges.
OwnedRefBlobs == UNION { BlobsOf(mEntries[m]) : m \in {x \in ManifestIds : owner[x] # None /\ mBody[x]} }
\* No present, unreferenced blob lingers forever: a blob that is present and not referenced by any
\* owned manifest is eventually deleted (or becomes referenced again). Unreferenced speculative debris
\* and decremented-to-zero blobs both drain.
NoLeakForever ==
    \A b \in Blobs :
        [](( present[b] /\ b \notin OwnedRefBlobs ) => <>( ~present[b] \/ b \in OwnedRefBlobs ))

\* LIVENESS (SkipParksDeadPrecommit): a present, body-present, still-bound (owner \in Builds), watermark-dead
\* abandoned precommit manifest is EVENTUALLY reclaimed — its owner leaves Builds (the removal is emitted) or
\* its body is deleted. Under the fix the forced re-Read runs GReclaimDeadPrecommit; under the bug the static
\* shard is parked and the dead precommit's binding/body stutters unchanged forever.
LiveDeadPrecommitReclaimed ==
    \A m \in ManifestIds :
        [] ( ( mBody[m] /\ owner[m] \in Builds /\ BuildDead(m[1], m) )
             => <> (m \in mfDeleted \/ owner[m] \notin Builds) )

StateConstraint ==
    /\ \A n \in Namespaces : Len(journal[n]) <= MaxLog
    /\ Cardinality(inflight) <= 2

Next ==
    \/ \E m \in ManifestIds, f \in [Paths -> Blobs \cup {NoBlob}] : WStageManifest(m, f)
    \/ \E b \in Blobs : WUploadBlob(b)
    \/ \E w \in Writers : WRefreshView(w)
    \/ \E m \in ManifestIds, bld \in Builds, f \in [Paths -> Blobs \cup {NoBlob}] : WPrecommitAdd(m, bld, f)
    \/ \E m \in ManifestIds, bld \in Builds, ref \in Refs, w \in Writers : WPromote(m, bld, ref, w)
    \/ \E m \in ManifestIds, ref \in Refs, w \in Writers : WPublishCommitted(m, ref, w)
    \/ \E m \in ManifestIds : WShareOwner(m)
    \/ \E m \in ManifestIds : WDropRef(m) \/ WAbandonPrecommit(m)
    \/ \E m \in ManifestIds, f \in [Paths -> Blobs \cup {NoBlob}] : WManifestBodyArrives(m, f)
    \/ \E mOld, mNew \in ManifestIds, ref \in Refs, w \in Writers : WRepoint(mOld, mNew, ref, w)
    \/ \E l \in Leaders : GStartRound(l) \/ GFenceRegistry(l) \/ GEndRound(l)
    \* Fold path routing: when sharding is OFF the existing single-shard fold is the ONLY fold; when ON
    \* the sharded scatter/reduce/coord path replaces it (the new vars are written ONLY on this arm).
    \/ \E n \in Namespaces : (~EnableSharding /\ GFoldTransition(n)) \/ Trim(n)
    \/ \E n \in Namespaces, s \in Shards : EnableSharding /\ GScatterDelta(n, s)
    \/ \E l \in Leaders, s \in Shards : EnableSharding /\ GReduceShard(l, s)
    \/ \E l \in Leaders : EnableSharding /\ (GCoordFence(l) \/ GCoordSeal(l))
    \/ \E l \in Leaders, b \in Blobs : GRetireBlob(l, b)
    \/ \E l \in Leaders, n \in Namespaces : GFenceShard(l, n)
    \/ \E l \in Leaders, e \in retired : GRecheckDelete(l, e)
    \/ \E d \in inflight : Land(d)
    \/ \E m \in ManifestIds : GDeleteManifest(m)
    \/ \E m \in ManifestIds : GStaleReuseCleanup(m)
    \/ \E p \in BuildPrefixes : GMarkSweepEligible(p)
    \/ \E n \in Namespaces : GOrphanSweep(n)
    \/ \E m \in ManifestIds : WMutableUpdate(m)
    \* catalog rows + split orphan sweep (inert unless EnableCatalogRows):
    \/ \E n \in Namespaces : WCreateNamespace(n) \/ WRemoveNamespace(n)
    \/ \E p \in BuildPrefixes : WEndBuild(p)
    \/ GSwList \/ GSwCatalog \/ GSwFloor \/ GSwView \/ GSwRecheck \/ GSwNominate \/ GSwFinish
    \/ \E n \in Namespaces : WSnapshot(n)
    \/ \E m \in ManifestIds : GSwDelete(m)
    \* mount epochs, fence-out, remount, admitted operations (inert unless EnableFenceEpochs):
    \/ WAdmitOp \/ WResolveOp \/ GFence \/ WRemount
    \* Phase 2: token-diff discovery (the rev.15 token split):
    \/ \E n \in Namespaces : GDiscoverSkip(n)
    \/ \E n \in Namespaces : GDiscoverRead(n)
    \* fold-visit reclaim of a watermark-dead abandoned precommit (runs only on a force-Read shard):
    \/ \E m \in ManifestIds : GReclaimDeadPrecommit(m)
    \* attempt-scoping (self-contained; inert unless AttemptActive):
    \/ \E r \in 0..MaxRound : GMintAttempt(r)
    \/ \E r \in 0..MaxRound, a \in 1..MaxAttempt : GAdopt(r, a) \/ GDeposedFinalWrite(r, a)

\* Weak fairness on the dead-precommit reclaim makes LiveDeadPrecommitReclaimed checkable under
\* `SPECIFICATION Spec` (mirroring how CaResurrectLiveness.tla carries its liveness fairness in Spec).
\* The action is gated on EnableTokenDiff, so this WF conjunct is vacuous (the action is never enabled)
\* in every pre-token-diff cfg and in every safety-only (invariant) run.
Spec == Init /\ [][Next]_vars
    /\ WF_vars(\E m \in ManifestIds : GReclaimDeadPrecommit(m))

FairSpec == Spec
    /\ WF_vars(\E l \in Leaders : GStartRound(l))
    /\ WF_vars(\E n \in Namespaces : GFoldTransition(n))
    /\ WF_vars(\E l \in Leaders, b \in Blobs : GRetireBlob(l, b))
    /\ WF_vars(\E l \in Leaders : GFenceRegistry(l))
    /\ WF_vars(\E l \in Leaders, n \in Namespaces : GFenceShard(l, n))
    /\ WF_vars(\E l \in Leaders, e \in retired : GRecheckDelete(l, e))
    /\ WF_vars(\E l \in Leaders : GEndRound(l))
    /\ WF_vars(\E d \in inflight : Land(d))
    /\ WF_vars(\E p \in BuildPrefixes : GMarkSweepEligible(p))
    /\ WF_vars(\E n \in Namespaces : GOrphanSweep(n))
    \* A stuck missing-body precommit is bounded by the watermark-based precommit reclaim (spec
    \* §Fold Owner Transitions liveness): reclaiming it removes the binding and unblocks the fold
    \* cursor. Modeled as fairness on abandoning a live precommit whose body never arrived.
    /\ WF_vars(\E m \in ManifestIds : owner[m] \in Builds /\ ~mBody[m] /\ WAbandonPrecommit(m))
=============================================================================
