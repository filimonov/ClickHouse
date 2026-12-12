**Yes: with complete incarnation binding and reply isolation, a late old-incarnation request is equivalent to a zombie process’s request. I found no durable request kind that additionally requires `MountAttempts` for that equivalence.**

That conclusion is narrower than saying the supplied models prove unrestricted zombie tolerance. They do not: several exclude fresh zombie sends, assume admission bounds, or have incomplete searches.

I inspected HEAD `e33792c213b1` and the supplied documents. No files were edited; no builds, tests, or model runs were executed.

**1. Request-by-request assessment**

Below, source paths are relative to `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. Model configurations are under the supplied `master/docs/superpowers/models/` directory.

| Durable request | Old-identity late send equivalent to zombie? Protection and limits |
|---|---|
| **Ref-log create: grant, promote, drop, terminal record** | **Yes.** The attempt freezes its ID, key, bytes, and admission generation: `Pool/CasRefLedger.cpp:4240–4243`. Successor recovery conditionally creates an `EpochSeal` in the old chain’s next slot (`:1420–1457`). If an old append wins first, recovery replays it and continues (`:1466–1503`). A genuinely old append cannot undo **completed successor recovery and its subsequent stale-precommit sweep**. |
| **`EpochSeal` create** | **Yes.** Same slot arbitration. The seal names the recovery’s captured successor epoch (`CasRefLedger.cpp:1450`). A late old seal may close an earlier chain into its own epoch; newer recovery follows and closes that epoch in turn. Relevant configurations: `CaRefLogOnlyAppendCore_safe_lateland.cfg`, `_safe_lateland_selective.cfg`, `_witness_lateseal.cfg`. |
| **Catalog replace** | **Yes.** The candidate uses the sampled catalog token (`Pool/CasRefCatalog.cpp:218`). Lifecycle transitions additionally compare the exact observed row: removal `:503–513`, cancellation `:700–715`, completion `:755–768`. Changed catalog bytes reject a stale replacement. **Token ABA needs protocol-specific care:** creation disables unresolved resends and mints a fresh life per decision because cancelling a row can restore a content-derived ETag (`:380–385`, `:415–416`). |
| **Snapshot create** | **Yes.** Life-specific, snapshot-ID-specific create-if-absent; a conflict is accepted only for identical bytes (`Pool/CasRefLedger.cpp:5410–5418`). A late unreferenced snapshot grants no ownership. |
| **`_ckpt` create** | **Yes.** Create-if-absent at the life-specific key (`Pool/CasRefCkpt.cpp:93–106`). Creation uses the observed creator’s epoch (`CasRefCatalog.cpp:744–749`). A recreate after old-life reclamation is residue belonging to that old life. |
| **`_ckpt` stamp / advance** | **Yes.** Stamp replaces using the accepted token, with one attempt (`CasRefCkpt.cpp:163–171`). Advance checks snapshot IDs monotonically (`:118–147`, especially `:134–144`). A newer checkpoint blocks regression. An old advance that still succeeds names a valid prefix; subsequent history remains recoverable through the chain. |
| **Manifest create** | **Yes.** Epoch/build-sequence/ordinal identity, immutable body, create-if-absent, identical-body conflict check (`Pool/CasPartWriteTxn.cpp:685–747`). A late unnamed body is orphan debris (`:760–762`). |
| **Manifest cleanup delete** | **Yes, provided cleanup eligibility is also preserved.** Writer cleanup skips bodies whose precommit may have been submitted, including uncertain submissions, then deletes remaining own debris using an observed token (`CasPartWriteTxn.cpp:1409–1431`). Exact token matching alone does **not** prove an owned body is deletable. GC additionally requires consumed-seal/fold coverage, described below. |
| **Blob `PUT`, native copy, multipart completion** | **Yes, preserving the existing publication rules.** Fresh envelopes per physical publication, mandatory `HEAD`, intent checking, and one-use staged copy prevent a condemned content token from being republished as a new live incarnation (`CasPartWriteTxn.cpp:419–477`, `:497–532`). Transport settings suppress hidden publication retries (`Backend/CasObjectStorageBackend.cpp:900–909`). A late publication can overwrite the digest key with the same logical payload or resurrect debris; it creates no ref. **Multipart transport itself is not modeled.** |
| **Namespace-file `PUT` / `DELETE`** | **Yes, but zombie-equivalent does not mean every stale mutation is rejected.** Keys have namespace-life isolation (`Pool/CasPlainObjects.cpp:44–74`). Conditional application rejects a different token. It can still succeed against unchanged bytes, expected absence, or a repeated content token. The presence-based retry loop can overwrite with frozen old bytes if allowed to obtain current observations (`:9–23`, `:35–41`). |
| **Mountpoint-object `PUT` / `DELETE`** | **Yes, with the same limitations and without namespace-life isolation** (`CasPlainObjects.cpp:77–99`). There is no writer epoch enforced by the store on these ordinary objects. An old conditional mutation’s acceptance conditions are identical for either sender. |
| **Staging upload / delete** | **Yes.** The key contains captured writer epoch plus random suffix (`ContentAddressedTransaction.cpp:1252–1253`). Cleanup deletes the transaction’s private staging key (`:282–287`). Startup sweeping removes only keys below its captured epoch (`Pool/CasServerRoot.cpp:2287–2306`). A late upload can leave debris after the sweep. Transferring that staging source into successor publication authority would violate the binding premise. |
| **Mount renewal** | **Yes.** The old renewer freezes its body and expected token (`CasServerRoot.cpp:2007–2009`, `:2043–2050`). A successor claim changes the slot token, so old renewal cannot replace it. Before takeover, old renewal can delay reclamation. `CaMountRenewRetryCore_safe.cfg`, `_witness_late_before_reclaim.cfg`, and `_witness_late_after_successor.cfg` cover those outcomes. Late replies must never restore old authority. |
| **`removeManyWriteOnce`** | **Yes, with the original deletion proof retained.** It sends unconditional deletes of typed immutable keys (`Backend/CasObjectStorageBackend.cpp:1034–1047`). Mutable control keys cannot enter this interface. **“Write-once” does not universally mean never recreated:** blob intents may be recreated with the same bytes (`Primitives/CasWriteOnceKey.h:10–15`). Their late deletion therefore needs the intent protocol, not merely immutable contents. `CaBlobIntentProtocol_safe_p1_late_intent_delete.cfg` and its `_generation` counterpart cover that case. |

The decisive manifest protection at HEAD is stronger than “the mount floor advanced.” [`manifestDeletionPremise`](/home/mfilimonov/workspace/ClickHouse/cas-pr3011-rework/src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasOrphanManifestSweep.cpp:453) requires:

- sealed fold coverage without a hold;
- a folded cursor in a **strictly higher writer epoch** than the manifest;
- protection of unfolded removal targets.

The strict epoch comparison at `:498–513` proves the old closing `EpochSeal` was consumed. Floor eligibility alone (`:550–561`) is insufficient. Thus an untouched namespace with no consumed seal remains protected from this deletion path.

**Where the model evidence stops**

The configurations must be distinguished:

- **Ref log:** `safe_lateland*` completed green, but use `ClockLies=FALSE`; they cover previously sent requests applying late. `safe_clocklies_gc.cfg` permits fresh old-holder sends, but disables delayed landing. Their combination, `safe_clocklies_gc_lateland.cfg`, was **time-cut without a violation**, not proved exhaustively. See [results:34–50, 114–132](/home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/models/CaRefLogOnlyAppendCore_RESULTS.md:34).
- **Manifest GC:** `fenced_late_unbounded.cfg`, `superseded_late_unbounded.cfg`, and `fenced_late_unbounded_recheck.cfg` contain genuine old-epoch late-publication counterexamples. However, that modeled shape explicitly omits `EpochSeal`; it does not establish a defect in HEAD’s consumed-seal rule. The green `*_late_bound` configurations assume `AdmissionBound`. Later snapshot-view configurations still retain that assumption. See [results:409–524](/home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/models/CaGcRootLocalPartManifestCore_RESULTS.md:409) and [:602–629](/home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/models/CaGcRootLocalPartManifestCore_RESULTS.md:602).
- **Catalog:** `CaRefCatalogCore_sab_zombiegolive.cfg` removes **both** the local creator fence and catalog-token protection. It is not evidence that local send exclusion is necessary when exact token CAS remains. See [model:268–310](/home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/models/CaRefCatalogCore.tla:268).
- **Blobs:** completed `safe_p1_late_intent_delete*` and `safe_p1_late_body_delete*` runs cover delayed deletions. `safe_late_create*` means **intent creation**, not blob publication. `live_late_put.cfg` demonstrates possible orphan resurrection, a liveness failure. Multipart transport is explicitly outside the model. See [results:93–96](/home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/models/CaBlobIntentProtocol_RESULTS.md:93), [:165](/home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/models/CaBlobIntentProtocol_RESULTS.md:165), and [:196–202](/home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/models/CaBlobIntentProtocol_RESULTS.md:196).
- **GC zombie leaders:** `CaGcAckFloorZombie_stage1.cfg` covers two-phase `delete_pending` protection against stale GC leaders. Its writer-acknowledgement mechanism is historical and was removed from shipped code; it is not a general zombie-writer proof. [README:177–187](/home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/models/README.md:177).
- **Epoch/mount allocation:** `CaEpochAllocCore_lc_zombie.cfg` supports retaining durable epoch/mount objects; deleting them permits delayed absent-key creates to resurrect old identities. Its administrative late-tombstone configurations retain an application-timing assumption. `CaCasMountCore` abstracts renewal atomically and supplies no transport refinement proof. These do not establish a need for the proposed counter.

I am therefore **not claiming a machine-checked proof of the complete HEAD protocol under indefinitely active zombies**, particularly the composed catalog/rowless-sweep/log behavior. That missing proof is not evidence that `MountAttempts` fixes it.

**Same-process exceptions: violations of the equivalence premise**

I found no pure old-private durable request that becomes worse solely because the sender shares the successor’s process. The additional hazards are these:

| Hazard | Concrete evidence |
|---|---|
| **Old work acquires successor epoch or runtime** | Shared current-epoch reads in `CasRefLedger.cpp:1747` (recovery), `:3354` (epoch opening), `:5639` (sweep), `:5908` (birth). These must derive authority from the bound incarnation. |
| **Old content/protection becomes successor publication evidence** | The transfer and replacement findings below; directly reflected by `CaGcRootLocalPartManifestCore_sab_grantcrossepoch.cfg` and `_rowed.cfg`. |
| **Old reply installs into successor state** | The ledger already rechecks admission inside the state lock before installation (`CasRefLedger.cpp:4850–4889`). Equivalent protection must cover every continuation, including renewal deadlines, dependency proofs, recovery installation, and deferred callbacks. |
| **Old reply touches a surviving shared cache** | One `CasHotKeys` instance serves the planes (`Pool/CasPool.cpp:202–236`); result handling remembers observations (`Backend/CasHotKeys.cpp:311–326`). This needs explicit treatment under a literal isolation contract. The cache is a hint: hint-based verdicts are reread (`:251–262`) and writes validate tokens, so shared cache population is not automatically corruption. |
| **Old cleanup obtains fresh admission or acts on successor-owned work** | Current manifest cleanup calls fresh `admit` (`CasPartWriteTxn.cpp:1422`); queued duties and post-durable namespace cancellation also require origin-aware ownership. A fresh cleanup decision must be independently justified. |
| **Token/publication identity is improperly reused** | Resetting the staged-copy one-use flag, resending an old envelope, discarding an observed ref identity, or treating a content ETag as a unique historical version breaks the relevant protocol premise. A token legitimately repeating on the store is also a zombie hazard, not uniquely a same-process hazard. |

The successor’s recovery or sweep being “undone” is therefore not itself an exception. With old log identity, sealing arbitrates the request. With fresh successor authority attached to old work, the premise has already failed.

**2. Consequence for the draft**

For the storage-safety objective you stated, **complete `MountIncarnation` binding and reply isolation suffice to eliminate the additional self-remount hazard. No request-specific requirement for `MountAttempts` was established.**

The counter addresses the stronger sentence at [spec:5](/home/mfilimonov/workspace/ClickHouse/master/tmp/pr3011-ci/consult/redesign/spec_r1.md:5): no old work *submits* after rearm. Keeping that literal behavioral contract requires exclusion or serialization across the check-to-send gap. That is a separate requirement from tolerating old-incarnation storage effects.

The draft itself explains why the counter is not a durable-effect barrier:

- It releases on client timeout despite possible later application ([spec:90–92](/home/mfilimonov/workspace/ClickHouse/master/tmp/pr3011-ci/consult/redesign/spec_r1.md:90)).
- It releases before callbacks ([spec:83](/home/mfilimonov/workspace/ClickHouse/master/tmp/pr3011-ci/consult/redesign/spec_r1.md:83)), so it cannot replace reply-isolation checks.
- It cannot stop another process’s zombie requests.

I would replace the send-exclusion safety requirement with immutable ownership of decisions, requests, proofs, and continuations. Preserve existing fence/deadline checks, single-publication rules, exact identities, uncertainty bookkeeping, and lifetime/quiescence protections. Merely adding an incarnation parameter while leaving fresh-admission paths would be insufficient.

**3. Classification of the review-round findings**

For compactness: `T` = [`ContentAddressedTransaction.cpp`](/home/mfilimonov/workspace/ClickHouse/cas-pr3011-rework/src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedTransaction.cpp), `A` = [`PartFolderAccess.cpp`](/home/mfilimonov/workspace/ClickHouse/cas-pr3011-rework/src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Parts/PartFolderAccess.cpp), `L` = [`CasRefLedger.cpp`](/home/mfilimonov/workspace/ClickHouse/cas-pr3011-rework/src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefLedger.cpp), `P` = [`CasPool.cpp`](/home/mfilimonov/workspace/ClickHouse/cas-pr3011-rework/src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPool.cpp), `O` = [`CasPlainObjects.cpp`](/home/mfilimonov/workspace/ClickHouse/cas-pr3011-rework/src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPlainObjects.cpp).

**Every admission finding in the findings table involves identity or authority mixing. None demonstrates a fully frozen old-incarnation wire request uniquely harming the successor.**

| Finding | Classification and evidence |
|---|---|
| **Round 1 C1** | Old scratch protection reused by a newly minted successor replacement build. Current fix passes the content epoch (`T:731–734`) and compares the replacement build’s epoch (`A:528–535`). |
| **Round 4 I1** | Old work adopts successor runtime because namespace life survives remount. Current generation comparison: `L:1053–1068`. Birth and checkpoint publication share this problem. |
| **Round 4 M1** | Fresh cancellation authority acquired after observing the old `Creating` row. Current fix retains the initial generation: `L:6078–6084,6095–6098`. |
| **Round 5 I1** | Epoch-E staged content transferred into an E+1 build. Transfer guard: `T:237–252`; remaining round-6 hole below. |
| **Round 5 I2** | Old commit removes successor scratch binding before validating old content ownership. Current fix checks inside the removal closure: `T:703`, `A:937–957`. |
| **Round 5 I3** | Deferred cleanup enters a fresh namespace-birthing append path. Current fix uses non-creating, exact cleanup: `P:1925–1943`. |
| **Round 5 I4** | Observed binding identity discarded, followed by fresh name-based drop: `A:837,844`. |
| **Round 5 I5** | Old buffer payload acquires fresh admission and current presence token at finalize: `T:1203–1205,1215–1217`, `O:18–22`. |
| **Round 5 implementation rename** | Origin omitted; source/runtime/build resolved afresh: `T:1800,1817`, `A:682,694,720`. |
| **Round 6 completed finding** | Destination already contains E content; creating an E+1 destination build compares only the incoming E+1 source and overwrites the destination’s E content epoch (`T:241–247`). Old content consequently publishes under fresh authority. [Review:7933–7945](/home/mfilimonov/workspace/ClickHouse/master/tmp/pr3011-ci/consult/a9_sol.log:7933). |

Round 6 also identifies the same mixing class in deferred local/inline-buffer staging (`T:1287–1306`), removal-only overlays (`T:2036`), and verbatim moves carrying old bytes into fresh put/remove admissions (`T:1855–1891`). See [review:7961–7963](/home/mfilimonov/workspace/ClickHouse/master/tmp/pr3011-ci/consult/a9_sol.log:7961). `a9_astra.log` has no completed round-6 final answer.

The non-admission findings listed separately in `CONTEXT.md:75–91` concern exception safety, lifecycle publication, accounting, partial commits, and cleanup ownership. They provide no additional argument for transport-attempt exclusion.

**Verdict: MountAttempts NOT NEEDED.**
