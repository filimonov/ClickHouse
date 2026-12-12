# CAS writer admission across self-remount

## Decision

**Bind work once to its `MountIncarnation`.** After a self-remount, earlier work acts only under its own writer epoch, build prefix and observed tokens. It never acquires the successor's epoch, runtime, caches or a fresh admission. Its replies never install into the successor's in-memory state.

Keep the fence and generation checks in `CasRequests`. Once a check sees the old incarnation is no longer current, refuse before sending. A request past that check can still land late. The store handles it like a request from a fenced zombie process.

## Context

A scratch precommit protects a rewrite's blob. If the rewrite stalls across remount, the successor can sweep that precommit and GC can delete the blob. Resuming with a fresh build could publish a ref to it. Namespace life also survives remount, so checking life alone can let a stale removal erase a replacement.

Source locations at `e33792c213b1` are relative to `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/` unless rooted at the repository.

| Name | File | Name | File |
|---|---|---|---|
| `M` | `ContentAddressedMetadataStorage.cpp` | `T` | `ContentAddressedTransaction.cpp` |
| `P` | `Pool/CasPool.cpp` | `R` | `Pool/CasMountRuntime.cpp` |
| `A` | `Parts/PartFolderAccess.cpp` | `B` | `Pool/CasPartWriteTxn.cpp` |
| `L` | `Pool/CasRefLedger.cpp` | `O` | `Pool/CasPlainObjects.cpp` |
| `C` | `Pool/CasRefCatalog.cpp` | `K` | `Pool/CasRefCkpt.cpp` |
| `S` | `Pool/CasServerRoot.cpp` | `G` | `Gc/CasGc.cpp` |
| `D` | `Tools/CasDecommission.cpp` | `Q` | `Backend/CasRequests.cpp` |

## Approaches

| Approach | Trade-off |
|---|---|
| Sample the current generation in each helper | Few signature changes, but a callback can pair old bytes with fresh authority. |
| Wait for outstanding requests before reclaiming the mount | A slow upload can stall recovery. Even a client timeout leaves the store outcome unknown. |
| **Pass one immutable origin through every handoff** | Requires migrating callers and fixtures. Missing arguments fail to compile. Checking replies isolates the successor without delaying its claim. |

## Consequences

Keep the `26.6.4` format, blob `HEAD` before `PUT`, envelopes, log order, checkpoint and lease protocols, retries and read-backs. Manifest create still skips `HEAD` (`B:731–735`). No new store calls, settings or transport changes. Hold no new mutex across I/O. The removal's queue claim blocks that namespace's mutations for the duration of the removal. Preserve GC eligibility, cross-process takeover and same-mount namespace semantics. The fix takes effect per upgraded writer.

### User-visible behaviour

CAS reports transient refusals as `NETWORK_ERROR` (210, retry later) at `Q:99–139` and `M:1279–1330`. Retry on a live mount with a new transaction and fresh decisions. Check `system.cas_mounts` for terminal states. Earlier writes may stand.

| Operation | Error and retry | Partial effects |
|---|---|---|
| `INSERT` | The client gets 210 and retries after checking deduplication. | Earlier parts or partitions may be durable. Plain `MergeTree` retries can duplicate them without a matching block inside `non_replicated_deduplication_window`. |
| Merge | On 210 the scheduler reselects work or the replication queue retries. | A temporary part, precommit or unacknowledged result ref can remain. |
| Mutation | The scheduler or replication queue retries failed parts. See `system.mutations.latest_fail_reason` for 210. A synchronous waiter may get `UNFINISHED` (341) with the cause. | The mutation stays queued. Completed parts stay changed. |
| Fetch | The replication queue retries on 210. `CaRelinkPromote::Unresolved` becomes `NO_REPLICA_HAS_PART` (234). | A precommit or promotion may be durable. Retry the whole fetch on stale or unresolved promotion. |
| Foreground `ALTER` | On 210 the caller checks schema and mutation status before retrying. Waiting for queued work may return 341. | Earlier repoints, `tmp_mutation_*.txt` or `mutation_*.txt` can persist. A failed move may leave both names. |
| `RENAME TABLE` moving data | On 210 inspect both namespaces. Do not retry a partial move or drop the table. | `moveDirectory` can split refs or leave the source `Removing` (`T:1584–1645`). `Ordinary` rejects `EXCHANGE TABLES` before any move. |
| `TRUNCATE` | On 210 check parts and replication progress before retrying. | Empty replacement parts may be committed or partition drops queued. |
| `FREEZE` and `SYSTEM UNFREEZE` | On 210 inspect the shadow namespaces. | Some refs may already be published or removed. A row can stay `Removing`. |
| `BACKUP` | On 210 check backup status. The `Ordinary` hard-link path raises `SUPPORT_IS_DISABLED`. | `Atomic` pins parts in memory. Destination files may remain. |
| `DROP TABLE` on `Atomic` | The caller handles 210 before enqueue. After enqueue `DatabaseCatalog` logs failures and retries physical removal. | Async returns after enqueue. `SYNC` waits and can be cancelled. The name can be gone while files, refs or a `Removing` row remain. |
| `SELECT` | Fenced reads can return 210. The client retries. Sweep failure alone defers maintenance. | Rows may have streamed. Recovery or sweep writes can stand. |

See `src/Storages/MergeTree/MergeTreeMutationStatus.cpp:16–34`, `src/Storages/MergeTree/DataPartsExchange.cpp:1794–1803` and `src/Interpreters/DatabaseCatalog.cpp:1639–1677,1762`.

Update five pages under `docs/en/antalya/cas/` with the implementation. Cover read gates and late requests in `architecture/mounts-and-leases.md`, publication and debris in `architecture/part-lifecycle.md`, fetch retries in `architecture/replication.md`, interrupted birth and removal in `architecture/namespaces.md`, and retry guidance in `operations/troubleshooting.md`.

### Zombie equivalence

A paused thread and a fenced process can deliver the same old request. Preserve its key, bytes, precondition and deletion proof. A timeout or unchanged read cannot exclude late application.

| Request kind | Existing protection and limits |
|---|---|
| Ref-log grant, promote, drop, terminal record or `EpochSeal` | Only one create wins the slot. Recovery replays a winning append or follows the seal, then closes any unclean tail. Old appends cannot undo completed recovery and sweep (`L:1420–1503`, `CaRefLogOnlyAppendCore`). |
| Catalog replace | Match token and exact row. Cancellation can restore a content token, so creation uses a fresh life per decision and disables unresolved resends (`C:380–416`, `CaRefCatalogCore`). |
| Snapshot and `_ckpt` | Create once per life and snapshot ID. Accept only identical snapshot bytes on conflict. Stamp the life checkpoint by token and advance by token and increasing ID (`K:93–171`). |
| Manifest create or delete | Immutable epoch, sequence and ordinal. Create once, compare bytes on conflict. Deletion also requires private ownership or sweep evidence (`CaGcRootLocalPartManifestCore`). |
| Blob `PUT`, native copy, multipart completion or delete | Same digest, fresh envelope, intent check, one-use copy and token-bound GC delete. Late publication may resurrect debris but grants no ref. `CaBlobIntentProtocol` covers delayed deletes. Multipart is outside its scope. |
| Namespace file or mountpoint object | A different token blocks the mutation. Expected absence, unchanged or repeated content tokens can still match. Only namespace files have life-specific keys (`O:9–99`). |
| Staging upload or delete | Epoch plus random suffix isolates the key. Late uploads may outlive startup cleanup. |
| Renewal or administrative mutation | A frozen renewal may delay takeover but loses to the new slot token (`CaMountRenewRetryCore`). Keep durable anchors (`CaEpochAllocCore`), exact victim tokens, claim confirmation or rollback and withheld farewell on uncertainty. |
| `removeManyWriteOnce` | Only typed immutable keys with deletion proof. Recreated blob intents need the intent protocol (`CaBlobIntentProtocol_safe_p1_late_intent_delete.cfg`). |

These models in `docs/superpowers/models/` give partial evidence. Ref-log `safe_lateland` assumes `ClockLies = FALSE`. The combined `safe_clocklies_gc_lateland` search was incomplete. Unbounded manifest counterexamples omit `EpochSeal` and bounded runs assume `AdmissionBound`. `CaGcAckFloorZombie` covers stale GC leaders with historical acknowledgements. `CaCasMountCore` treats renewal atomically.

`CaEpochAllocCore` configs `r14_core_z` and `r14_tombambig` exclude tombstones landing after GC fences the sending admin and assume the victim waits that long (`OwnerLateLand`, `CaEpochAllocCore_RESULTS.md:699`). Withholding farewell delays reclaim. The tombstone checks the owner token, which reclaim can leave unchanged (`D:196–218`). If the member ran after the tombstone time, a rerun risks data loss. Use the manual `owner_life` repair in `docs/en/antalya/cas/operations/migration.md#rejoin-rerun-rule`.

`CasHotKeys` is a shared hint cache (`P:202–236`). Even late replies may populate it. Reread the key before accepting a hint-based verdict. Validate writes against store tokens (`Backend/CasHotKeys.cpp:251–326`). Every authoritative continuation must repeat the install check from `Pool/CasRefLedger.cpp:4850–4889`.

## Admission and ownership

Replace the two-field aggregate `struct MountIncarnation` (`Pool/CasPool.h:369`) with `class MountIncarnation final` in `Pool/CasMountIncarnation.h`. Convert its designated initializers to private construction by `Pool`. Each open has a distinct `struct MountDomain final` with `const bool writable`. Compare tags by address. Never serialize the origin. `Origin` means `const MountIncarnation &`.

| `MountIncarnation` | Declaration |
|---|---|
| Private constructor | `MountIncarnation(std::shared_ptr<const MountDomain> domain_, uint64_t generation_, LiveEpochPair epochs_) noexcept` |
| Fields | `std::shared_ptr<const MountDomain> domain`, `uint64_t fence_generation`, `LiveEpochPair live` |
| Copy only | `MountIncarnation(const MountIncarnation &) noexcept = default`, `MountIncarnation & operator=(const MountIncarnation &) = delete` |
| Accessors | `uint64_t generation() const noexcept`, `uint64_t writerEpoch() const noexcept`, `LiveEpochPair epochs() const noexcept` |
| Identity | `bool operator==(const MountIncarnation &) const noexcept = default`, `bool MountIncarnation::belongsTo(const MountDomain & candidate) const noexcept` |

| Class | Declarations |
|---|---|
| `Pool` | Private `MountIncarnation captureMountIncarnation() const` and `MountIncarnation finishCapture(uint64_t generation) const` |
| `Pool` | `CasOperation resumeMount(const MountIncarnation & origin, Liveness alive = {}, std::function<void(uint64_t)> pause = {})` |
| `MountRequests` | `CasOperation resume(const MountIncarnation & origin, Liveness alive = {}, std::function<void(uint64_t)> pause = {}) const` |
| `Pool` and `MountRequests` | `void requireCurrent(const MountIncarnation & origin) const` |
| `ContentAddressedMetadataStorage` | `struct AdmittedAccess` holds `PoolAccessSnapshot access` and `Cas::MountIncarnation origin`. |
| Storage gate | `std::optional<AdmittedAccess> beginAccess(CasOpClass op) const` |
| Storage gate | `std::optional<AdmittedAccess> resumeAccess(CasOpClass op, const Cas::MountIncarnation & origin) const` |
| `ContentAddressedTransaction` | `std::optional<ContentAddressedMetadataStorage::AdmittedAccess> accessFor(CasOpClass op)` |
| Transaction fields | `std::once_flag bind_once` and `std::optional<Cas::MountIncarnation> origin` |
| `CasMountRuntime::AdmittedRenewerCall` (`Pool/CasMountRuntime.h:469`) | Keep `std::unique_ptr<DriverLease> lease` and `MountLeaseRenewer * renewer`. Add `uint64_t admitted_generation`. |

### Minting sites and checks

Mint only at the storage gate, writable startup staging sweep, `Pool::cancelIdleOwnCreatingRows` and admin claim. Use a fixture friend for tests and benchmarks. Tests of duty retirement reach a higher epoch only through `tryRemountOnce`. Fixtures that set the epoch directly must not mint origins across that change. Builds, helpers and continuations always inherit.

- `captureMountIncarnation` samples `fenceGeneration`. In `finishCapture` run `incarnation_capture_hook_for_test`, read `liveEpochPair` and call `checkFenceOrThrow` for the sampled generation (`P:693`, `R:379–392`). Never resample on failure.
- At `M:1279–1330` take one pool and facade snapshot under `pointer_mutex`, then unlock. Sample before `checkOpAdmitted` accepts `Live` and finish capture afterwards. `resumeAccess` repeats the class checks and validates the saved origin. Preserve factory, null-pool, transient, terminal and read-only outcomes. Only `Probe` and `Remove` on settled `Vanished` return empty (`TruthAbsent`).
- In `resumeAccess`, `requireCurrent` and `resume`, a foreign domain (`belongsTo` fails) raises `LOGICAL_ERROR`. Within one domain, `requireCurrent` refuses a stale generation, lost latch or expired deadline with `NETWORK_ERROR` (210). `resume` passes the saved generation to `CasRequests::resume` for the request gates.
- Only `Pool` constructs `MountRequests(std::shared_ptr<const MountDomain> domain_, CasRequests & plane_)`. Hide raw mount `admit` and integer `resume`. Remove public `Pool::mountRequests`. Restrict `openRequests`, `poolBackendPtr` and raw storage to listed authorities and staging adapters. Expose read-only probes at `M:1347` and `StorageSystemContentAddressedMounts.cpp:192`.
- Observe-only opens (`P:449–471,655`) deny mutable runtimes and mount writes even with the initial permissive deadline. Pure reads keep existing attempt and refill checks. Bind read-triggered maintenance to the initiating access.

### Bind once

`createTransaction` can precede startup. In `accessFor`, use `std::call_once` before any decision, buffer open or overlay change. If admission throws, binding stays open. Otherwise keep the origin even after the overlay empties and use `resumeAccess` thereafter. An empty binding stays absent. Recheck terminal state. Preserve empty commits, no-ops and overlay concurrency rules (`T:1321,1329,1564,1577`).

`call_once` blocks other openers during the capture hook. Never re-enter the transaction there or wait for a blocked opener. Hold no pool or overlay lock across hooks or I/O.

Bind at `tryCreateWriteBuffer` or direct `writeFile`. Pin the transaction and copy the origin into creation, finalize and autocommit callbacks. Pass one snapshot per call through `readableNamespaceFilesLife`, `detachedRefNames`, `movingRefNames`, `stagingFor` and nested helpers. Leave `DiskObjectStorageTransaction.cpp`, `WriteBufferInlineOrBlob.cpp` and `DataPartsExchange.cpp` unchanged.

For staging and streamed publication combine `requireCurrent` with the existing stop callback in `makeUploadGuard` (`T:1256`, `B:531`). Keep `BodyGuardScope` and `check_fence_before_finalize`. Check before direct staging writes and deletes. Native copies use `CasOperation::publish`. Keep `CasRequests` gates on each attempt and retry (`Q:508–534,1345–1367`). No changes to `WriteSettings`, `WriteBufferFromS3`, `copyS3File`, `S3ObjectStorage` or multipart handling.

### Rearm and renewal

Keep `fence_state` (`R:122–208,269–299`). Bit 0 is the lost latch. Every trip and arm increments the generation in bits 1–63. Use acquire-release transitions and acquire loads. `readFence` reads deadline, boot clock, then word. Startup arms before sharing the pool.

Under `remount_mutex`, trip at step zero. Check terminal intent, identity, catalog and ownership. Retain the claim, owner recheck, renewer installation, epoch publication, recovery cancellation and join, publisher quiescence, slot clear and lease redo (`P:1530–1799`). Rearm with one `compare_exchange_strong` from the exact step-zero word. A later trip wins. On failure leave the fence closed and skip `noteRemounted`. The worker still retries after 1, 2, 4, 8, 16, then 30 seconds (capped), even for unscheduled trips. Preserve terminal publication under `lockTerminalPublication`, both `FORGET` trips around the join and the earned farewell.

In `admitRenewerCall` and `renewalLoop` save the renewer and generation under `driver_mutex` (`R:471–493,882–889`). Keep the driver lease over unlocked I/O. Pass the call and plane to `DriverLease::finish`. Under `driver_mutex`, require driver ownership and `call.renewer == mount_renewer.get()`. Check directly, without `op.admitted` or callbacks that reacquire the mutex (`Q:508–519`, `R:603–618`).

- **Writer plane (47).** `renew` passes an operation resumed at `admitted_generation` to `renewOn`. Under the same mutex at install, require `call.admitted_generation == fenceGenerationOf(fence.state)` and a clear latch in one `readFence` snapshot.
- **Lease plane (52).** Keep the existing lease protocol without a writer fence check (`R:698–719`, `S:1953–1960`). `renewForRemount` installs with the fence closed. `renewUntilDefinitive` can recover after deadline expiry.

Publish the attempt start plus TTL before releasing the driver only for a matching `Committed` result. Preserve driver transitions and terminal handling (`R:427–468,677–685`).

## Runtime handoff and transfers

### Runtime and reply isolation

- Replace `RefTableRuntime::admitted_fence_generation` with `const MountIncarnation origin`. On resident, refreshed and cold paths match origin, life, slot and fence before returning, installing, recovering or scheduling. Recheck after unlocked observations. Preserve `ColdAdmission`, retirements and `ref_name_slots_epoch` across slot clear (`L:853–1068,2281–2286,5790–5987`).
- Derive recovery, epoch open, snapshot, sweep and creator epochs from the origin (`L:1747,3354,4987,5639,5908`). A fresh epoch or generation sample can veto work or explain a refusal. It cannot authorize work.
- `appendRefOpsOnRuntime` checks the bound runtime at enqueue, carve and send. Keep one queue per runtime. Wake all refused followers. Freeze the origin with the ID, backlink, key and bytes in `RefAppendAttempt`. Use an empty optional for no attempt. Wedge resolution, restart and takeover stay bound. The successor recovers durable history independently.
- **Every continuation** rechecks the original admission and target identity immediately before installing, under the target's existing lock or exclusive ownership. Renewal deadlines use the plane-specific checks above. For appends also match lane, attempt and base under `state_mutex` (`L:4850–4889`). Apply the install rule to recovery, wedges, snapshots, checkpoint state, dependency proofs, cancellation, deferred callbacks and cache fills or invalidations. Scope mutable part views, in-flight fills and invalidations to the original generation within the pool. Immutable decodes by `ManifestId` confer no authority. Discard stale results, never acknowledge a refused install, and preserve `NeedsRecovery` for durable uninstalled history.
- The stale-precommit sweep selects, appends and checks progress on one runtime. Use `MutationScope::wholeShard`, `skip_stale_precommit_sweep = true` and `terminal_removal_authorized = false`. On failure rearm that runtime's flag with cooldown. Mutations propagate failure. Reads count `CASRefSweepDeferred`. A successor selects its own candidates.

### Builds, transfers and exact removals

- Validate before allocation and after registration (`P:1967–1989`). Retire once on failure. Keep `PartWriteTxn` noncopyable. Replace `txn_generation` and `epoch` with the origin. Check it in `requireAlive` and keep cancellation and supersession diagnostics.
- Bind every entry, removal mark, pin, append base and pending blob to the transaction, including destinations without builds. Before touching either side compare existing destination, incoming source and any proposed build with the transaction. Repeat in callbacks. `buildFor` inherits that origin. Remove `content_epoch`, `requireSameContentEpoch`, `staged_source_epoch` and the origin reassignment in `admitStagedTransfer`.
- Transfer pending sources. Establish fresh proofs for the destination. Keep `adoptEvidence` private. Confirm pinned committed sources after protecting the destination, including retargeted links. Require `explicit BlobSource(MountIncarnation origin_)`, `Origin admission() const noexcept` and `static BlobSource fromString(Origin origin, String bytes)`. Preserve shared `publication_attempted`. Pass `Origin` first to `applyManifestInlineBudget` and `appendStagedBlobUploads`. Check each source before deduplication and direct upload.
- Only `PartWriteTxn` constructs `BlobUploadResult`. Restrict `mergeBlobUploadResults` to the receiving build's own fan-out (`T:2149–2228`). Within one pool, `uint64_t build_seq` alone identifies the build and its origin (`R:323–329`). Check each result's sequence against the build before merging, even for equal bytes. Use `slot->emplace` in workers and `requireAdoptable` before swap.
- `dropRefIfPresent` passes the observed manifest to `dropRefExact`. Use `appendRefOpsIfBorn`. Treat `Gone` as success and `Mismatch` as an ownership conflict. For scratch replacement check origin and expected manifest inside the removal closure before any destruction. `renameCommittedRef` and table moves pass the observed source to `republishRef` even without a supplied `expected`.
- Bind relink before decode. Pin pool, facade and origin in `PreparedRelinkOverPartWrite`. If `commitIsUnresolved`, return `CaRelinkPromote::Unresolved` first. Require current admission before returning `MechanismFallbackAllowed` from prepare or promote (`M:2389,2498`). Preserve malformed-offer handling and sender confirmation.

### Grants and refusal

Replace `expected_writer_epoch`, `protecting_build_epoch` and `admitting_epoch` with the bound origin. Check before catalog birth and again in the `precommitAdd` closure before any idempotent return. A new grant requires the build's own staged ID and a current, equal writer epoch. Promotion requires the exact live precommit or committed match. Preserve canonical equality and expected-base checks. Separately, the live ledger rejects an `AddPrecommit` with manifest epoch below the next record epoch (`L:3968–3976`). Raise `LOGICAL_ERROR` for that item. Leave trusted replay unchanged.

Allocate captures and save the prior intent before setting `Uncertain` (`B:883–925`). A supersession before enqueue, including during drain, lookup or birth, must raise `RefAdmissionRefusedException` for the unsent item. Preserve the type through closure refusal, carve, earlier chunk failure and follower delivery. On `GaveUp` with `!sent_any`, give every chunk survivor the typed refusal. Reset to `Ready` without consuming the ID and count `CASRefAppendPreAttemptRefused`.

Only this typed refusal restores the exact prior intent and duty. It says nothing about earlier catalog, `_ckpt` or seal writes. Count `CASPrecommitRefusedSupersededBuild` once at the catch if the epoch changed.

A sent `Refused`, ambiguity, untyped budget failure or arbitrary exception after recording intent keeps the duty and body. Preserve stop and query causes, `CommitState`, occupied destinations and allocation-free commit recording before invalidation. Retain the `already_committed` audit outcome.

### Abandon and the build floor

For `abandon`, **superseded** means the domain or generation changed. Deadline expiry alone leaves the incarnation current, though the gate can refuse cleanup.

- On cancellation or abandon within the current incarnation, join uploads and immediately try `HEAD` and conditional removal of the build's private staged bodies using its own origin (`B:1272,1409–1431`). Exclude every possibly submitted manifest even after `Settled`. Before replacing a distinct intent set `multiple_intents` without allocation. Restore it with the intent on typed refusal. Skip private deletes while set.
- A superseded `NotAttempted` build ends locally. Retire its sequence once, queue no duty and issue no cleanup I/O. Report `build_abort` with `superseded` and retained bodies. Keep distinct reasons for removal appended, absent binding, current private cleanup and already settled. Emit `precommit_removed` only for an actual committed removal.
- `Durable` and `Uncertain` owe exact non-creating removal until settled. Durable namespace removal settles those bindings. Keep strict `Durable` abandon and tolerate absence for `Uncertain`. Stale `abandon` refuses while a duty remains. The destructor queues origin, namespace, ref, manifest and sequence by value, even after rearm. Enqueue failure pins the sequence and suppresses clean farewell.
- Validate before `mutateRefsAfterWriterCleanup`. Under `writer_cleanup_mutex` claim one drainer per namespace. Unlock for I/O. Revalidate after waits and before processing or popping each duty. For matching origins use `CasRefLedger::appendRefOpsIfBorn`. Pop and retire once on exact removal or proven absence. Drain until empty. On failure keep the front and its sequence. Always release and wake waiters. `OwnerScope::owed` cannot change origin.
- For a different origin, retire locally without I/O only if the drainer passes `requireCurrent`, both origins share a domain and `duty.origin.writerEpoch() < drainer.origin.writerEpoch()`. A foreign-domain duty raises `LOGICAL_ERROR`. An equal or higher duty epoch with a different origin is unreachable and raises `LOGICAL_ERROR`. A higher epoch proves rearm because writer origins require an armed generation and every arm after startup uses a strictly higher epoch from the durable counter in `allocateWriterEpoch` (`P:1063,1663,1783`, `S:893–904`). Successor recovery and stale-precommit sweep handle old grants.

Keep lazy retirement. Neither remount nor teardown retires queued duties. An idle namespace's old duty can pin `minActive` and delay current-epoch sweeps. Any pending duty blocks clean farewell in `~Pool` and `forgetDisk` (`P:1228,1391`). The next open may wait for lease expiry.

The orphan sweep is unchanged (`Gc/CasOrphanManifestSweep.cpp:453–561,965`). `buildPrefixEligibleUnderFloor` compares sequences only within an epoch. A higher lease epoch passes this check. For a catalogued namespace, `manifestDeletionPremise` requires sealed coverage without a hold and a folded record from a **strictly later epoch in that namespace**. The recovery `EpochSeal` keeps the old epoch's ID (`L:1450`), so an idle namespace can retain the body indefinitely. The sweep still requires a complete view and no live binding or unfolded removal target. It rechecks the catalog after floor reads, including absent rows.

### Namespace removal

Make both `Pool::dropNamespace` wrappers (`P:2260–2272`) bypass `mutateRefsAfterWriterCleanup`. The terminal append removes all precommits of the life across epochs before `RemoveNamespace` (`L:6341–6384`). Settle in `Pool` after the ledger returns, without a drain callback.

1. Before the first catalog read, wait under `writer_cleanup_mutex` for this namespace's `draining` flag to clear. Revalidate the origin. For a nonempty queue set `draining` and copy the shared pointer at `pending.back()` as this call's claim. An empty queue gives **no claim**, so skip settlement and release. Unlock before entering the ledger.
2. Match any requested life. Cancel only the exact stalled `Creating` row under the initial origin. For `Removing` or a removal that may still land, keep the lane closed and resume on the exact life. After durable removal cancel only matching-origin builds of this namespace (`L:6399`, `R:346`).
3. Settle only on a durable terminal record for the initial life, verified absence of the name or life, or exact creator cancellation. `dropNamespaceImpl` returns normally only on these outcomes and throws otherwise. Any new normal return must be one of them. Claimed duties predate the read. Their grants can only belong to that life or an ended predecessor and cannot recur. Retain duties on life mismatch, failed cancellation, ambiguity or failed append.
4. On success, under `writer_cleanup_mutex` pop each duty through the claimed one inclusive, without I/O. Step 1 validated the claim. A durable outcome from step 3 settles it regardless of later remounts. Accept only matching origins or older epochs in the same domain. Retire each popped `build_seq` once under `builds_mutex` outside the queue lock. Concurrent enqueues append under the queue lock and stay pending, even for the same life or a lower sequence. Only the claim holder clears `draining` under that lock and wakes waiters, on every exit.

## Required signatures

Every writer API below requires `Origin` or a bound receiver. Missing authority must fail to compile. `BuildOps` means `std::function<std::vector<RefOp>(const RefTableState &)>`. Omit `DB::Cas::` here. Keep trailing defaults and qualifiers. Name the `RootMutationOrigin` parameter `source`.

| Class | Required declaration |
|---|---|
| `Pool` | `PartWriteTxnPtr beginPartWrite(Origin origin, PartWriteInfo info)` |
| `Pool` | `void enqueueWriterCleanupDuty(Origin origin, const RootNamespace & ns, const String & ref_name, const ManifestRef & manifest, uint64_t build_seq) noexcept` |
| `Pool` | `void drainWriterCleanupDuties(Origin origin, const RootNamespace & ns)` |
| `Pool` | `template <typename Mutation> decltype(auto) mutateRefsAfterWriterCleanup(Origin origin, const RootNamespace & ns, Mutation && mutation)` |
| `PartWriteTxn` | `PartWriteTxn(PoolPtr store_, UInt128 build_id_, uint64_t build_seq_, MountIncarnation origin_, PartWriteInfo info_)` |
| `PartWriteTxn` | `Origin admission() const noexcept` |
| `Pool` and `CasRefLedger` | `WriteResult stagingPutIfAbsent(Origin origin, const String & key, const String & bytes)` |
| `Pool` and `CasRefLedger` | `RefTxnId appendRefOps(Origin origin, const RootNamespace & ns, MutationScope scope, BuildOps build_ops, RootMutationOrigin source, RootMutationKind kind, bool skip_stale_precommit_sweep = false)` |
| `Pool` and `CasRefLedger` | `std::optional<RefTxnId> appendRefOpsIfBorn(Origin origin, const RootNamespace & ns, MutationScope scope, BuildOps build_ops, RootMutationOrigin source, RootMutationKind kind)` |
| `Pool` and `CasRefLedger` | `void dropRef(Origin origin, const RootNamespace & ns, const String & ref_name)` |
| `Pool` and `CasRefLedger` | `void updateRefPublishedAt(Origin origin, const RootNamespace & ns, const String & ref_name, std::function<void(RefPublishedAtUpdate &)> mutator)` |
| `Pool` and `CasRefLedger` | `DropNamespaceStats dropNamespace(Origin origin, const RootNamespace & ns)` |
| `Pool` and `CasRefLedger` | `DropNamespaceStats dropNamespace(Origin origin, const NamespaceLifeId & life)` |
| `Pool` and `CasRefLedger` | `NamespaceLifeId namespaceLife(Origin origin, const RootNamespace & ns)` |
| `Pool` and `CasRefLedger` | `bool tryPublishSnapshotAndAdvanceCheckpointOnce(Origin origin, const RootNamespace & ns)` |
| `CasRefLedger` | `std::shared_ptr<RefTableRuntime> acquireReadableRefTableRuntime(Origin origin, const RootNamespace & ns)` |
| `CasRefLedger` | `std::shared_ptr<RefTableRuntime> acquireMutableRefTableRuntime(Origin origin, const RootNamespace & ns, UnbornNamespace unborn = UnbornNamespace::Birth)` |
| `CasRefLedger` | `std::optional<NamespaceLifeId> namespaceLifeAdmittedAt(Origin origin, const RootNamespace & ns, UnbornNamespace unborn)` |
| `CasRefLedger` | `RefTableRuntime(uint64_t runtime_id_, NamespaceLifeId life_, MountIncarnation origin_)` |
| `CasRefLedger` | `void cancelIdleOwnCreatingRows(Origin origin, const Liveness & alive, std::function<void(uint64_t)> pause, const std::function<bool()> & stop_requested = {})` |
| `Pool` and `CasPlainObjects` | `void putNamespaceFile(Origin origin, const NamespaceLifeId & life, const String & name, const String & bytes)` |
| `Pool` and `CasPlainObjects` | `void removeNamespaceFile(Origin origin, const NamespaceLifeId & life, const String & name)` |
| `Pool` and `CasPlainObjects` | `void putMountpointObject(Origin origin, const String & key, const String & bytes)` |
| `Pool` and `CasPlainObjects` | `void removeMountpointObject(Origin origin, const String & key)` |
| `CachedPartFolderAccess` | `PreparedPartWrite prepareEntries(Origin origin, const PartRefKey & dst, const std::vector<ManifestEntry> & entries, ProvenanceOp op)` |
| `CachedPartFolderAccess` | `CommitOutcome publishEntries(Origin origin, const PartRefKey & dst, const std::vector<ManifestEntry> & entries, ProvenanceOp op, PublishPolicy policy = {})` |
| `CachedPartFolderAccess` | `CommitOutcome repointRef(Origin origin, const PartRefKey & key, std::vector<ManifestEntry> entries, ProvenanceOp op, const ManifestRef & expected)` |
| `CachedPartFolderAccess` | `std::optional<RefRename> renameCommittedRef(Origin origin, const PartRefKey & src, const PartRefKey & dst, const std::optional<ManifestRef> & expected = std::nullopt)` |
| `CachedPartFolderAccess` | `std::optional<RefRename> republishRef(Origin origin, const PartRefKey & src, const PartRefKey & dst, const std::optional<ManifestRef> & expected_source = std::nullopt)` |
| `CachedPartFolderAccess` | `bool moveRefExact(Origin origin, const PartRefKey & src, const PartRefKey & dst, const ManifestRef & expected)` |
| `CachedPartFolderAccess` | `void dropRef(Origin origin, const PartRefKey & key)` |
| `CachedPartFolderAccess` | `void dropRefIfPresent(Origin origin, const PartRefKey & key)` |
| `CachedPartFolderAccess` | `void dropRefBestEffort(Origin origin, const PartRefKey & key) noexcept` |
| `CachedPartFolderAccess` | `bool dropRefIfMatches(Origin origin, const PartRefKey & key, const ManifestRef & expected) noexcept` |
| `CachedPartFolderAccess` | `Removal dropRefExact(Origin origin, const PartRefKey & key, const ManifestRef & expected)` |
| `CachedPartFolderAccess` | `void dropNamespace(Origin origin, const RootNamespace & ns)` |

Use `void sweepOwnMountStaging(Pool & pool, Origin origin, IObjectStorage & object_storage, const String & mount_staging_prefix) noexcept`. Prepend `Origin origin,` to the following declarations. Leave no overload that captures on demand.

| Class | Methods |
|---|---|
| `Pool` and `CasRefLedger` | `resolveRef`, `resolveRefPinned`, `listRefs`, `hasAnyRefWithPrefix`, `namespaceFilesLifeIfReadable`, `namespaceStillLogicallyPresent` |
| `CasRefLedger` | `resolveRefOnRuntime`, `dropNamespaceImpl`. In cold install and `resolveNamespaceLife` replace the incoming raw generation with `Origin`. Derive both epoch fields from it. |
| `CachedPartFolderAccess` | `getView`, `resolve`, `existsRef`, `resolveCopySource`, `eraseView` |
| `CasPlainObjects` | `casPutObject`, `casRemoveObject` |
| `Pool` and delegates | Nested plain reads, listings, `readManifestShared`, `confirmPinnedRef`, `confirmUnderSlot` and `slotHeldBy` feeding a write. |
| `Pool` and `CasMountRuntime` | `cancelInflightBuildsForNamespace` (`P:2434`, `R:346`) and its injected callback in the ledger |
| Decommission | `writeTombstone`, `drainVictim`, `sweepNamespace`. Within them use `resumeMount`. |

- Keep the signatures of `PartWriteTxn::stageManifest`, `precommitAdd`, `putBlob`, `promote` and `abandon`, `PreparedPartWrite::promote` and `abort`, and `promoteBuild`. Check the target pool. Only `Pool` creates builds.
- Restrict raw entries and evidence to the transaction, confirmed copy, relink and replacement paths. Add `Pool::appendRefOpsIfBorn` for internal exact cleanup and removal. It drains first via `mutateRefsAfterWriterCleanup`. The drainer calls `CasRefLedger::appendRefOpsIfBorn` directly.

## Write-path inventory

Rows 1–47 use mount admission. Rows 48–66 have separate authority. `tx`, `build` and `rt` denote the origins saved by the transaction, build and runtime. `op` resumes that origin.

| # | Decision and call sites | Admission and effect |
|---|---|---|
| 1 | `T:1127,1172,1196–1205` `tryCreateWriteBuffer`, `writeFile`, `P:1416`, `O:44,9–19` `putNamespaceFile` | `tx` before life resolution. Freeze life and append prefix through finalize and retries. |
| 2 | `T:1217` `writeFile`, `P:2105`, `O:77,9–19` `putMountpointObject` | `tx` at open, including empty and append buffers. No refresh on conflict after remount. |
| 3 | `T:1238–1275,2312–2334` `writeFile`, `CaContentWriteBuffer::finalizeImpl` | `tx` for staging key, upload, finalize and callback. |
| 4 | `T:262–287` `cleanupPendingTempFiles` | `tx` for remote deletes on every exit. Leave stale keys to row 5. Local unlink is independent. |
| 5 | `M:922–932` `startup`, `S:2287–2306` `sweepOwnMountStaging` | Startup origin before listing. Check each delete and restrict to older epochs. |
| 6 | `T:1277–1316,1056,183,223,684` `writeFile`, `stageBlobPartFile`, `stagingFor`, `buildFor` | `tx` through inline, spill, local, S3 and autocommit callbacks. |
| 7 | `T:781,842,876,518–528,772` `commit`, `tryCommit`, `publishStaging`, `precommitAndUpload`, `A:354` `promoteBuild` | `tx` across all parts, precommit, confirmation, uploads and promotion. |
| 8 | `T:637–742` `publishStaging`, `A:778,557,525` `repointRef`, `publishEntries`, `prepareEntries` | `tx` for scratch, merge, replacement and abandon. Preserve the expected base. |
| 9 | `T:703,1807` `publishStaging` and `moveDirectory`, `A:923–961` `dropRefExact` | `tx` inside both exact scratch removal closures. |
| 10 | `T:861` `commit`, `A:896,923` `dropRefIfMatches` | `tx` for rollback of newly created manifests only. |
| 11 | `T:1350–1371,1395,1451–1467` `removeDirectory`, `removeRecursive`, `A:830–858` `dropRefIfPresent` | `tx` before listing part, shadow, detached or moving refs. Use row 9's exact primitive. |
| 12 | `T:1400,1426,1441` `removeRecursive`, `A:977` `dropNamespace` | `tx` for table, shadow and every backup-prefix iteration. See rows 30–32. |
| 13 | `T:1483–1490,2042–2059` `removeRecursive`, `unlinkFile`, `P:2100`, `O:72,35–41` `removeNamespaceFile` | `tx` through non-creating resolution, enumeration and each `removeCurrent` retry. |
| 14 | `T:2062–2073` `unlinkFile`, `P:2120`, `O:97,35–41` `removeMountpointObject` | `tx` from existence check through delete, including `if_exists`. |
| 15 | `T:1976–2036` `unlinkFile`, `T:618–734` `publishStaging` | `tx` for removal marks even without a build. Rewrite via row 8. |
| 16 | `T:1495–1559,360,411,436` `createHardLink`, `confirmCopySources`, `retargetCopySource`, `adoptStagedBlob`, `A:645` `resolveCopySource` | `tx` for both sources. Keep pins and confirm after protection. |
| 17 | `T:1584,1617–1635` `moveDirectory` | `tx` across table enumeration, republish, file copy, birth and source drop. |
| 18 | `T:1657,1705–1763,1800,1817` `moveDirectory` | `tx` for projections, part rekeys, staged merges and unstaged rename. |
| 19 | `T:1826,1866–1868,1890–1891` `moveFile` | `tx` across verbatim read, destination copy and source delete. |
| 20 | `T:1903–1956,1958–1973` `moveFile`, `replaceFile` | `tx` before destination erasure, including delegated moves. |
| 21 | `A:679–720` `renameCommittedRef`, `moveRefExact` | `tx` for both resolutions and same-namespace atomic move. Forward exact source to row 22. |
| 22 | `A:568–642` `republishRef` | `tx` through prepare, confirm, promote and exact drop, even on equal destinations. Published copies can remain. |
| 23 | `M:2433–2495,2360,2399` `prepareAdoptFromManifest`, `PreparedRelinkOverPartWrite::promote`, `A:438,470,511` `PreparedPartWrite` | Bind before decode. Keep receiver origin through delayed promote, abort, move and destruction. |
| 24 | `P:1967–1989` `beginPartWrite`, `B:659–735` `stageManifest`, `P:2429`, `L:327–332` `stagingPutIfAbsent` | Caller supplies `build`. Immutable manifest create resumes it. |
| 25 | `B:280,296,308,352,419,532` `putBlob`, `uploadBlobDetached`, `mergeBlobUploadResults`, `ensureBlobPresent`, `T:573,2108` `fanOutBlobUploads` | Each task and staging reader resumes `build`. Check results before adoption. |
| 26 | `B:786–925` `precommitAdd` | `build` through drain, birth, queue and idempotent paths. |
| 27 | `B:953,992,1050,1150,1163` `promote` | `build` for consumption, grant, repoint, removal and publication time. |
| 28 | `B:1243,1334` `abandon`, `T:148,382,742`, `A:438,511` | `build` for exact non-creating removal. Hand off unresolved duties to row 29. |
| 29 | `B:232` destructor, `P:1836,1886,1926` `enqueueWriterCleanupDuty`, `drainWriterCleanupDuties` | Duty retains `build`. A current drainer in the same domain retires older epochs locally. |
| 30 | `P:2260–2272`, `L:6069–6097` `dropNamespaceImpl`, `C:689` `cancelStalledCreating` | Removal origin covers the call's own queue claim, first catalog read and exact cancellation. No pre-drain. |
| 31 | `L:6231,6267,6302` `dropNamespaceImpl`, `C:492` `beginRemoving` | Same origin to close admission, enter `Removing` and reread. Preserve the uncertainty barrier. |
| 32 | `L:6342–6401` `dropNamespaceImpl`, `R:346` `cancelInflightBuildsForNamespace` | Same `rt` for terminal binding removals and `RemoveNamespace`. Filter cancellation by origin. Settle claimed duties in `Pool` on success. |
| 33 | `B:1272,1291,1409–1431` `cleanupStagedManifestDebrisBestEffort` | `build` only while current. Leave superseded staged bodies to row 61. |
| 34 | `A:824,861` `dropRef`, `dropRefBestEffort`, `P:2243`, `L:5714–5720` `dropRef` | Explicit caller for by-name API and best-effort variant. |
| 35 | `P:2251`, `L:5755–5763` `updateRefPublishedAt` | Caller origin across mutator re-execution. |
| 36 | `P:2403`, `L:2464,2494,2572,3693,4269,4628` `appendRefOps`, `appendRefOpsIfBorn`, `commitRefChunk` | Check before drain and handoff. Use `rt` for every chunk. |
| 37 | `P:2378`, `L:5785–5900,1552` `namespaceLife`, `resolveNamespaceLife`, `C:387,782` `createNamespaceStep1` | Caller origin before first `Creating` insertion, including standalone resolution. |
| 38 | `C:736,853` `completeCreation`, `reconcileStaleCreator`, `K:93–96` `createCkptAtCreation` | Same `op` for initial `_ckpt`, promotion to `Live` or reconciliation. |
| 39 | `P:1287` `cancelIdleOwnCreatingRows`, `L:777–795`, `C:689` | One scheduler admission before selection. Keep stop predicate and cursor. |
| 40 | `L:1682,1216,1425,1457` `ensureRefTableRecovered`, `runRecoveryWalkOnce`, `K:163` | `rt` for checkpoint stamp and seal, including read triggers, restart and takeover. |
| 41 | `L:3328,3407,3523,4247,4412` `ensureEpochOpenForAppend`, `stampBeforeFirstWrite` | `rt` for lazy or repeated stamp and epoch-opening seal. |
| 42 | `L:2839,2924–2935` `resolveWedgeOnce` | Frozen attempt origin and bytes, including during shutdown. |
| 43 | `P:2416`, `L:5027,5096,5126,5286–5314,5411,5455` `dispatchSnapshotPublisher`, `tryPublishSnapshotAndAdvanceCheckpointOnce`, `K:113,147` | Caller or scheduling `rt` through snapshot, pointer, retry and redispatch. |
| 44 | `L:5530,5556,5620,5661` `sweepStalePrecommitsForRead`, `maybeSweepStalePrecommits`, `sweepStalePrecommitsNow` | Selecting `rt` for all chunks. Successor starts from recovery. |
| 45 | `D:500,537–560,193–218` `decommissionPoolMember`, `writeTombstone` | Capture after admin open. Derive `admin_epoch` and tombstone from it. |
| 46 | `D:346–407,453,461–467,61` `drainVictim`, `deleteListedPrefix`, `Gc/CasOrphanManifestSweep.cpp:570–575,690` `sweepNamespace` | Admin origin across exact life drops, per-build debris, staging and server-root prefixes. |
| 47 | `R:471–493,882–889`, `S:1948,1991,2029,2050,2084` `MountLeaseRenewer::renew`, `renewOn` | Direct, startup redo and bounded admin calls resume the saved generation. Match renewer and writer fence at install. |

### Other durable authorities

`P:207–241` separates mount, GC and lease planes. GC has a teardown fence and generation zero. The lease protocol can run with the writer fence closed. Shared helpers take `CasOperation &` from their caller. No independent authority may resume old writer work.

| # | File and function | Authority and writes |
|---|---|---|
| 48 | `P:585–588` `Pool::open`, `Backend/CasProbe.cpp:99,245` `runCapabilityProbe`, `runIntentPrefixProbe` | Bootstrap or migration capability checks. Create, replace and remove probe keys, including write-once deletes. |
| 49 | `P:616,624`, `C:73` `initializeEmptyForNewPool`, `Pool/CasPoolMeta.cpp:150,203,99,70` `createOrValidate`, `admitOrValidate` | Bootstrap catalog, pool metadata and algorithm membership under open authority. |
| 50 | `S:607,633,672,681,718,787` `rejoinRetiredOwner`, `claimOwnerOrThrow` | Ownership protocol cleans the probe, fences the slot and creates or replaces the owner anchor. |
| 51 | `P:782,905,968,1663`, `S:822,1009,1145,1239` `allocateWriterEpoch`, `claimMount`, `fenceOwnClaim`, `claimMountAwaitingExpiry` | Startup, admin open or remount. Allocate epoch, claim, fence or retry under exact ownership. |
| 52 | `S:1745,1826,1953,1958,1991,2200,2275` `claim`, `start`, `renewForRemount`, `renewUntilDefinitive`, `terminate`, `release` | Serialized lease plane for initial anchoring, background renewal, parked redo and earned farewell. Install deadlines under the driver lease without a writer fence check. No data writes. A new slot token excludes prior conditional renewals. |
| 53 | `G:6108,6127,6243` `pulseHeartbeat`, `acquireOrRenewLease`, `giveBackRebuildLease` | GC heartbeat, GC lease and exact rebuild lease return on the GC plane. |
| 54 | `G:843,944,5418,5906` `runRegularRound`, `rebuildBaseline`, `S:1344,1375` `computeHeartbeatFloor` | GC observation and fencing of a dead mount, including this server. Keep that interference visible to the mount fence. |
| 55 | `G:6295` `drainCompletedRemoving`, `Gc/CatalogLifecycleReconciler.cpp:67,122,136` `reconcile`, `C:689,538,608` | GC cancels a proved stalled creator or deletes a proved completed `Removing` row at its cut. It never writes the foreground terminal append. |
| 56 | `G:2415,2726` `fold`, `Gc/CasBlobIntents.cpp:53` `createBlobIntent` | GC intent creation under fold evidence. |
| 57 | `G:4621,4789,5713,5922` `fold`, `rebuildBaseline`, `Gc/CasBlobInDegree.cpp:461,486,1019` `putDeterministicArtifact`, `foldDeltasIntoGeneration` | Deterministic runs and seals under regular or rebuild authority. |
| 58 | `G:1358,1456,5936` `runRegularRound`, `rebuildBaseline` | Outcome artifacts and conditional adoption of `gc/state`. Keep lease checks before the destructive tail. |
| 59 | `G:656,676,735` `sendIntentDeletes`, `performRedeleteIo`, `redeleteBlobs` | Token-bound blob deletes and write-once intent deletes. |
| 60 | `G:1553,5067,5108,5181` `deletePrefixWholesale`, `pruneSupersededGenerations` | GC handoff and obsolete generation prefixes after adoption. |
| 61 | `G:1609,1667` `runRegularRound`, `Gc/CasOrphanManifestSweep.cpp:707` `planManifestCursorPage` | Sealed removal bodies and nominated orphan manifests under GC floor, coverage, protection and cursor checks. Distinct from rows 33 and 46. |
| 62 | `G:4861–5031,635` `cleanupRefObjects`, `removeCohortWriteOnce` | GC-covered log and snapshot deletes, gated per chunk. |
| 63 | `G:478,533,566,166` `runNamespaceJanitor`, `Gc/CasNamespaceJanitor.cpp:58,193,34` `runOnePage`, `Gc/CasGcMaintenanceState.cpp:31` `casGcMaintenanceState` | GC janitor exact and write-once deletes, plus maintenance cursor writes. |
| 64 | `D:138,165,303–322,541–550,592` `rollBackTombstone`, `confirmClaimOrRollBack`, `verifyAndMark` | Dedicated control operation on the exact owner tombstone, claim or farewell. Can outlive the admin pool. No drain through this plane. |
| 65 | `Tools/CasMigratePool.cpp:364,510,567,830,724,240,267,955` `waitForNoLiveMember`, `rewriteGcState`, `removeMarkers`, `P:705` `raiseReaderFloorToRefChain`, `Pool/CasPoolMeta.cpp:115,126` | Offline migration probes, dead-slot fence, intent conversion, state rewrite, floor advances and marker cleanup. |
| 66 | `Tools/CasFsck.cpp:2009–2034` `removeLegacyMarkers` | Explicit repair authority for exact marker deletion. Ordinary inspection stays read-only. |

`casUpdate` and `casAdmitEntry` (`C:433,451`) have no production caller. Keep fixture-only helpers on explicit test operations.

## Acceptance plan

Preserve the regressions and positive controls in `src/Disks/tests/`. Adjust expectations where refusal moves earlier or cleanup changes.

| Existing coverage | Required result |
|---|---|
| `gtest_cas_fence_generation.cpp`, `gtest_cas_mount_runtime.cpp`, `gtest_cas_pool.cpp`, `gtest_cas_forget.cpp` | Both trip orders, deadline ordering, failed claim and lease redo, worker retry with and without another request, terminal intent, replacement, identity loss, both `FORGET` trips and earned farewell. |
| `gtest_cas_ref_writer.cpp`, `CASRefWriterRemount` | Stalled precommit, re-add and promote refuse. No new grant. Check the refusal counter and a fresh successful build. Keep scratch swept and still-live controls, single append count, wedge recovery and ambiguous removal. |
| Same suite and `gtest_cas_ref_catalog_birth_wiring.cpp` | Cover lookup, epoch open, carve, closure, flush, birth, checkpoint and drop. No successor work. Allow refusal before the catalog read. Keep `RemountDuringTheSweepEndsIt` and its live control. |
| `gtest_cas_writer_duties.cpp`, `gtest_cas_ref_chunked_flush.cpp`, `gtest_cas_ref_install_safety.cpp` | Check prior intent, unsent versus uncertain, actual body presence, queued duties, floor, followers, stops, allocation failure and earlier chunk failure. |
| `CASRefWriterAppendLane` and death-test variant, `gtest_cas_ref_statemachine.cpp` | Feed malformed ops under valid admission. Check older-epoch exception, healthy neighbour in release, equal and newer controls, and `TrustedReplayAcceptsACrossEpochPrecommit`. |
| `gtest_ca_transaction.cpp:2089–2405` | Keep `CASTransactionRepoint`, its allocation-failure exit test, both floor assertions and `CASTransactionRemount`. Verify base ref and blob after sweep and GC. Accept refusal at second open or move. |
| `gtest_cas_observability.cpp`, `gtest_cas_part_folder_access.cpp`, `gtest_cas_promote_republish.cpp` | Keep safe destruction, prepare handoff, invalidation and `already_committed`. Run detached, frontier and checkpoint fixtures with explicit admissions. |

Adjust these cases.

- `expectTypedSupersessionRefusal`, `RefusedStalledPrecommitLeavesNoDuty` and the superseded arm of `AbandonEventsNameWhatWasDone` must see a retained body, no cleanup request and no new duty. Check the reason. In a catalogued namespace, fold the old seal alone and verify retention. Fold a later epoch's record there and verify reclamation with all other gates clear. Keep immediate deletion for current cancellation and `PreAttemptRefusedPrecommitIsAbandonedWithItsBody`.
- In `CASRefWriterRemount.RefusedStalledPrecommitFailsAloneInItsBatch`, release the healthy leader independently if stale work refuses before enqueue. Also carve bad and healthy items together on a valid runtime.
- In `CASRefWriterRemount.CleanupDutyOfAnUnbornNamespaceBirthsNothing`, only a valid subsequent caller can drain. Check no namespace or `_ckpt` birth.
- In `CASWriterDuties.DropNamespaceOverloadsServicePendingDutyBeforeRemoval`, check both overloads settle after removal without a separate cleanup append.

### Forced orders

Use hooks, barriers and controlled clocks. Signal entry, force the competing action, release by scope guard and join. Never sleep. Assert hook entry and actual rearm or refusal. Journal the work's original identity, request key, tokens, submission, application and install separately. Repeat with a current origin as a positive control.

| Order | Expected result |
|---|---|
| Remount between generation and epoch, before accepting `Live` or during build registration. | Stale generation gives 210. No mixed pair or leaked sequence. A pre-startup factory binds on first real use. |
| Pass an origin to another pool with equal counters. | Expect `LOGICAL_ERROR` in release. Use `CAS_EXPECT_DEATH` in debug and sanitizer builds. |
| Park the first opener in capture. Signal from a second thread before `accessFor`. Release the first before waiting for the second. | One successful binding. Also force first admission to throw and verify a later opener can bind. |
| Resolve `dropRefIfPresent`, remount and repoint. Repeat with same-mount repoint and absence. | Retry on supersession, conflict on changed owner, success on absence. No birth or successor removal. |
| Open both plain families for rewrite, append and empty writes. Remount, replace bytes, finalize. Also interrupt conflict rechecks, delete and copy before source removal. | No stale reissue. Preserve replacement and source. An earlier copy can remain. |
| Remount after rename observation, before exact move, after equal-destination check or cross-namespace publication, and between table move or recursive drop iterations. | Keep published destinations. No successor drop or next iteration. |
| Move staged `A/old.txt` into buildless `B`, then move or link `C/new.bin` there. Remount before either transfer or before allocating `B`'s first build. Repeat for projections, `replaceFile`, removal marks and delayed inline, spill or local finalize. | Refuse the first stale step. Preserve destination contents, base and scratch refs. No successor build. |
| Pause before manifest create, blob publication, result adoption, relink promote or destruction. Mix origins before deduplication and equal content from different builds. | Refuse stale work. No proof import or byte retry. Cover S3 stream, native copy and local paths. |
| Expire the deadline without a trip. Abandon one private build now and another after a background `renewUntilDefinitive` renewal in the same generation. | The gate refuses the first cleanup and allows the second. Neither reports `superseded`. |
| Queue a duty, publish the successor epoch and trip again to defeat rearm. Try capture, then retry after successful rearm. | No current origin can be minted for the defeated epoch, so the duty and `minActive` stay unchanged. A current successor retires it once without duty I/O. |
| Park a drainer, remount, enqueue a successor duty and resume. Also enqueue from an old destructor. Retry both removal overloads on `Removing` with a duty and fail terminal append once. | The old caller cannot pop successor work. Failure keeps unsettled duties. Retry completes without birth or a cleanup append. |
| Pause remover A with an empty queue and `removal_attempt_active` set. Enqueue a duty. B with the same origin claims it and waits for A. Enqueue a lower sequence, then resume A. | A leaves B's claim untouched. B sees the terminal record, retires its claimed sequence once and releases the claim. The later enqueue stays pending. |
| Park at refreshed lookup, cold install or read-triggered recovery. Trip between snapshot and checkpoint and after the first of multiple sweep chunks. | No successor recovery by old work, later pointer or chunk. A fresh read recovers and sweeps independently. |
| Delay application or lose the reply after a successful check. Race old log create with the seal. Repeat with held delete, changed or repeated token and old renewal. Pause after durable create before install. | A valid old request may win. Replay or follow the seal. No stale reissue, deadline, proof or successor install. Reread shared hints. |
| Trip after a writer renewal commits but before `DriverLease::finish`. Run remount redo with the latch set and background renewal past the old deadline. | No stale writer deadline or recursive lock. Both lease-plane commits install their own attempt-based deadlines. Only rearm clears the latch. |
| Pause scheduler cancellation after selection, staging cleanup after listing and admin drain between prefixes. Remount while GC runs. | Mount work stops at the next check. GC follows its own lease. |

### Model and implementation checks

No model change is needed. The fence and store protocols are unchanged. `CaDiskLifecycle.tla` checks `TripDuringAttemptSurvives`, `TrippedMatchesGeneration`, `I1ForgetTerminal` and `I2EarnedFarewell`. Its intent race is broader than `P:1541`. Keep `main`, `fence_cond`, `witness_refusedrearm` and the expected failures for `sab_uncondrearm` and `sab_cond_notrip2`. Use forced orders and code inspection for C++ publication and caller coverage.

Add regressions first. Migrate ledger, callers, fixtures and benchmarks together. Trace each mint forward and each `create`, `replace`, `readModifyWrite`, `readModifyWriteOnPresence`, `submit`, `publish`, `remove`, `removeCurrent` and `removeManyWriteOnce` back to admission. Include direct storage, copies, callbacks and read-triggered maintenance. Check request counts.

Plan `CAS*` in debug, release and ASan + UBSan, with and without S3, allocation injection, TSan and 200 repeats of changed concurrency tests under load. Keep the Fast build, style and CAS regression gates. Leave local names, fixture wiring and commit boundaries to the implementer. No data migration. Keep performance work separate.

## Goal and review mapping

| Goal or finding | Design rule and inventory rows |
|---|---|
| Fence rearm | One conditional rearm from the step-zero word. Keep both `FORGET` trips. |
| A1, CAS-391 | 24–27. Check staged ID and origin before re-add, refuse stale work, allow fresh retry. Keep the one-sided ledger check. |
| A2, CAS-391 | Trusted replay accepts historical cross-epoch grants. The `cas-fsck` check stays open. |
| A3, CAS-379 | 26, 37–38. Stop stale birth. Prior birth can leave an empty `Live` row. Same-mount life binding stays open under CAS-379 and CAS-42. |
| A4, CAS-624 | 28–29, 33, 61. Try private cleanup immediately within the same domain and generation. Deadline expiry can block it. Superseded `NotAttempted` builds leave bodies to the orphan sweep. Catalogued namespaces need a later epoch's record folded there. Protect possible grants. |
| A5, CAS-548 | 44. Select, append and measure progress on one runtime. |
| CAS-350 test | `AdmittedFlushAtARemountStartRetriesLater` releases the flush after epoch publication, before detach. Expect retry without increasing `CASRefAppendSealRejected`. Reacquire stays open. |
| C1 | 7–8. The replacement cannot publish swept scratch content. |
| Round 4 I1 | 34–43. Match origins on resident, refreshed and cold paths, including birth and checkpoint. |
| Round 4 M1 | 30. Cancel under the origin that observed `Creating`. |
| Round 5 I1 | 16–20. Validate both sides before transfer. |
| Round 5 I2 | 9. Check both scratch removals inside the closure. |
| Round 5 I3 | 26, 28–29. Typed prequeue refusal and non-creating drain. |
| Round 5 I4 | 11. Remove only the observed binding. |
| Round 5 I5 | 1–2. Bind both verbatim buffers at open. |
| Rename | 17–22. Carry exact source through republication and drop. |
| Round 6 | 6, 15–20. Preserve destination origin before its first build. Bind delayed finalizers, removal marks and verbatim moves. |

### Backlog

| Item | Disposition |
|---|---|
| 1. R2-3, `Removing` retry blocked by duty | Absorbed by rows 30–32. Both wrappers bypass ordinary drain. |
| 2. R2-4, worker stop during renewer replacement | Separate driver-state fix for installation and abandoned claims. |
| 3. R2-6a, promoted candidate counted as swept | Separate accounting fix. |
| 4. R2-9, partial commit after repoint | Separate outcome decision. Never finish later parts under fresh authority. |
| 5. Round 3 I2, allocation before new-part outcome slot | Separate move or preallocation fix. Preserve conditional rollback. |
| 6. Round 3 I3, `materializeCommitted` and fold diagnostics | Separate post-commit exception safety work. |
| 7. Round 3 I4, multiple intents per build | Retain possibly granted bodies. Full tracking or forbidding the second intent stays separate with CAS-196. |
| 8. Round 3 M3, trip before `noteRemounted` | Separate lifecycle reporting fix. The closed fence still refuses. |
| 9. Remaining `noexcept` allocations | Separate audit. Keep cleanup and handoff bookkeeping nonthrowing. |
