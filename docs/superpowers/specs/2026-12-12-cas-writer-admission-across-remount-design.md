# CAS writer admission across self-remount

## Decision

Bind each operation to one immutable `MountIncarnation`. Pin a metadata transaction on its first effective operation, including buffer open. Give its builds, callbacks and cleanup work that same value. Bind a ref runtime once and reject a caller from any other incarnation before giving it the runtime.

Close the last gap at the transport. Count actual mutating attempts across the final fence check and the call into storage. After tripping the fence, a remount may proceed to a new claim only when those attempts have settled. Retry a busy remount. Keep the fence closed if the store might still apply an unanswered request.

This last choice has an availability cost. The branch allows rearm in some cases where an earlier request can still land. I chose the literal storage guarantee in the request. With the current store contract, unconditional automatic recovery in those cases is impossible. The owner decision at the end concerns that trade-off.

Scope is PR A on `e33792c213b1`, relative to `e3f122864955`. This is a design. The code, model and tests cited below are the inputs.

## Intent and why

A rewrite can precommit a scratch manifest, stall and lose its mount. A successor can sweep the precommit. GC can then delete the last copy of a blob. If the rewrite obtains a new build on resumption, it can publish a reference to that deleted blob. A much shorter example is `dropRefIfPresent`. It sees a part, stops, then drops whatever the same name means on the new mount.

Both survive correct checks on every individual store request if the caller can ask for today's authority halfway through. A check at `commit` also comes too late for a rename or a verbatim file. Six review rounds have moved checks from one side of such gaps to the other. The unit that needs an identity is the work that produced the decision or bytes.

### Goals

- Cover immediate writes, buffered writes, composite operations, maintenance reached from reads, background tasks and compensation. Make an omitted admission a compile error at the write interfaces.
- Keep the ordinary single-mount path, batching, exact ownership checks, source confirmation, retry accounting and refusal classes. Let a new operation run after a successful remount even if an old buffer still exists.
- Distinguish a refused mutation from one whose result is unknown. A refused write must reach its caller as a retryable exception. Preserve truthful terminal and missing-object results.
- Make the audit small. Review the places that can mint authority, transfer an independently owned result, or cross into a mutating transport.

### Non-goals and anti-goals

No atomicity across parts, cross-namespace rename journal, new protection for same-mount namespace rebirth, general repair of old logs, or new takeover rules for a different process. No change to GC eligibility or the separate batch-delete performance work. No new setting, unbounded wait for idle writers, lock across I/O, automatic replay on a fresh mount, epoch guessed from a file name, or cleanup using greater privileges than the original writer.

### Constraints

Keep the store format frozen at `26.6.4`. Preserve the existing `HEAD` before blob `PUT`, conditional tokens, envelopes, log order, checkpoint protocol, mount slot protocol and read-back steps. Manifest staging remains a create without a preliminary `HEAD` (`B:731–735`). Add no remote operation for admission. Retain the deadline, lease margin, caller budget, owner cancellation and `FORGET` ordering. A lost admission uses the existing `NETWORK_ERROR` family. Do not turn an exception into a weaker write. Keep changes inside CAS except for a genuine missing transport completion signal. Tests force order with hooks, barriers and controlled clocks.

## Approaches considered

**Explicit admission with bound owners and a short send guard, chosen.** Reuse the existing capture and request-resume mechanism. Pass the value through unbound interfaces. Store it where the code already owns a lifetime. A transaction then covers every future overlay operation without tracking which entries have acquired a build. A single physical boundary protects the interval after the last check. This costs signature changes and a pair of atomic operations on a normal mutation.

**Only give each incarnation its own runtime or object graph.** Detaching a runtime already helps queued appends. A caller parked after reading a name can still ask its pool for a successor runtime. Plain objects, empty overlays, remote staging and deferred cleanup have no ref runtime. Replacing the whole pool graph would duplicate the renewer, caches, GC wiring and worker lifetime management. Use a bound runtime below the handoff.

**Drain or cancel all admitted operations.** A query can keep a buffer, prepared part or transaction alive indefinitely. A blocked leader can need the very worker doing the drain. Cancellation leaves a race with the next send and cannot recall a request the store accepted. Restrict the new drain to the interval in which the operation can physically land. Keep existing recovery and publisher quiescence.

**Require storage to compare the mount at apply time.** This would also settle the lost-reply case. The existing conditional operation compares the target object's token. A mount slot is a different key. An extra read has the same race. An atomic cross-key predicate, enforced revocation or incarnation-specific layout would need a different backend contract or protocol and owner approval.

## Design

### Invariant

**For every durable effect under a mount lease, the incarnation that admitted the work producing it is the last successfully armed incarnation of that pool at the instant the store applies the effect.** Origin is immutable across all descendants. A trip can precede completion of an already admitted attempt. The dividing line is the successful rearm, including the first moment another thread can use it, before `noteRemounted`. Store application means a visible object creation, replacement or removal, including staging objects. Local scratch, buffered multipart pieces with no published key and cache changes have no such effect.

Independent GC, bootstrap, ownership and offline operations have their own authority. They can span a writer remount where their protocols allow it. They cannot accept a continuation of a mount write. The inventory below names both sets.

### References and counting

Paths are relative to `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. Numbers refer to the unmodified head. A short file name in a line reference expands as follows.

| Name | File | Name | File |
|---|---|---|---|
| `M` | `ContentAddressedMetadataStorage.cpp` | `T` | `ContentAddressedTransaction.cpp` |
| `P` | `Pool/CasPool.cpp` | `R` | `Pool/CasMountRuntime.cpp` |
| `A` | `Parts/PartFolderAccess.cpp` | `B` | `Pool/CasPartWriteTxn.cpp` |
| `L` | `Pool/CasRefLedger.cpp` | `O` | `Pool/CasPlainObjects.cpp` |
| `C` | `Pool/CasRefCatalog.cpp` | `K` | `Pool/CasRefCkpt.cpp` |
| `S` | `Pool/CasServerRoot.cpp` | `G` | `Gc/CasGc.cpp` |
| `D` | `Tools/CasDecommission.cpp` | `Q` | `Backend/CasRequests.cpp` |

I traced `create`, `replace`, `readModifyWrite`, `readModifyWriteOnPresence`, `submit`, `publish`, `remove`, `removeCurrent` and `removeManyWriteOnce` through the request engine and backend. I also looked for direct object storage writes, copies, buffer finalization and deletes. In the other direction I followed `appendRefOps`, `appendRefOpsIfBorn`, `appendRefOpsOnRuntime`, catalog and checkpoint writers, `admit` and `resume` to their callers. This catches maintenance that starts with a read and mutations executed through the request engine's read loop.

Count one route per distinct write decision or separately authorized continuation in the tables. Several can run in one transaction. Group callers with the same decision and authority, aliases, loops, transport variants and retries. The common append machinery is described once below. The numbers index these routes. A route can issue many physical requests.

### Incarnation and access

Use the `MountIncarnation` already at `Pool/CasPool.h:369`. Move its definition to `Pool/CasMountIncarnation.h` so builds and the ledger can own it without including `CasPool.h`. The following are proposed C++ signatures. Names in the CAS namespace omit `DB::Cas::`. Declarations in existing classes show only the changed surface.

```cpp
struct MountDomain final
{
    const bool writable;
};

class MountIncarnation final
{
public:
    MountIncarnation(const MountIncarnation &) noexcept = default;
    MountIncarnation & operator=(const MountIncarnation &) = delete;
    uint64_t generation() const noexcept;
    uint64_t writerEpoch() const noexcept;
    LiveEpochPair epochs() const noexcept;
    bool operator==(const MountIncarnation &) const noexcept = default;

private:
    friend class Pool;
    MountIncarnation(std::shared_ptr<const MountDomain> domain_, uint64_t generation_, LiveEpochPair epochs_) noexcept;
    std::shared_ptr<const MountDomain> domain;
    uint64_t fence_generation;
    LiveEpochPair live;
};
```

Allocate one tag per `Pool`. A shared tag keeps addresses unique while any copy survives. It has no pool back-pointer. Two opens of the same durable pool can have equal counters. Compare the tag too. No default, integer conversion, aggregate initializer, assignment or setter. Copying is nonthrowing. Use construction, including `emplace` in one-shot storage. Keep tokens out of serialized types.

`Pool::captureMountIncarnation` at `P:693` already sandwiches the epoch read. Read the original generation, read `CasMountRuntime::liveEpochPair` (`R:379–392`), then `checkFenceOrThrow` for the original generation. Keep the capture hook. Keep `readFence`'s deadline, boot clock, state order (`R:122,181,202`). A mixed pair can never pass the final check. Do not loop to find a live successor. The pair supplies the epoch for manifests, slots and staging keys and the recovery boundary for that same mount. Only compare current counters to reject, classify or diagnose.

Keep `ref_name_slots_epoch` in `ColdAdmission` (`L:853–877,900–960,2281–2286`). It protects slot installation across a clear. Production clears in the lost interval. It adds no discriminator to a live writer. Keep exact retirement, invalidation, namespace incarnation and runtime identity tests for races within that interval or within one mount.

```cpp
// Pool, private root factory and public resume-only operations
MountIncarnation captureMountIncarnation() const;
void requireCurrent(const MountIncarnation & origin) const;
CasOperation resumeMount(const MountIncarnation & origin, Liveness alive = {},
                         std::function<void(uint64_t)> pause = {});

// MountRequests, the view passed to the ledger and plain objects
CasOperation resume(const MountIncarnation & origin, Liveness alive = {},
                    std::function<void(uint64_t)> pause = {}) const;
void requireCurrent(const MountIncarnation & origin) const;
```

`MountRequests` has a private `MountRequests(std::shared_ptr<const MountDomain> domain_, CasRequests & plane_)` constructor accessible to `Pool`. It holds the domain and a private reference to `mount_requests`. Add `bool MountIncarnation::belongsTo(const MountDomain & candidate) const noexcept` for pointer comparison. Only `Pool` can construct an incarnation. `resume` checks domain and returns `CasRequests::resume(origin.generation(), ...)`. It cannot admit. `requireCurrent` checks domain and the live fence, including the deadline. Keep actual budget checks in `CasOperation`. Use the existing typed retry-later helper on mismatch. Use a read-only view for fresh pure reads such as `CasManifestReader`, lists, and slot probes. It must not expose a `CasOperation` with write methods to a caller that can start a mutation. Pure reads within a writer may also resume its token.

Remove the public raw `Pool::mountRequests` escape (`Pool/CasPool.h:826`). Keep raw `CasRequests::admit` and integer `resume` inside the plane implementation and independent authorities. Restrict `openRequests`, `poolBackendPtr` and raw storage access to the named GC, lifecycle, diagnostics, tools and staging adapters. For example, expose a read-only probe to `M:1347` and `src/Storages/System/StorageSystemContentAddressedMounts.cpp:192`. Do not pass an open plane to the ledger or transaction. Retain test access through a fixture friend. Check callers of the factories and direct transports in review. C++ cannot stop a developer deliberately opening a new backend.

**Minting sites.** Limit private capture access to the storage entry gate, startup staging sweep, `Pool::cancelIdleOwnCreatingRows`, the admin claim owner, and the narrowly scoped private debris collector below. Provide a fixture-only root for standalone tests and benchmarks. A standalone pool operation starts at its outer caller with one such admission. There is no production convenience overload that captures in `beginPartWrite`, a read helper or a name-based mutator. The ordinary renewer has a separate serialized driver entry described below. An independent request from a user after a retry is a new root.

### Where work starts

```cpp
// ContentAddressedMetadataStorage, next to PoolAccessSnapshot
struct AdmittedAccess
{
    PoolAccessSnapshot access;
    Cas::MountIncarnation origin;
};

std::optional<AdmittedAccess> beginAccess(CasOpClass op) const;
std::optional<AdmittedAccess> resumeAccess(CasOpClass op, const Cas::MountIncarnation & origin) const;

// ContentAddressedTransaction
std::optional<ContentAddressedMetadataStorage::AdmittedAccess> accessFor(CasOpClass op);
std::once_flag bind_once;
std::optional<Cas::MountIncarnation> origin;
```

- Preserve the six-class gate (`M:1279–1330`). Use one `pointer_mutex` snapshot of pool and part access (`ContentAddressedMetadataStorage.h:628–644`). On that pool, sample the generation **before** accepting `Live`. To keep terminal error precedence, split capture into the initial sample and private `MountIncarnation Pool::finishCapture(uint64_t generation) const`. Perform the lifecycle decision between them. The zero-argument factory uses the same two steps. Never run a successful `checkOpAdmitted` and then start a separate capture. Resume uses that same lifecycle classifier and the saved value. No lock spans a hook or I/O.
- Empty access means the existing settled `Vanished` answer `TruthAbsent` for `Remove` or `Probe` only. Preserve null-pool, `IdentityLost`, transient, read-only and factory behavior. Only a writable mount can mint write authority. For observe-only opens (`P:449–471,655`), pass the same-shaped read context with `domain.writable == false`. It cannot schedule write maintenance, acquire a mutable runtime or issue a `MutationAccess`. The unarmed default deadline alone is permissive (`Pool/CasMountRuntime.h:136–144`). Pure reads that cannot initiate maintenance need no token. A read that can recover, sweep or schedule publication enters once at the outer read gate and passes its access through every helper. Preserve the existing read-path insulation of best-effort maintenance.
- `createTransaction` (`M:1383`) and the generic wrapper (`src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp:117,303,689`) can precede startup. Keep construction inert. At the first effective operation use `std::call_once` to bind the transaction, before resolving a route's durable state, changing the overlay, handing out a buffer, or acknowledging admission. Store only the origin. The winning caller can use the returned snapshot. Other callers use `resumeAccess`. If the first call returns `TruthAbsent`, the completed flag with empty origin means terminal absence. Reapply the terminal classifier on subsequent calls. Refuse an unexpected live replacement and require a new transaction. A throwing first admission publishes nothing. All later calls validate the saved value. Never reset it, including after clearing the final staged entry. This synchronizes binding only. Keep the existing rules for concurrent overlay mutation.
- Bind at the outside of `tryCreateWriteBuffer` and direct `writeFile`. The zero-limit wrapper currently opens eagerly (`src/Disks/IO/WriteBufferInlineOrBlob.cpp:25–34`). Capture by value and preserve the owner pin even if creation, spill or finalization runs later on another thread. Re-enter with `resumeAccess` only. Relink starts at `prepareAdoptFromManifest` before decode. Commit of a transaction with work always resumes. Preserve the empty commit class and no-op directory and attribute methods (`T:1321,1329,1564,1577`).
- Use the returned snapshot throughout the call. A transaction helper cannot call a public read gate to reacquire a current mount. Pass access through `readableNamespaceFilesLife`, `detachedRefNames`, `movingRefNames`, `stagingFor` and nested path helpers. A fresh standalone read of a committed object is new work. A buffered append prefix, overlay entry or held copy proof is already owned.

### Required signatures

In these declarations `Origin` means exactly `const MountIncarnation &`, and `BuildOps` means `std::function<std::vector<RefOp>(const RefTableState &)>`. They are notation for the spec. Existing trailing defaults and qualifiers survive unless shown otherwise. Rename the `RootMutationOrigin` parameter to `source` where needed. Put the argument first so a missed call cannot silently bind a boolean or an optional epoch. There is one public shape per operation.

```cpp
// Pool
PartWriteTxnPtr beginPartWrite(Origin origin, PartWriteInfo info);
void enqueueWriterCleanupDuty(Origin origin, const RootNamespace & ns, const String & ref_name,
                              const ManifestRef & manifest, uint64_t build_seq) noexcept;
void drainWriterCleanupDuties(Origin origin, const RootNamespace & ns);
template <typename Mutation>
decltype(auto) mutateRefsAfterWriterCleanup(Origin origin, const RootNamespace & ns, Mutation && mutation);

// PartWriteTxn
PartWriteTxn(PoolPtr store_, UInt128 build_id_, uint64_t build_seq_, MountIncarnation origin_, PartWriteInfo info_);
Origin admission() const noexcept;

// Pool and CasRefLedger
WriteResult stagingPutIfAbsent(Origin origin, const String & key, const String & bytes);
RefTxnId appendRefOps(Origin origin, const RootNamespace & ns, MutationScope scope, BuildOps build_ops,
                      RootMutationOrigin source, RootMutationKind kind, bool skip_stale_precommit_sweep = false);
std::optional<RefTxnId> appendRefOpsIfBorn(Origin origin, const RootNamespace & ns, MutationScope scope,
                                           BuildOps build_ops, RootMutationOrigin source, RootMutationKind kind);
void dropRef(Origin origin, const RootNamespace & ns, const String & ref_name);
void updateRefPublishedAt(Origin origin, const RootNamespace & ns, const String & ref_name,
                          std::function<void(RefPublishedAtUpdate &)> mutator);
DropNamespaceStats dropNamespace(Origin origin, const RootNamespace & ns);
DropNamespaceStats dropNamespace(Origin origin, const NamespaceLifeId & life);
NamespaceLifeId namespaceLife(Origin origin, const RootNamespace & ns);
bool tryPublishSnapshotAndAdvanceCheckpointOnce(Origin origin, const RootNamespace & ns);

// CasRefLedger
std::shared_ptr<RefTableRuntime> acquireReadableRefTableRuntime(Origin origin, const RootNamespace & ns);
std::shared_ptr<RefTableRuntime> acquireMutableRefTableRuntime(
    Origin origin, const RootNamespace & ns, UnbornNamespace unborn = UnbornNamespace::Birth);
std::optional<NamespaceLifeId> namespaceLifeAdmittedAt(Origin origin, const RootNamespace & ns, UnbornNamespace unborn);
RefTableRuntime(uint64_t runtime_id_, NamespaceLifeId life_, MountIncarnation origin_);
void cancelIdleOwnCreatingRows(Origin origin, const Liveness & alive, std::function<void(uint64_t)> pause,
                               const std::function<bool()> & stop_requested = {});

// Pool and CasPlainObjects
void putNamespaceFile(Origin origin, const NamespaceLifeId & life, const String & name, const String & bytes);
void removeNamespaceFile(Origin origin, const NamespaceLifeId & life, const String & name);
void putMountpointObject(Origin origin, const String & key, const String & bytes);
void removeMountpointObject(Origin origin, const String & key);

// CachedPartFolderAccess
PreparedPartWrite prepareEntries(Origin origin, const PartRefKey & dst,
                                 const std::vector<ManifestEntry> & entries, ProvenanceOp op);
CommitOutcome publishEntries(Origin origin, const PartRefKey & dst, const std::vector<ManifestEntry> & entries,
                             ProvenanceOp op, PublishPolicy policy = {});
CommitOutcome repointRef(Origin origin, const PartRefKey & key, std::vector<ManifestEntry> entries,
                         ProvenanceOp op, const ManifestRef & expected);
std::optional<RefRename> renameCommittedRef(Origin origin, const PartRefKey & src, const PartRefKey & dst,
                                          const std::optional<ManifestRef> & expected = std::nullopt);
std::optional<RefRename> republishRef(Origin origin, const PartRefKey & src, const PartRefKey & dst,
                                    const std::optional<ManifestRef> & expected_source = std::nullopt);
bool moveRefExact(Origin origin, const PartRefKey & src, const PartRefKey & dst, const ManifestRef & expected);
void dropRef(Origin origin, const PartRefKey & key);
void dropRefIfPresent(Origin origin, const PartRefKey & key);
void dropRefBestEffort(Origin origin, const PartRefKey & key) noexcept;
bool dropRefIfMatches(Origin origin, const PartRefKey & key, const ManifestRef & expected) noexcept;
Removal dropRefExact(Origin origin, const PartRefKey & key, const ManifestRef & expected);
void dropNamespace(Origin origin, const RootNamespace & ns);
```

For the following mechanical signature changes prepend exactly `Origin origin,` to the head declaration. No old overload remains on the writer surface.

| Class | Methods |
|---|---|
| `Pool` and `CasRefLedger` | `resolveRef`, `resolveRefPinned`, `listRefs`, `hasAnyRefWithPrefix`, `namespaceFilesLifeIfReadable`, `namespaceStillLogicallyPresent` |
| `CasRefLedger` | `resolveRefOnRuntime`, `dropNamespaceImpl`. In cold install and `resolveNamespaceLife` replace the incoming raw generation with `Origin`, derive both epoch fields from it. |
| `CachedPartFolderAccess` | `getView`, `resolve`, `existsRef`, `resolveCopySource` |
| `CasPlainObjects` | `casPutObject`, `casRemoveObject` |
| `Pool` and `CasMountRuntime` | `cancelInflightBuildsForNamespace` (`P:2434`, `R:346`) and its injected callback in the ledger |
| Decommission | `writeTombstone`, `drainVictim`, `sweepNamespace`. Within them use `resumeMount`. |

For removal retries inject `std::function<void(const MountIncarnation &, const RootNamespace &)> drain_claimed` into `CasRefLedger` next to the existing cancellation callback. It invokes `void Pool::drainClaimedWriterCleanupDuties(Origin origin, const RootNamespace & ns)` only under an existing drainer claim. Invoke it only when the removal holds a claim with pending duties. The claim keeps the captured prefix length. Decrement that length with each pop. Normal mutations continue to call `drainWriterCleanupDuties` until the queue is empty.

A bound receiver supplies the argument below that boundary. Keep `PartWriteTxn::stageManifest`, `precommitAdd`, `putBlob`, `promote` and `abandon`, `PreparedPartWrite::promote` and `abort`, and `promoteBuild` on their current signatures. Check the target pool against the build's origin. Make `Pool` the sole production builder. Make raw entry and evidence imports private to the transaction, confirmed copy, relink and replacement paths. Give `ContentAddressedTransaction` access to the private storage snapshot as a friend. Keep `appendRefOpsIfBorn` on `Pool` internal to exact cleanup and removal. Its forwarding path preserves drain ordering. The drainer itself calls the ledger directly.

### Durable writes under mount authority

In the tables `tx` means the one saved transaction origin. `build` and `rt` mean the immutable value held by a build and `RefTableRuntime`. `op` is a request operation resumed from that value. A reference to a later row identifies a shared stage.

| # | Decision and call sites | Admission and effect |
|---|---|---|
| 1 | `T:1127,1172,1196–1205` `tryCreateWriteBuffer`, `writeFile`, `P:1416`, `O:44,9–19` `putNamespaceFile` | `tx` before resolving or creating the life. Capture life, append prefix and origin. Resume at finalize for the entire conditional rewrite. |
| 2 | `T:1217` `writeFile`, `P:2105`, `O:77,9–19` `putMountpointObject` | Same open rule for loose files, including append and empty bodies. Never refresh a stale buffer on conflict. |
| 3 | `T:1238–1275,2312–2334` `writeFile`, `CaContentWriteBuffer::finalizeImpl` | `tx` supplies staging epoch and the direct S3 publication guard. Keep the staging key and finalizer together. |
| 4 | `T:262–287` `cleanupPendingTempFiles` | Commit, failed commit and destruction use `tx` for each remote staging delete. Stale cleanup leaves private debris to row 5 and reports the skip. Local unlink is independent. |
| 5 | `M:922–932` `startup`, `S:2287–2306` `sweepOwnMountStaging` | One fresh maintenance admission before listing. Derive the live epoch from it. Guard every direct delete. The worker can already remount (`P:1070`). |
| 6 | `T:1277–1316,1056,183,223,684` `writeFile`, `stageBlobPartFile`, `stagingFor`, `buildFor` | Inline, local, spill, S3 callback and autocommit use `tx` from open through overlays and rows 7–8. No local or inline finalize can start a fresh build. |
| 7 | `T:781,842,876,518–528,772` `commit`, `tryCommit`, `publishStaging`, `precommitAndUpload`, `A:354` `promoteBuild` | New part. Same `tx` for all parts, manifest, precommit, confirmation, uploads and promotion. |
| 8 | `T:637–742` `publishStaging`, `A:778,557,525` `repointRef`, `publishEntries`, `prepareEntries` | Rewrite. Scratch build, merged entries, replacement build and scratch abandon inherit `tx`. Keep canonical-equality and expected-base tests. |
| 9 | `T:703,1807` `publishStaging` and `moveDirectory`, `A:923–961` `dropRefExact` | Both scratch replacements use `tx` for observation and conditional removal before publishing anything else. |
| 10 | `T:861` `commit`, `A:896,923` `dropRefIfMatches` | Conditional rollback keeps `tx` and the newly created manifest identity. Never borrow the successor to compensate a partial commit. |
| 11 | `T:1350–1371,1395,1451–1467` `removeDirectory`, `removeRecursive`, `A:830–858` `dropRefIfPresent` | Part, shadow, detached and moving refs. `tx` before listing or resolving. Carry the observed manifest into row 9's exact primitive. |
| 12 | `T:1400,1426,1441` `removeRecursive`, `A:977` `dropNamespace` | Table, shadow table and backup-prefix loop all retain `tx` across every row, including prior list results. See rows 30–32. |
| 13 | `T:1483–1490,2042–2059` `removeRecursive`, `unlinkFile`, `P:2100`, `O:72,35–41` `removeNamespaceFile` | `tx` before non-creating resolution, enumeration or existence test. Keep it through every `removeCurrent` re-HEAD. |
| 14 | `T:2062–2073` `unlinkFile`, `P:2120`, `O:97,35–41` `removeMountpointObject` | `tx` covers probe and exact-token delete, including `if_exists`. |
| 15 | `T:1976–2036` `unlinkFile`, `T:618–734` `publishStaging` | A removal-only part edit stores marks with no build. The overlay still belongs to `tx`. Its rewrite uses row 8. |
| 16 | `T:1495–1559,360,411,436` `createHardLink`, `confirmCopySources`, `retargetCopySource`, `adoptStagedBlob`, `A:645` `resolveCopySource` | Both staged and committed sources use `tx`. Keep pins and the source confirmation after the protective edge. |
| 17 | `T:1584,1617–1635` `moveDirectory` | Whole table. `tx` before enumeration, through every republish, namespace-file copy, destination birth and source namespace drop. |
| 18 | `T:1657,1705–1763,1800,1817` `moveDirectory` | Projection and part rekeys, staged merges and committed rename all use `tx`. The unstaged branch has no build to consult. |
| 19 | `T:1826,1866–1868,1890–1891` `moveFile` | Table and loose copy then remove. Use `tx` for source observation, destination write and source delete, including a trip after the copy. |
| 20 | `T:1903–1956,1958–1973` `moveFile`, `replaceFile` | Same-part, cross-part, delegated directory moves and destination erasure use `tx` before the first change. |
| 21 | `A:679–720` `renameCommittedRef`, `moveRefExact` | Retain `tx` across both resolutions and the same-namespace atomic owner move. Carry the observed manifest to row 22 if republication is needed. |
| 22 | `A:568–642` `republishRef` | Same or different namespace, including equal destination and destination race. Original origin covers prepare, confirm, promote and exact source drop. A new destination stays committed on source failure. |
| 23 | `M:2433–2495,2360,2399` `prepareAdoptFromManifest`, `PreparedRelinkOverPartWrite::promote`, `A:438,470,511` `PreparedPartWrite` | Fresh relink admission before decoding. The prepared build owns it through delayed promote, abort, move and destruction. Preserve the sender's protection and unresolved-promote rules (`src/Storages/MergeTree/DataPartsExchange.cpp:1701`). |
| 24 | `P:1967–1989` `beginPartWrite`, `B:659–735` `stageManifest`, `P:2429`, `L:327–332` `stagingPutIfAbsent` | Build inherits its caller. Use it for the immutable manifest create. Remove the fresh `admit` in the ledger helper. |
| 25 | `B:280,296,308,352,419,532` `putBlob`, `uploadBlobDetached`, `mergeBlobUploadResults`, `ensureBlobPresent`, `T:573,2108` `fanOutBlobUploads` | Each task resumes `build`. Preserve observe, intent and publication loops for streams and native copies. The staging reader also resumes it. |
| 26 | `B:786–925` `precommitAdd` | `build` through cleanup drain, birth and queue. Includes already-committed and already-precommitted paths. Preserve proof of who staged the manifest. |
| 27 | `B:953,992,1050,1150,1163` `promote` | `build` for consumption, committed grant, repoint, old-owner removal and published-at operations in the same append. |
| 28 | `B:1243,1334` `abandon`, `T:148,382,742`, `A:438,511` | A possibly submitted grant owes an exact precommit removal under `build`. Use the non-creating lane. Destruction hands off a failure to row 29. |
| 29 | `B:232` destructor, `P:1836,1886,1926` `enqueueWriterCleanupDuty`, `drainWriterCleanupDuties` | Duty owns `build`. The next valid caller can service the queue. An old duty cannot issue a write after remount. |
| 30 | `L:6069–6097` `dropNamespaceImpl`, `C:689` `cancelStalledCreating` | Original caller through first catalog read and exact `Creating` cancellation. Remove `initial_op = mount_requests.admit()`. |
| 31 | `L:6231,6267,6302` `dropNamespaceImpl`, `C:492` `beginRemoving` | Same origin for closing admission, `Live` to `Removing` and reread. Preserve the uncertain-row barrier. |
| 32 | `L:6342–6401` `dropNamespaceImpl`, `R:346` `cancelInflightBuildsForNamespace` | Same `rt` for terminal binding removals and `RemoveNamespace`, including retries by exact life. Filter post-durable build cancellation by origin. |
| 33 | `B:1272,1291,1409–1431` `cleanupStagedManifestDebrisBestEffort` | Original build for same-mount private cleanup. A separately proven never-submitted body can be reclaimed afresh as described below. No re-admission of a pending delete. |
| 34 | `A:824,861` `dropRef`, `dropRefBestEffort`, `P:2243`, `L:5714–5720` `dropRef` | Explicit caller origin for the by-name pool API and best-effort variant. Row 11 no longer discards identity here. |
| 35 | `P:2251`, `L:5755–5763` `updateRefPublishedAt` | Caller origin before running the mutator. Re-execution in a batch cannot change it. |
| 36 | `P:2403`, `L:2464,2494,2572,3693,4269,4628` `appendRefOps`, `appendRefOpsIfBorn`, `commitRefChunk` | Generic owner transition and direct append callers. Check origin before any drain or runtime handoff. Every chunk uses `rt`. |
| 37 | `P:2378`, `L:5785–5900,1552` `namespaceLife`, `resolveNamespaceLife`, `C:387,782` `createNamespaceStep1` | Caller origin, even for standalone life resolution and first plain write. Protect the first `Creating` insertion. |
| 38 | `C:736,853` `completeCreation`, `reconcileStaleCreator`, `K:93–96` `createCkptAtCreation` | Same `op` for helping creation, initial `_ckpt`, promotion to `Live` or exact stale-creator reconciliation. |
| 39 | `P:1287` `cancelIdleOwnCreatingRows`, `L:777–795`, `C:689` | A scheduler tick starts a mount operation. One capture before selecting candidates. Keep the stop predicate and cursor. |
| 40 | `L:1682,1216,1425,1457` `ensureRefTableRecovered`, `runRecoveryWalkOnce`, `K:163` | Recovery resumes `rt` for checkpoint stamp and tombstone create, even on a read, restart or waiter takeover. |
| 41 | `L:3328,3407,3523,4247,4412` `ensureEpochOpenForAppend`, `stampBeforeFirstWrite` | `rt` for lazy or repeated stamp and epoch-opening tombstone before the data chunk. |
| 42 | `L:2839,2924–2935` `resolveWedgeOnce` | Resume the frozen attempt's origin and exact bytes. Applies also during shutdown. A new runtime only recovers durable history. |
| 43 | `P:2416`, `L:5027,5096,5126,5286–5314,5411,5455` `dispatchSnapshotPublisher`, `tryPublishSnapshotAndAdvanceCheckpointOnce`, `K:113,147` | Explicit caller or scheduling `rt` covers snapshot creation, pointer advance, retry and redispatch. Each write is guarded. |
| 44 | `L:5530,5556,5620,5661` `sweepStalePrecommitsForRead`, `maybeSweepStalePrecommits`, `sweepStalePrecommitsNow` | Scheduling `rt` owns the whole sweep. Every chunk stays on it. A successor constructs its own candidate set from recovery. |
| 45 | `D:500,537–560,193–218` `decommissionPoolMember`, `writeTombstone` | Capture once immediately after admin open. Derive `admin_epoch` from it. Use its mount operation for the owner tombstone. |
| 46 | `D:346–407,453,461–467,61` `drainVictim`, `deleteListedPrefix`, `Gc/CasOrphanManifestSweep.cpp:570–575,690` `sweepNamespace` | Same admin origin for exact life drops, per-build debris, staging and server-root prefix removal. Stop on lost authority, including between prefixes. |
| 47 | `R:501`, `S:1948,1991,2029,2050,2084` `MountLeaseRenewer::renew`, `renewOn` | Direct, startup-redo and bounded admin renewal use the mount plane (`R:688–715`). Bind the installed renewer and generation at driver entry. Cover every attempt. Keep parked redo and farewell on their control plane. |

### Other durable authorities

`P:207–241` constructs three request planes. The open GC plane has a teardown fence and generation zero. The lease plane serves the mount protocol while the writer fence can be closed. Keep their authority separate. A `CasOperation &` is already an appropriate argument below a plane-specific entry. A catalog helper can be used by more than one authority. Its caller supplies the operation.

| # | File and function | Authority and writes |
|---|---|---|
| 48 | `P:585–588` `Pool::open`, `Backend/CasProbe.cpp:99,245` `runCapabilityProbe`, `runIntentPrefixProbe` | Bootstrap or migration capability checks. Create, replace and remove probe keys, including write-once deletes. |
| 49 | `P:616,624`, `C:73` `initializeEmptyForNewPool`, `Pool/CasPoolMeta.cpp:150,203,99,70` `createOrValidate`, `admitOrValidate` | Bootstrap catalog, pool metadata and algorithm membership under open authority. |
| 50 | `S:607,633,672,681,718,787` `rejoinRetiredOwner`, `claimOwnerOrThrow` | Ownership protocol cleans the probe, fences the slot and creates or replaces the owner anchor. |
| 51 | `P:782,905,968,1663`, `S:822,1009,1145,1239` `allocateWriterEpoch`, `claimMount`, `fenceOwnClaim`, `claimMountAwaitingExpiry` | Startup, admin open or remount. Allocate epoch, claim, fence or retry under exact ownership. |
| 52 | `S:1745,1826,1953,1958,1991,2200,2275` `claim`, `start`, `renewForRemount`, `renewUntilDefinitive`, `terminate`, `release` | Serialized lease plane for initial anchoring, ordinary background `renewUntilDefinitive`, parked redo and earned farewell. No data writes. A later successful claim replaces the exact slot and excludes prior conditional renewals. |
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

That is **47 mount routes and 19 independently authorized routes, 66 total** under this convention. `C:433,451` `casUpdate` and `casAdmitEntry` have no production caller here. Keep fixture-only helpers on an explicit test operation. Instrumentation and throttling decorators must propagate transport status. They confer no authority.

### Handoffs, transfers and failure semantics

**Binding a runtime.** The cold, initially resident and refreshed resident branches at `L:984–1053,5790–5900,5965–5987` must all return through one checked handoff. Compare `rt.origin` with the requested origin before use, check the fence, and retain exact life and slot checks under the existing locks. Construct a new runtime only from that origin. Never accept a current runtime because just its life matches. Revalidate after an unlocked observation before installing or returning a runtime. Validate before recovery, scheduling or draining for a caller. A stale call cannot even trigger work on a successor runtime.

`resolveRef`, `resolveRefPinned`, `listRefs`, `hasAnyRefWithPrefix`, `namespaceFilesLifeIfReadable` and `namespaceStillLogicallyPresent` (`L:373,382,464,498,5938,5958`) reach this boundary. Follow it through `A:163,344,645` and `M:1474,1542,1551,1591,1718–1985,2070–2190,2312`. Pure manifest reads and confirmation of an already pinned table do not mint write authority. A read piggybacking maintenance on a detached runtime can abandon that maintenance with the existing diagnostics. It cannot schedule on the replacement.

**Queue and recovery.** Replace `RefTableRuntime::admitted_fence_generation` with `const MountIncarnation origin`. Only a checked handle can enqueue on it. Keep the queue keyed by that runtime, including maintenance appends. No extra token per `RefOp`. `appendRefOpsOnRuntime` drops `expected_writer_epoch`. Recheck `rt.origin` before enqueue and at carve and send boundaries. Give `RefAppendAttempt` its origin at construction, alongside the exact id, backlink, key and bytes (`L:4189–4242`). Make a missing attempt an empty optional. Wedge resolution keeps that value. The same runtime check covers `NamespaceBirth` bundled with a first grant (`B:855`) or with removal. A stale leader fails its own unsent items and wakes all followers. It never moves the batch to another runtime. A malformed item can still fail alone in a valid batch.

Derive the epoch for `runRecoveryWalkOnce` (`L:1747`), epoch open (`L:3354`), snapshot eligibility (`L:4987`), sweep (`L:5639`) and namespace creation (`L:5908`) from the bound origin. Keep `live_epoch_fn` only as a comparison or diagnostic. Keep the restart, `NeedsRecovery`, cancellation, install and detached-task barriers. A successor can recover an older record, stamp, or close the next slot with a tombstone. Its stale-precommit sweep derives candidates from its own recovered table and writer epoch. No inherited list or cursor of pending appends. Keep sweep chunking, exact membership checks, recursion suppression, backoff and counters. Keep the live append check at `L:3974` rejecting an `AddPrecommit` whose manifest epoch precedes the proposed record epoch. It catches malformed operations from a live caller. It is one-sided and does not apply to trusted replay, committed references to older content or removal records.

**Build and overlay.** At `P:1967` validate the caller before allocation. Allocate the sequence, construct with the same origin, register and revalidate before returning. Retire on failure exactly once. Derive `writerEpoch` and uploads from the build's one value. This closes the separate reads at `P:1983` and `B:213`. Keep the cancellation flag, sequence floor, evidence checks, manifest ordinal and exact precommit and promotion prerequisites.

All entries, removal marks, copy pins, borrowed blobs, append bases and pending uploads inside a transaction belong to that transaction. A helper can create a destination build only with its owner's origin. Check an independently supplied build for equality before touching either side. An inline move into a buildless destination followed by a blob move or link cannot change its origin. Replacing the destination, abandoning the source, moving an empty build and changing paths preserve the same property. Recheck on each deferred callback and before mutating a destination. A trip after that check can at most modify a doomed local overlay. No code adopts that overlay on a new mount.

Bind the upload input too. Give `BlobSource` (`Pool/CasPartWriteTxn.h:30`) a required `explicit BlobSource(MountIncarnation origin_)`, `Origin admission() const noexcept` and `static BlobSource fromString(Origin origin, String bytes)`. Prepend `Origin origin,` to `applyManifestInlineBudget` (`T:473`). Use the transaction origin there and in `appendStagedBlobUploads` (`T:533`). This works even before a spill creates a build. Preserve the shared one-use `publication_attempted` flag. Compare the source with the receiving build before deduplicating requests (`T:2118`) and at direct `uploadBlobDetached` entry (`B:296`). An old stream or native-copy key cannot be passed to a new build.

At `Pool/CasPartWriteTxn.h:126` make `BlobUploadResult` constructible only by `PartWriteTxn`. Add `MountIncarnation origin` and `uint64_t build_seq`. Verify both for **all** results at `B:308` before building a candidate map. Use `slot->emplace` at `T:2202` because the result is constructible but no longer assignable. Keep `requireAdoptable` before swap. A moved pending source is different from an already earned proof. Re-run the normal publication or adoption path for the destination build. Never import another build's detached result. Bind inputs to `adoptEvidence` to the checked source or transaction. Preserve the committed-copy confirmation, including the link retarget case. A legitimately committed old manifest read and newly confirmed by a fresh operation remains legal.

**Exact removal.** `dropRefIfPresent` keeps the manifest from its first resolve and calls `dropRefExact` under the same origin. Use `appendRefOpsIfBorn`, treat genuine absence as gone, and propagate an ownership conflict on changed binding. Preserve stop and stored-query-cause precedence. `renameCommittedRef` passes the manifest it actually observed to `republishRef` even when its own `expected` was empty. Carry the enumerated source identity in the whole-table loop too. Keep exact base and copy checks inside the append closure. They handle a same-mount repoint. The mount check cannot replace them.

**Refusal.** Preserve `RefAdmissionRefusedException` (`Pool/CasRefLedger.h:42–52`). It says this item's operations were certainly never submitted. A birth, stamp, previous chunk or copy may already have landed. Convert an admission loss before submission, including the cold path, pre-drain, an unsent carve or an unsent follower, at the layer that knows that fact. Preserve the error type through follower delivery. A stopped owner, a store refusal after send, an uncertain result or an install failure cannot be recast from a later epoch comparison. Keep `sent_any` and the existing conservative unknown cases. Other stale user operations use `throwCasWriteRetryLater` or `throwCasTransientUnavailable`. No stale branch may return success for a requested mutation. A proven durable outcome stays recorded even when the next step refuses.

Construct allocating closures and save the old intent before setting `Uncertain` (`B:883–925`). Only a proved unsubmitted item restores the previous intent, identity and counters. Otherwise keep its duty and body. Preserve `CommitState` and destination-occupied distinctions. Keep the allocation-free result recording in `A:354–383` and the `already_committed` audit outcome. A noexcept boundary records or hands off the failure as today.

**Relink error mapping.** Keep the admitted pool and origin in `PreparedRelinkOverPartWrite` alongside the existing facade pin. At `M:2360–2397` check `commitIsUnresolved` first and keep returning `CaRelinkPromote::Unresolved` in that case. At both the prepare and promote handlers (`M:2498` and `M:2389`), before converting a retryable exception to `MechanismFallbackAllowed`, call `requireCurrent` on the saved origin. Supersession propagates as a typed retry. Preserve the existing same-mount mechanism cases and malformed-offer handling. No caller changes in `DataPartsExchange` are required.

### Deferred cleanup and the build floor

1. A cleanup duty stores its origin by value with namespace, exact ref, manifest and sequence. A destructor enqueues only and retains the floor if removal is owed. Enqueue failure stays visible and suppresses clean farewell. A stopped caller or `OwnerScope::owed` cannot grant a new mount identity.
2. Validate the incoming operation **before** `mutateRefsAfterWriterCleanup`. Claim the namespace's existing single drainer under `writer_cleanup_mutex`. Release it for I/O. Revalidate after waits and for each front item. For equal origins use the duty's own `appendRefOpsIfBorn` with exact membership. Never create a namespace for cleanup. Retire and pop only on conclusive removal or absence. Ambiguous failure leaves both the item and floor in place. Preserve stop handling, wakeups and retry ordering (`P:1886–1965`).
3. For an older duty in the same pool, a verified **armed** later writer epoch transfers responsibility to ordinary recovery and the stale sweep. This is local bookkeeping only. Drop the queue item and retire its sequence exactly once. No name lookup, append, birth or delete. Recovery owns every durable precommit in that range. The GC floor already compares epoch before sequence (`Gc/CasOrphanManifestSweep.cpp:542–562`). Protection and sealed-decrement rules still apply. A trip, a merely published new epoch, or a failed rearm is insufficient. A different domain or impossible epoch order fails closed. Do this lazily on the next valid drain, including for a destructor that runs after rearm. An old drainer that lost its fence yields the queue with its front intact. Until handoff, pending duties still block a clean farewell.
4. Absorb the `Removing` retry deadlock. Claim the namespace drainer for both `dropNamespace` overloads. Snapshot the pending prefix under the queue mutex. Reuse the initial catalog read in `dropNamespaceImpl` (`L:6078`) under this ownership. For a live open lane, service duties before removal as today. For an exact `Removing` row or a runtime closed by an unresolved removal, proceed directly to the existing terminal path. It consumes all precommits. A race closing a live lane can refuse once. A retry reaches the terminal path. Never reopen positive admission to service a duty.

   The life to match is the **removal attempt's initial catalog life**. No duty needs a new `NamespaceLifeId` field. The queued prefix predates that observation. Its only possible binding is keyed by name and the exact manifest id, including epoch, sequence and ordinal. Another build cannot grant that id afresh (`B:833–865`). An earlier life could have disappeared only after its own terminal cleanup. Verified absence at the cut, or proven terminal removal of the observed life, therefore settles the captured prefix. For an exact-life request first require the caller's expected incarnation to match any present row. A changed row during the attempt, ambiguity, or a failed cancellation retains any unsettled prefix. Do not equate an unreadable or `Removing` life with absence. Leave concurrent enqueues behind the cut, and release the drainer on every exit. Pass the drain action into the ledger as a callback, called outside ledger locks before claiming removal on an open lane. Use the already claimed drainer inside it. Never recursively wait on the same queue. If there are no duties, bypass queue creation and keep the existing removal path. A new duty racing this decision is outside the cut.
5. Keep PR A's useful immediate cleanup of never-granted private manifests. Add private `void Pool::reclaimNeverSubmitted(const PartWriteTxn & finished) noexcept`, callable only from terminal abandon. It takes no arbitrary key, old operation or saved delete token. Require a terminal build with joined uploads, fixed unique staged ids and proof that **no** precommit could have been sent for them. Take the proof from `NotAttempted` before terminal bookkeeping. Never infer it from `Settled` or cancellation. For the superseded case start a new cleanup observation only after that proof. Require the same domain and a strictly newer armed epoch. Derive keys from that build alone and use a new `HEAD` plus conditional `remove` for each. This is a new disposal decision on ungrantable private objects. Never resume a parked old delete. A failed check leaves debris to the orphan sweep with diagnostics. For same-mount cleanup retain the original origin. Protect every potentially submitted body, including a previous intent. If more than one distinct grant may have been attempted, conservatively retain that build's bodies for GC. A nonthrowing sticky `multiple_intents` flag set before overwriting a different nonempty intent suffices for this exclusion. Never writer-delete an uncertain or once-live body.
6. S3 staging cleanup has no such new authority. A refused direct deletion leaves an unreachable private object for the next own-prefix startup sweep. The GC orphan sweep does not own staging. Rollback and prepared-handle destruction keep their original origins. Keep best-effort logging inside the existing noexcept guards.

### From the last check to storage

`Q:394–399` captures or resumes a generation. `Q:508` checks it. At `Q:1347–1367` a thread can pass `gate`, stop in the observer, then enter `backend->write` after a complete remount. `Backend/CasInMemoryBackend.cpp:129` can stop it even closer to the mutation. Repeating the check inside the observer just moves this window. A native request can also outlive a client timeout. The comment at `Q:1345` explicitly limits the budget to when an attempt starts.

Use a per-pool `MountAttempts` owned alongside the mount request plane. It outlives transports using it. Use one atomic word, a low active count and a high sticky bit for an unaccounted possible late application. No per-key table. Give the mount plane a mandatory reference at construction. Independent planes bypass this accounting by construction. The following is the local interface.

```cpp
enum class AttemptState : uint8_t { Idle, InFlight, Settled, Unresolved };
enum class RemountReadiness : uint8_t { Ready, Busy, Unresolved };

class MountAttempts
{
public:
    class Guard
    {
    public:
        Guard(Guard && other) noexcept;
        Guard(const Guard &) = delete;
        Guard & operator=(const Guard &) = delete;
        void dispatch() noexcept;
        void settle() noexcept;
        void unresolved() noexcept;
        ~Guard() noexcept;
    private:
        friend class MountAttempts;
        explicit Guard(MountAttempts & owner_);
        MountAttempts * owner;
        AttemptState state = AttemptState::Idle;
    };

    Guard reserve();
    RemountReadiness probeAfterTrip() noexcept;

private:
    std::atomic<uint64_t> state{0};
};

// MutationAccess, only for the exact physical call being tracked
void markSettled() noexcept;
void markUnresolved() noexcept;

// Pool, for the two direct staging adapters
MountAttempts::Guard reserveStagingWrite(Origin origin);
```

1. `reserve` increments the count by an acquire-release read-modify-write. Reject overflow before increment. Reserve **before** the existing final gate and policy fit check. No validation result from before reservation suffices. A refusal releases the idle reservation with no send. Preserve observer order and `sent_any`. `dispatch` immediately before entering the transport switches to possibly sent. Hold through the last operation that can publish the key. `settle` requires proof of final completion or certain non-submission. On exception or early exit without that proof treat `InFlight` as `Unresolved`. An explicit unresolved status dominates later success for that attempt. On destruction set the sticky bit if needed **before** decrementing, with acquire-release operations. Moving the guard transfers the one reservation and nulls the source owner. No allocation, wait or logging in the guard.
2. Enclose each physical try in `CasOperation::writeLoop`, including `CasHotKeys::submit` (`C:155–218`, `Backend/CasHotKeys.cpp:279`). Also cover `removeUnder`, `removeManyWriteOnce` and `publish` (`Q:722,783,959`). These use `readLoop` (`Backend/CasRequests.h:620–655`). Split the iteration helper into explicit read and mutation invocations. Require mutating backend methods to take a `MutationAccess &` obtained only in the latter or in `writeLoop`. Make `MutationAccess` a distinct noncopyable transport key with `attemptNo` and the two status methods shown above. Leave ordinary `TransportAccess` read-only. Update the four virtual mutators on `Backend` and their decorators by replacing only the final `TransportAccess &` argument. A new mutation cannot accidentally take the unguarded read loop. End the reservation before retry pauses, conflict resolution, follow-up reads, hooks after completion and caller callbacks. Each retry reserves again with the original operation.
3. At `T:2327` replace the check-only finalizer callback with `std::function<MountAttempts::Guard()> reserve_staging_write`. Reserve, validate the original pool and fence, dispatch, finalize and join, then release before `on_finalized`. Guard visible publication from its earliest possible submission. `src/IO/WriteBufferFromS3.cpp:137–249` can dispatch a single upload or schedule multipart completion in `preFinalize`. The CAS wrapper must keep that call inside the guarded region. Parts alone cannot publish the object. A sink capable of publishing on an earlier flush must guard that flush through completion before it can be used here. Use the same scoped call for `T:287` and `S:2306`. Change the sweep's signature to `void sweepOwnMountStaging(Pool & pool, Origin origin, IObjectStorage & object_storage, const String & mount_staging_prefix) noexcept`. Do not retain a guard across the lifetime of an idle write buffer.
4. In `Pool::tryRemountOnce` keep step zero, intent and identity checks (`P:1537–1626`). On the recover route, **before** the first mutating claim, run `probeAfterTrip` as `state.fetch_add(0, std::memory_order_acq_rel)`. A busy result returns false, leaves the latch closed and uses existing remount retry scheduling. No new wait under a queue, lifecycle, build, driver or storage mutex. An unresolved result prevents automatic claim and rearm. Surface the reason through the remount failure step and rate-limited diagnostic. Avoid a tight retry loop. Keep terminal identity detection, teardown and `FORGET` operational. No early rearm from test helpers that exercise real remount.
5. On ready, preserve owner recheck, renewer installation, publication of the epoch pair, recovery cancellation and join, publisher quiescence, slot clear, lease redo, and the single conditional rearm from the exact step-zero word (`P:1699–1814`). A later trip still wins. In `Pool::~Pool` (`P:1176–1239`) and `forgetDisk` (`P:1333–1411`), extend the final drain verdict with the same zero-count, no-uncertainty probe after closing admission. In ordinary destruction allow the existing bounded lane resolution first, then close, probe and decide farewell. Never publish a clean drain based only on empty ref lanes. Treat a failed rearm as lost even if the epoch fields changed.

**Ordering argument.** The count's modification order puts each reservation before or after the probe. An earlier reservation either still contributes to the count or has released after completion or publication of uncertainty. A later reservation acquires the release sequence headed by the probe. The remount's trip then happens before that entrant's final fence load. It sees loss or a different generation for old work. All intervening changes to the count are atomic read-modify-writes. A plain load of a separate counter would miss this argument. No writer needs the remount thread to release its reservation. An idle callback, queue item or parked pre-send hook outside this interval cannot delay rearm.

#### A lost reply is a separate problem

Suppose a conditional catalog write has left the client. A timeout and a read showing the original token are compatible with two executions. The packet was lost, or the server will apply it after the read. A new lease on another key cannot distinguish these executions. An earlier `PUT` or `DELETE` whose precondition still holds can win after rearm. `docs/en/antalya/cas/architecture/namespaces.md:154–176` describes precisely that for `Live` to `Removing`. A successor tombstone handles a log race at recovery (`P:1705–1713`). It cannot prevent the old create from winning **between** rearm and recovery. No local generation scheme proves more.

Use the following completion rules. This is physical accounting independent of the existing logical `Committed`, `GaveUp`, `Refused` and `Uncertain` results.

| Observation | Accounting |
|---|---|
| Never dispatched, synchronous local completion, or definitive answer to the only physical request including a clean precondition failure | Settled. Mark at the backend boundary before result parsing or other throwing post-processing. A lost logical outcome can still need recovery. |
| Timed-out send, unknown exception after handoff, cancellation with possible server work, or an earlier hidden subattempt still able to land | Unresolved. Propagate this through every wrapper. No later successful retry, local join, elapsed lease, negative `GET` or empty queue clears it. |
| Accepted but delayed delete | The test backend at `Backend/CasInMemoryBackend.h:96–109` and `.cpp:252–306` must report unresolved when it queues a delete, even though it returns `Removed`. A real accepted-only acknowledgement has the same rule. |
| Exact conditional renewal of the old mount slot | The serialized driver prevents a fresh send from the retired renewer. The new claim must replace that very slot before rearm. Its higher writer epoch excludes application of the old expected token. This case can be discharged by that protocol alone. No such deduction is available for any other key. |

Use the last exception only in the private renewal path, with its fixed old-slot precondition. Count the call while active. On an unanswered replace, record the existing unclean lease outcome and allow the subsequent exact new claim to fence it. Never exempt an arbitrary caller by prefix. If the driver cannot establish that precondition, record unresolved. For mount-plane renewal save the generation in `AdmittedRenewerCall` when the driver selects the installed instance under `driver_mutex`. Cover both `admitRenewerCall` (`R:471–493`) and the worker selection in `renewalLoop` (`R:882–889`). Use that saved generation in `renewOn`. Leave `renewForRemount` and the normal worker’s `renewUntilDefinitive` on their existing open plane. No pool data operation is permitted on the renewal interface.

`Backend/CasObjectStorageBackend.cpp:831–858,900–962,969–1010` already distinguishes single-attempt conditional writes, single-attempt object creation for body publication, streamed uploads, copy and conditional deletes. Preserve these settings. A synchronous final response suffices only where the provider contract excludes further application by that invocation. For direct staging, propagate any hidden publication or delete ambiguity to the guard. If the underlying client offers no way to tell, treat that invocation as unresolved. Do not guess from the final SDK return after retries. This is the one place a small upstream completion signal may be necessary. Never change retry profiles, ordering or wire steps to evade this requirement.

**A single unresolved physical attempt disables successful self-remount for the lifetime of this `Pool`.** It does not immediately trip a usable mount just because an attempt timed out. Existing per-operation uncertainty handling continues. Report the impediment when latched and again on remount. On loss there is no timed reset or administrative clear. Leave it unavailable for self-remount. Do not promise that restarting cancels anything. Recovery across a process restart requires the existing separate takeover assumptions or provider evidence. This design deliberately spends availability whenever completion cannot be proved. A backend that cannot establish completion even for its normal path must be flagged as such before rollout.

### Checks kept and replaced

| Keep | Replace or remove |
|---|---|
| Packed `fence_state`, every trip, conditional rearm, deadline ordering and terminal publication lock. | Fresh `fence_generation_fn` samples as permission in `L:793,1008,1053,5787,5985`. Current values remain useful as negative checks. |
| Exact life install and retirement, cold cut, same-runtime queue, attempts, snapshots, wedge and install comparisons. | Repeated generation-only parameters and the separate `expected_writer_epoch` plumbing. Use the checked handoff, bound runtime and typed pre-submission refusal. |
| Build ownership, cancellation, staged membership, exact binding, equality, live-record ordering and replay behavior. | Separate `txn_generation` and `epoch`, `protecting_build_epoch`, `admitting_epoch`, and per-closure sampling of `liveWriterEpoch` as authority. Retain the supersession diagnostic and an early bound check in `requireAlive`. |
| Existing staged blob adoption, pending ownership transfer, copy pinning, canonical equality and conditional compensation. | `PartStaging::content_epoch`, `requireSameContentEpoch`, `staged_source_epoch` and the epoch-changing part of `admitStagedTransfer` (`T:209–247,1347,1710–1715`). Use `buildFor` with `tx` when a destination needs a build. |
| Typed prequeue and unsent-item handling, `Uncertain` protection, duty ordering, noexcept guards, lifecycle diagnostics, idempotent audit events and test race fixes. | Capturing afresh in manifest PUT, plain put/remove, namespace cancellation, duty drain, finalizers and decommission. Keep non-creating resolution independent from the fence. |

## Acceptance plan

These are proposed checks. No test, build or model run was performed for this design. Preserve the branch's red-first cases and their positive controls. The base-to-head test diff also includes renames, configuration variants and compatibility coverage. The following groups cover the roughly forty regressions by fixture and scenario. Test files are in `src/Disks/tests/`.

| Existing coverage | What it proves after migration |
|---|---|
| `gtest_cas_fence_generation.cpp`, `gtest_cas_mount_runtime.cpp`, `gtest_cas_forget.cpp`, `gtest_cas_pool.cpp`, `CASPoolRemount` | Packed rearm, trip on either side, deadline ordering, failed attempt, unscheduled interference retry, replaced or identity-lost settlement and `FORGET` intent. Preserve all hooks and lifecycle outcomes. |
| `gtest_cas_ref_writer.cpp`, `CASRefWriterRemount` stalled precommit, re-add, stalled promote, scratch swept and still-live controls, `PrecommitWithoutARemountAppendsOnce` | Rows 7–8 and 24–27. Keep a real successor sweep and GC rounds, inspect the actual destination and blob. A stalled promote can refuse before reaching the old missing-owner message at line 6879. Keep an independent same-mount ownership test. |
| Same fixture, captured runtime, epoch-open, carve, building ops, admitted flush, mutable fast path, no successor recovery, birth, checkpoint and namespace removal. `gtest_cas_ref_catalog_birth_wiring.cpp` | Rows 30–44. Preserve refusal class, untouched successor lane, no unexpected catalog entry, stamp, body or pointer. Include `RemountDuringTheSweepEndsIt` and the live successor control. |
| Same fixture, first precommit, unborn duty, earlier duty, uncertain body, no intent on allocation failure, mixed batch and abandon events. `gtest_cas_writer_duties.cpp`, `gtest_cas_ref_chunked_flush.cpp`, `gtest_cas_ref_install_safety.cpp` | Preserve unsent versus uncertain state, prior intent, exact body retention or cleanup, floor, follower release, chunk failure and owner-stop behavior. Keep the low-budget uncertainty case at line 8050. Verify the stale caller does no drain I/O. Exercise the local handoff with a valid non-creating drain before asserting an empty queue. |
| `CASRefWriterAppendLane` and death-test variant, `gtest_cas_ref_statemachine.cpp` | Keep old-epoch refusal, equal and newer epoch controls and `TrustedReplayAcceptsACrossEpochPrecommit`. Use a valid current origin to feed deliberately malformed live ops. |
| `gtest_ca_transaction.cpp:2089–2220` `CASTransactionRepoint` and exit test | Scratch sweep safety, destruction of a failed rewrite, late duty enqueue, next valid mutation and allocation failure. Keep both active-floor assertions. |
| `gtest_ca_transaction.cpp:2289–2405` `CASTransactionRemount` | Staged merge, cross-part blob and inline moves, hard link and both scratch-removal races. Expect immediate refusal at the second open in the test at line 2289 and at the move in the test at line 2335. Assert that specific earlier point and keep the no-publication check. Add parked-in-operation cases below. |
| `gtest_cas_observability.cpp`, `gtest_cas_part_folder_access.cpp`, `gtest_cas_promote_republish.cpp` | Preserve allocation-safe destruction, prepare handoff, invalidation and audit. Idempotent success still reports `already_committed`. Keep detached-work, frontier and checkpoint fixtures on explicit test admissions. |

Two scheduling assumptions need deliberate migration. At `gtest_cas_ref_writer.cpp:7760` the healthy leader waits for the stale writer to queue. Now release it from an independent barrier after proving that the stale writer was refused **before** joining. Keep a second same-runtime two-item carve with a bad owner transition and a healthy item. At `gtest_cas_pool.cpp:3158` and `gtest_cas_ref_writer.cpp:4946,6819` split the logical wedge or ambiguous catalog outcome from a physically outstanding request. Keep immediate rearm for a physically settled fault, including a lost reply simulated after a proved synchronous apply. Require closed rearm for the latent-application variant. Record the changed operational contract in `namespaces.md` with the implementation.

### New forced orders

For parked cases signal entry, hold with a latch, complete the competing actions on another thread, then release and join. Put the release in a scope guard. Assert that the hook fired and that the successor actually armed or was refused at the specified phase. Use the backend journal, final contents, exact tokens, lane state and floor as oracles. Attribute sends by origin and key so a valid successor write cannot mask a stale request. No sleeps, timing verdicts, unbounded waits for an event the new implementation prevents, or changing hooks while another thread uses them.

| Force this order | Required observation |
|---|---|
| Capture generation, remount before reading epoch or accepting `Live`, resume. Repeat between sequence allocation and build registration. Use two pool objects with equal counters. | No mixed pair, leaked sequence or foreign acceptance. An unused pre-startup transaction binds successfully on first real use. Two first openers cannot install different origins. |
| I4. Park `dropRefIfPresent` after resolve. Remount, repoint, resume. Repeat with same-mount repoint and absence. | Retry on supersession, conflict on changed exact owner, success on true absence. No successor removal or unexpected birth. |
| I5. Open both plain families in rewrite and append modes, including zero bytes. Remount, write new bytes, finalize old buffer. Park separately at conflict re-HEAD, before delete, and between copy and source removal. | Retry. Successor bytes and source survive. A previously completed destination copy can remain. No stale reissue. |
| Park `renameCommittedRef` after source observation, before `moveRefExact`, after equal-destination check, and after cross-namespace publish. Remount and replace source. Repeat between iterations of table move and recursive remove. | No old append, source drop or second iteration under the successor. Verify already published destinations. |
| Round 6. Start with committed `A`, `B`, `C`. Stage new `A/old.txt`, remount, then attempt to move it to `B`, stage `C/new.bin` and move or link it to `B`. Assert refusal at the first stale step. Separately complete the inline move before remount and park the second transfer just before it allocates the first build for `B`. Repeat with `replaceFile`, projection, removal marks only, local and oversized buffers finalized after remount. | Earlier refusal cannot erase either staging's provenance. No old entries, removed base files, changed scratch refs or successor builds. Check the same sequences without a trip. |
| Park before manifest create, before blob publication, at task completion before merge, and at prepared relink promote and destructor. Mix duplicate requests of different origins. Submit a result from a different build with identical content. | No late store call or proof adoption. No byte retry on a stale prepared mutation. Verify S3 stream and native copy and the local path. |
| Queue a duty, park a drainer, remount, enqueue a successor duty, resume. Also enqueue from an old destructor after rearm. Force `Removing` with a pending duty and retry each overload. Fail terminal append once. | No refreshed old removal, no successor duty consumed by old caller, no creation. Retire once only on proof or handoff. Preserve floor on failure. Retry completes terminal removal. |
| Park before refreshed resident selection, in cold install and before read-triggered recovery. Trip between snapshot body and checkpoint. Force at least two stale-sweep chunks and trip after the first. | No successor recovery by an old caller, no later pointer or chunk. Verify exactly what landed before the trip. A new read recovers and completes its own sweep. |
| Park after the last gate inside each mutating transport, including S3 finalizer and cleanup. Trip and attempt remount. Then finish, retry remount and release an independently parked retry. Reverse the order by reserving after the zero probe. | Busy remount does no claim. The first call completes before rearm. Both parked retries refuse. Include exception unwinding, hot-key contention, no-budget and no-send paths. |
| Return timeout while retaining a conditional write or held delete, return the original token to a read, then try remount and deliver the packet. Include an SDK retry whose final attempt succeeded, a stopped owner and a prior unanswered attempt. | No rearm or clean farewell while late application is possible. A settled conflict or proven never-sent fault does not latch uncertainty. Verify the old slot cannot renew over a new claim. |
| Pause scheduler cancellation after selection, own staging sweep after listing and admin drain after its first prefix. Remount. Also run a valid GC round over that interval. Trip between the attempt probe and rearm. | Old mount work stops. GC follows its own lease. A later fence trip still defeats rearm. Keep `FORGET` and failed lease-redo interleavings. |

### Model

Keep the existing lifecycle proof in `docs/superpowers/models/CaDiskLifecycle.tla`. Its `fgen` counts trips as well as arms. A comparison with today's `fgen` at landing would incorrectly forbid an already sent attempt finishing while the latch is lost. Preserve `g0`, `tripped`, `TripDuringAttemptSurvives`, `TrippedMatchesGeneration`, `I1ForgetTerminal` and `I2EarnedFarewell` (lines `177–207,231–287,531–562`). Retain `ConditionalRearm = FALSE` as a failing control and `CaDiskLifecycle_witness_refusedrearm.cfg` as a reachability check.

Make a small companion model `CaWriterAdmission.tla` sharing the trip and conditional rearm transitions. Avoid multiplying the GC and `FORGET` state space by every writer. Align one existing abstraction first. `RStep0` currently ignores intent already published after the loop check. Model the post-trip terminal gate at `P:1541` separately. Intent before that check forces failure. Intent after it can still race. Keep trip two and distinguish publication of intent from trip one. Recheck the join-window witness against that order and the `Replaced` settlement checks.

- Track `armed`, the generation of the last successful arm, separately from `fgen`. Use two writers, one runtime slot and one transferable value or queued duty. Give each work item immutable `origin` and a separate effective admission. Split capture, handoff, reserve, final check, send, timeout, store apply, reply, release, probe and conditional rearm. An unanswered request remains capable of applying independently of its client. Allow a new operation, reusing a namespace life, and a successor sweep.
- Update a history bit `badLand` on **apply** if the request's original generation differs from `armed`. Check `~badLand`, preservation of origin on transfer, no successor runtime handoff, no clean farewell with unresolved sends and the existing trip properties. Check a trace with apply during loss, one with an idle stale writer rejected after a successful arm and one with busy remount followed by success.
- Disable one guard per counterexample. Rebind at lookup, overwrite a buildless destination's origin, refresh a duty, check before reserve, ignore busy, or forget an unanswered send. Each should reach a violation. Preserve the existing `CaDiskLifecycle_main.cfg` and `CaDiskLifecycle_fence_cond.cfg` checks and the failing `CaDiskLifecycle_sab_uncondrearm.cfg` control. Bound `MaxGen` and interference as in the existing configs. Keep `RAttemptFail` enabled on busy. Check liveness only with completion, a stable lease and finite interference assumptions. Do not assume eventual settlement of an unknown request. For the guarded probe order, treat a post-probe reservation as unable to pass the old fence. Keep the reservation and its validation as distinct actions. The model abstracts the atomic order. It cannot certify C++ memory ordering or provider semantics.

## Migration and backlog

Work forward from `e33792c213b1`. Keep the packed-fence and later-trip fix from the design dated 2026-12-11. Keep PR A's writer safety, live-record checks, evidence and cleanup outcomes from the design dated 2026-12-10. Keep the review fixes for allocation, diagnostics, `FORGET`, idempotency and test synchronization. No data migration. Keep the performance work separate.

1. Add forced-order cases for the open paths and the physical boundary. Verify that each demonstrates its intended gap on the affected revision. Categorize existing fault injectors by possible late application.
2. Introduce the value, bound request view, runtime handoff and attempt guard. Migrate the ledger, all callers, tests and benchmarks without a compatibility overload that recaptures. Use compile errors to drive the mechanical edits. Keep the branch checks until their replacement protects the same interval.
3. Bind the transaction, prepared and cleanup owners. Convert both staging adapters, scheduler and admin paths. Remove the redundant checks listed above. Grep both directions again, including direct storage access, and review the small list of minting sites.
4. Verify the test matrix with and without S3, debug and release, allocation injection and thread sanitization. Run the existing lifecycle configurations, companion model and failing controls. Check that the ordinary path adds no remote requests. Update the operational documentation for unresolved sends before shipping.

| Backlog item from `CONTEXT.md` | Disposition |
|---|---|
| 1. R2-3, `Removing` retry blocked by duty | Absorbed by drainer ownership and terminal proof. |
| 2. R2-4, worker stop during renewer replacement | Separate driver-state fix. A send guard cannot order installation against stop or settle the abandoned claim. |
| 3. R2-6a, promoted candidate counted as swept | Separate accounting fix. Keep current membership and event semantics here. |
| 4. R2-9, partial commit after durable repoint | Separate transaction outcome decision. A trip can still interrupt later parts. Never finish them with new authority. |
| 5. Round 3 I2, allocation before new-part outcome slot | Separate move or preallocation fix. Preserve current recording and rollback protection. |
| 6. Round 3 I3, `materializeCommitted` and fold diagnostics | Separate post-durability exception-safety work. |
| 7. Round 3 I4, multiple distinct intents on one build | Partly contained. Retain all possibly granted bodies for safety. Full tracking or forbidding the second intent changes the pool API and remains separate, like CAS-196. |
| 8. Round 3 M3, trip before `noteRemounted` | Separate lifecycle reporting fix. The authoritative fence check already refuses in that window. |
| 9. Remaining allocations in noexcept paths | Separate audit. Keep the branch's guards and require the new release and handoff bookkeeping to be nonthrowing. |

## Risks and implementation discretion

A transaction that straddles a remount now fails on its next operation, possibly earlier than callers expect. Retry from a new transaction and recompute decisions. Immediate effects that already succeeded remain visible. Exact removal can surface a same-mount conflict that the old name-based drop hid. Busy sends can delay availability, especially a long stream. The counter is a shared cache line. Measure contention before splitting it. Never optimize away the final gate. The largest operational risk is permanent loss of automatic remount after a genuinely unbounded send.

The implementer can choose header placement, fixture helpers, hook names, and the internal representation of the read-only request view, queue range and transport completion signal. Confirm the provider's final-response semantics for each native adapter. Include an explicit trace of each hidden attempt or conservatively classify it. The API boundaries, admission time, handoff proof, failure states and ordering above are design decisions.

## Open questions for the owner

Is automatic self-remount required even when a prior request can still apply remotely? This design keeps the mount closed in that case. If availability is mandatory too, the owner must authorize a stronger store-side completion or fencing contract, or narrow the guarantee to preventing fresh submissions by stale work. The current protocol cannot deliver both. No other owner decision is needed for the proposed design.
