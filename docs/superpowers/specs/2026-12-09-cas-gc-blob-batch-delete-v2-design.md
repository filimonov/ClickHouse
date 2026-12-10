# CAS GC: batched conditional blob deletes as a one-shot fast path

Status: reviewed, rev 4 (2026-12-10). Three review rounds (codex `gpt-6-astra` and Opus); the last verdict is READY.

## Decision

Phase 12 of the GC round (`pending_deletes`) may send the exact-token deletes of blob bodies as `DeleteObjects`
requests with a per-key `ETag`. The batch is an optimisation in front of the existing single-key delete, never a
replacement for it:

1. A batch request is sent **once**. The engine does not reissue it.
2. A batch settles a key only on that key's own answer `Removed` or `Gone`. Every other key goes through the
   existing single-key code of `Gc::redeleteBlobs`, unchanged, after the batches of the call have finished.
3. The request size is fixed by arithmetic: every worker stays busy, and a bounded number of keys is in flight. A
   shard too small to give every worker at least 2 keys runs exactly the code it runs today.
4. A store that fails or slows down on batches loses them for 10 minutes and runs the base code meanwhile.
5. The mount probe can only turn batching off. It never fails a mount.
6. No new setting, no new profile event, no change to the single-key delete.

## Why

[PR 2534](https://github.com/Altinity/ClickHouse/pull/2534) implements the same feature with its own retry loop,
a key budget setting and a mandatory-style probe. Load runs of its head `5b23ca923d3a` against base `199f1b4bc823`
(two replicas, profile `main`, seed 20261203, no chaos), `pending_deletes` phase only:

| Store | Build | Bodies deleted | Phase time, s | Keys resent |
|---|---|---|---|---|
| AWS S3, 1 h | base | 54 939 | 268 | |
| AWS S3, 1 h | PR 2534 | 54 645 | 129 | 0 |
| RustFS 1.0.7 relaxed, 2 h | base | 1 076 488 | 1 240 | |
| RustFS 1.0.7 relaxed, 2 h | PR 2534 | 836 421 | 2 228 | 140 352 |

The review of that head found no data-safety defect and 36 confirmed issues. They trace to four causes:

| Cause | What it produced |
|---|---|
| The batch has its own retry: resend, narrowing to failed keys, a no-response counter | An immediate resend of the whole chunk after the 200 ms first-byte timeout of the first attempt; lost per-key results when a chunk fails; a moved-from key after an allocation failure; over-counted failures |
| A fixed chunk of `budget / concurrency` keys, cut greedily | One request of 93 keys where the base ran 16 parallel deletes. RustFS runs a conditional batch as a serial loop over its keys, so the batch is slower than the base there |
| A probe whose refusal is an error | A writable mount that worked before can fail to open |
| A budget setting validated at four layers | A disk that refuses to open at more than 1500 GC threads; duplicated checks |

This design removes each cause instead of patching its effects.

## Invariant

A phase 12 delete removes the object at `blobKey(ref)` only while that object is the incarnation the fold's `HEAD`
saw. A row is recorded `Deleted`, `Absent` or `Replaced` only on an answer of the store for that key and that
token. Any key with no such answer fails the round before its commit, as today.

The batch path keeps the invariant:

- The token in the request is `BodyDelete::observed->etag`, the value the single-key path sends.
- A key not settled by the batch is deleted by the single-key path with the same token. A key the batch did delete
  answers `Gone` there, which the round records as `Absent`. That is already the outcome of a repeated delete.
- A writer that re-publishes the body writes a fresh envelope, so its `ETag` differs and the old token is refused.

**Requirement on the store.** `DeleteObjects` with a per-key `ETag` must apply the same atomic exact-token check
as a `DELETE` with `If-Match`, for every key, including objects uploaded as multipart (`ETag` of the form
`<md5>-<N>`). This is the trust the single-key path already places in `If-Match`. The mount probe is a capability
check for it, not a proof: a store that passes the probe and breaks the requirement has no backstop in this design.
The multipart case is covered by the integration test and by a one-off check on AWS S3 (see Tests).

## Behavior

### Per shard call (`Gc::redeleteBlobs`)

Input: `N` entries, `concurrency` = `cas_gc_io_concurrency`.

```
k = min(backend.bulkDeleteKeyLimit(), cas_gc_bulk_delete_chunk_keys, 1500 / concurrency, N / concurrency)
```

Integer division. No request-size state is carried between calls. The off flag and the pause deadline below live in
`Gc` until the disk is unmounted (the scheduler owns one `Gc` per mounted disk, and its rounds are serialized).

- `1500` is a constant, not a setting. It bounds the keys of batches the client holds open at once, and so the
  work one wave of timed-out requests can leave running in the store. With 16 workers a request has at most 93
  keys, with 48 workers 31.
- `N / concurrency` keeps at least `concurrency` requests in flight, so batching never lowers the parallelism of
  the base.
- The call has two waves:
  1. **Batch wave.** Only if batching is allowed (below) and `k >= 2`. The first `N - N % k` entries are cut into
     chunks of `k` keys, one pool job per chunk. `concurrency <= 1` runs them inline. A job that cannot be
     enqueued is a failed batch: the entries of the chunks not enqueued stay unsettled.
  2. **Single-key wave.** Today's code of `redeleteBlobs` (one job per entry, same scheduling, same error
     handling), over the entries the batch wave did not settle. Without a batch wave that is every entry.

### One batch job

1. If another batch job of this call has already failed, return: the entries stay unsettled.
2. Send one conditional batch: `CasOperation::removeManyIfTokensMatch`, `Retry::once()`, under the same admission
   as the single-key delete of this phase (`openRequests().resume(generation)`).
3. Per key: `Removed` and `Gone` settle the entry. Every other answer leaves it unsettled, **including
   `Mismatch`**: a precondition failure reported by a batch is confirmed by the single-key delete before the row is
   recorded `Replaced`. Mismatches are rare, and this keeps a store that mis-compares tokens in a batch from
   leaking a body for good.
4. The job itself raises only two things, both rethrown after the batch wave has joined, without a single-key
   wave: `LOGICAL_ERROR`, and `CAS_DELETE_MARKER` when the response reports a delete marker for a requested key.
   The marker wins over a malformed response.
5. Any other exception is a **failed batch**: the entries stay unsettled and the wave stops: batch jobs that start later send nothing. No
   classifier is needed.
6. A batch that answers after more than `T / 2` is a **slow batch**: its answers are used, and it stops the
   wave: the batch jobs that start later send nothing and their entries go to the single-key wave. A slow batch
   is not a failed one: nothing is reported as failed.
   In a 1 h run on RustFS a round that kept sending slow batches took 12.5 s per 1000 bodies against 2.3 on the
   single-key path.

Admission is that of the phase today: the open request plane refuses requests only once the pool is being torn
down. A scheduler stop or a lost mount lease can leave both waves running, exactly as it leaves today's deletes
running. That is safe: each delete carries the exact token of a decision the fold already made, and a competing
change of `gc/state` rejects the round's commit.

A response is malformed unless it names every requested key exactly once and no other key. A malformed response is
a failed request (`S3_ERROR` with the counts of the response), not corrupted data: on AWS S3 a network fault cut six
responses in 4 s. Outcomes of settled
entries are applied exactly as today (`applyRedeleteOutcome`); a rethrow from step 4 applies them first.

### After the call

Runs before any rethrow. `t` is the longest wall time of a batch call that answered, measured around
`removeManyIfTokensMatch` (it includes throttling and connection setup). `T` = `cas_attempt_timeout_ms`.

| Observation | Effect |
|---|---|
| A key the batch answered `Mismatch` was then `Removed` by the single-key delete with the same token | batching off until unmount |
| A batch failed, or a batch that answered left a key unsettled for a reason other than `Mismatch`, or `t > T / 2` | batching pauses for 10 minutes |

Batching is allowed when the probe passed, it is not off, and no pause is running. Each effect logs one warning
with the cause. The clock is the monotonic `Gc::mono_ms_fn`, so a wall clock step neither starts nor stretches a pause.

The first row is direct evidence that the store compares tokens wrongly inside a batch: the same token cannot fail
and then match, because a re-published body never gets an old `ETag` back.

Bounds, stated as what the rule gives and no more:

- One call sends at most one request per chunk. A request has the transport timeouts of one attempt; there is no
  hard wall-time bound on it, as for any other single attempt.
- A store that fails, refuses or slows down on batches costs one batch wave per 10 minutes. Between those, calls
  run the base code. A stop request during the batch wave also starts a pause; that is harmless.
- There is no adaptive request size. A store on which only large batches are slow runs the base code, which is
  the safe baseline. On S3 the size is at its arithmetic maximum from the first call.

### Request

- One attempt with adaptive timeouts off: `S3ObjectStorage::getSingleAttemptClient(timeout, connect_cap,
  /*disable_adaptive_timeouts=*/true)`, as `objectCreationClient` uses it. The 200 ms first-byte timeout of a
  first attempt must not apply. `Retry::once()` makes `readLoop` rethrow instead of reissuing.
- Per-key codes: only `NoSuchKey` is `Gone`, and only a precondition failure (`S3::isPreconditionFailedError`) is
  `Mismatch`. Every other code, `NoSuchBucket` included, leaves the key unsettled.
- The fold emits one `BodyDelete` per blob per shard, so a request has no duplicate keys; the engine asserts it
  (`chassert`).
- `system.blob_storage_log` gets one `Delete` row per key, as the plain batch delete writes them.
- `CASBulkDeleteRequests` counts the request in `InstrumentedBackend`.

### Probe

Runs in `Pool::open` after the mandatory capability probe, only when all hold: writable mount,
`skip_access_check` off, token dialect is `ETag`, `bulkDeleteKeyLimit() >= 4`. `cas-migrate-pool` does not run it.

It writes four small objects, replaces one of them (its first token is now stale), removes another, and sends one
conditional batch of four keys: two with their own token, the replaced one with the stale token, the removed one with
the token it had. The verb takes typed tokens bound to their keys, as the single-key delete does. Batching is
supported only if the store removed exactly the first two, answered precondition failed for the third and left it
in place, and answered no such key for the fourth.

Every other result, including any refusal, timeout or malformed response, means "not supported": one warning with
the reason, batching off, the mount continues. Only `LOGICAL_ERROR` propagates. The probe sends one attempt and removes its objects with single-key deletes.

The verdict is a `const bool` of `Pool`, read by `Gc`. No backend carries it, no decorator forwards it.
`PoolConfig::conditional_batch_delete_for_test` (`std::optional<bool>`) overrides the verdict and skips the probe,
so unit tests on `InMemoryBackend` (dialect `Emulated`) can reach the batch wave.

## Interfaces

| Layer | Addition |
|---|---|
| `IObjectStorage` | `removeObjectsIfTokensMatch(objects, request)`: one result per input key, `std::optional<ConditionalRemoveResult>`, empty when the store gave a per-key error. Default throws `NOT_IMPLEMENTED`. `S3ObjectStorage` implements it |
| `Cas::Backend` | `removeManyIfTokensMatch(removals, access)` returning `std::vector<std::optional<RawRemoval>>`. Default throws `NOT_IMPLEMENTED`. `ObjectStorageBackend` implements it in native S3 mode and throws `NOT_IMPLEMENTED` in emulated mode; `InMemoryBackend` implements it for tests; `InstrumentedBackend`, `ThrottlingBackend` forward it |
| `CasOperation` | `removeManyIfTokensMatch(removals, policy)`: `readLoop` around the backend call |
| `Pool` | `conditionalBatchDeleteSupported()`; `PoolConfig::conditional_batch_delete_for_test` |
| `Gc` | the off flag, the pause deadline, the batch wave of `redeleteBlobs` |

The request building and response parsing of PR 2534 (`makeConditionalDeleteRequest`,
`parseConditionalDeleteResponse`) are correct by review and are ported, with the simpler result type.

## Observability

`pending_deletes` row of `system.cas_gc_log`, added keys:

| Key | Meaning |
|---|---|
| `delete_requests` | conditional batch requests sent |
| `delete_request_keys` | keys carried by those requests |
| `delete_fallback_keys` | keys of batch requests that the batch did not settle. The `N % k` tail is not counted |
| `delete_keys_per_request` | `k` of the last batch wave of the round; absent when the round had none |

`jobs_scheduled` counts pool jobs, as before. Every other existing key and every profile event keeps its meaning:
failures are counted per row.

## Not in scope

- Retrying a batch.
- An adaptive request size. A setting for the budget, the threshold or the pause. `cas_gc_bulk_delete_chunk_keys = 1` turns
  blob batches off, together with the batch deletes of the write-once families it already governs.
- Leaving an undeleted row `pending` without failing the round.
- Changes to the single-key conditional delete (credential refresh, 404 mapping).
- Elapsed time of deletes in `system.blob_storage_log`.
- Stopping queued chunks on a terminal error, stop signal for GC pool jobs.

## Tests

Unit (`CAS*` gtest):

- S3 layer against the scripted S3 server: the request carries one `ETag` per key; per-key mapping, with
  `NoSuchBucket` unsettled; a response with
  a missing, repeated or foreign key is malformed; a delete marker is reported to the caller, also in a malformed
  response, and `CasOperation` raises `CAS_DELETE_MARKER` for it; exactly one request is sent when the first byte comes later than 200 ms.
- `CasOperation`: one attempt, no reissue after a timeout on the first attempt.
- `Gc`, with `conditional_batch_delete_for_test`:
  - `Removed` and `Gone` are recorded from the batch; `Mismatch` and per-key errors reach the single-key wave with
    the same token;
  - a failed batch leaves its entries to the single-key wave, and later batch jobs of the call send nothing;
  - a slow batch keeps its answers, and later batch jobs of the call send nothing;
  - a failed single-key delete fails the round, and the other entries keep their outcomes;
  - `LOGICAL_ERROR` and `CAS_DELETE_MARKER` fail the round with no single-key wave;
  - `k` for `N` in {1, `2 * concurrency - 1`, `2 * concurrency`, large}, and the `N % k` tail goes to the
    single-key wave; an enqueue refusal in the batch wave;
  - a failed batch, an unsettled key and a slow batch each start the pause, also when the call rethrows; the
    pause ends after 10 minutes of the injected clock; `Mismatch` then `Removed` turns batching off for good;
    `Mismatch` then `Mismatch` does not;
  - the peak number of keys in concurrent batch requests is at most 1500.
- Probe: each verdict; a refusal and a timeout leave the mount open with batching off; no probe on a `Generation`
  backend, with `skip_access_check`, with a key limit below 4, in `cas-migrate-pool`.

Integration (RustFS): a drop of a table whose blobs include a body uploaded as multipart; all bodies are gone. A
batch that names a multipart body by a stale token leaves that body in place.

AWS S3, one-off, by script against the soak bucket: the same stale-token multipart case. Recorded with the load
results.

Load: profile `main`, seed 20261203, three builds on one base: the base, the base with PR 2534, the base with this
design. Stores: RustFS relaxed, RustFS strict, AWS S3, GCS. Acceptance: no `Aborted` round, no lease loss; on S3
the phase is not slower than with PR 2534 by more than 20 %; on both RustFS modes and GCS it is not slower than
the base by more than 10 %.

## Docs

`garbage-collection.md` Phase 12 (keeps its bullet template), `cas_gc_log.md` (four keys),
`bucket-requirements.md` (the probe and what turns batching off), `cas_gc_bulk_delete_chunk_keys` description
(caps blob batches too; 1 turns them off).
