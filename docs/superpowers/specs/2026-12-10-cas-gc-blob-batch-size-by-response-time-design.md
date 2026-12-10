# CAS GC: blob batch size follows the response time

Status: draft (2026-12-10), not reviewed. Amends
[2026-12-09-cas-gc-blob-batch-delete-v2-design.md](2026-12-09-cas-gc-blob-batch-delete-v2-design.md): it replaces the
size formula of "Per shard call", the whole "After the call" section, and decision items 3 and 4. Everything else
there stands: one attempt per batch, a key is settled only by `Removed` or `Gone`, the unchanged single-key wave,
the probe, the S3 layer.

## Decision

1. The request size is a number kept in `Gc` between rounds. It starts at 16.
2. After a batch wave whose requests all answered quickly, the size doubles, up to the store limit.
3. After a slow answer the size halves.
4. After a failed request the size returns to 16 and the next shard calls skip batches: 1 call, then 2, 4, up to 64.
5. There is no pause by the clock and no cap on keys in flight.

## Why

The first version fixed the size at `1500 / concurrency` keys (31 with 48 workers) and switched batches off for
10 minutes after one slow or failed request. Load runs of 2026-12-10 (`tmp/bulk-delete-v2/RESULTS.md`), 1 h each,
profile `main`:

| Store | Request size | Rounds that used batches | Batch keys that fell back to single-key | Phase, s per 1000 bodies |
|---|---|---|---|---|
| RustFS 1.0.7 relaxed | 8 | 46 of 51 | 0.03 % | 1.86 |
| RustFS 1.0.7 relaxed | 31 | 6 of 44 | 10 % | 2.09 |
| RustFS 1.0.7 relaxed | 250 | 7 of 42 | 45 % | 1.93 |
| RustFS 1.0.7 relaxed | 1000 | 7 of 52 | 90 % | 2.00 |

- RustFS answers 8 keys in time and 31 keys too slowly. A fixed size is right for one store at most.
- On AWS S3 the largest round of each run (about 16 500 bodies) ran with batches paused, at 527 to 679 bodies per
  second. PR 2534 batched the same round at 1 163 bodies per second. The pause removed the gain where it is largest.
- A failed request of 1000 keys sends 1000 keys to the single-key path. After a failure the size must go down.

## Behavior

### State

In `Gc`, one set per mounted disk; rounds are serialized, shard calls of a round run one after another.

| Field | Start | Meaning |
|---|---|---|
| `blob_batch_keys_` | 16 | keys per request of the next batch wave |
| `blob_batch_skip_calls_` | 0 | shard calls that still skip the batch wave |
| `blob_batch_next_skip_` | 1 | length of the next skip |
| `blob_batch_off_` | false | unchanged: set by `Mismatch` then `Removed`, until unmount |

A new leader and a remount start from the table. Nothing is persisted.

### Per shard call

`L = min(backend.bulkDeleteKeyLimit(), cas_gc_bulk_delete_chunk_keys)`. `N` entries.

1. No batch wave when the probe failed, `blob_batch_off_` is set, `L < 2`, or `N < 2`.
2. No batch wave when `blob_batch_skip_calls_ > 0`; the call decrements it.
3. Otherwise `s = min(blob_batch_keys_, L)`. The entries are cut into chunks of `s` keys. A tail of 2 or more keys
   is one smaller chunk; a tail of one key goes to the single-key wave.
4. One pool job per chunk, at most `cas_gc_io_concurrency` at once, as today. The size does not change inside a
   call.
5. The single-key wave runs over the entries the batch wave did not settle, as today.

The rules of one batch job stand: a failed request and a slow answer each stop the batch jobs that have not
started.

### After the batch wave

`T` = `cas_attempt_timeout_ms`. `t` = the longest time of a request that answered, on the monotonic clock. Runs
once per call, also when the call rethrows. The first matching row applies.

| Observation | Size | Skip |
|---|---|---|
| A request failed: an exception of any kind (timeout, `ServiceUnavailable`, `SlowDown`, an incomplete response) | 16 | skip the next `blob_batch_next_skip_` calls, then double it, up to 64 |
| An answered request left a key unsettled for a reason other than `Mismatch`, or `t > T / 2` | half, not below 2 | none |
| Every request answered and settled its keys, `t < T / 4`, and at least one chunk had `blob_batch_keys_` keys | double, up to `L` | `blob_batch_next_skip_` back to 1 |
| Otherwise | unchanged | none |

`Mismatch` then `Removed` still turns batching off until unmount. Each size change and each skip logs one line:
a warning for a failed request, a debug line otherwise.

The size grows only on evidence at that size: a wave that could not fill one full chunk does not grow it.

### Bounds

- A store that fails every batch costs one batch wave per 64 shard calls at 16 keys per request.
- A store that is slow at every size ends at 2 keys per request. Slow answers stop the wave, so each call pays for
  the requests already in flight and no more.
- Keys in flight are at most `cas_gc_io_concurrency * L`: 48 000 with the defaults. The store's own signal bounds it
  in practice: a slow answer halves the size, `SlowDown` resets it.

## Open question: writers on the same prefix

Without a cap on keys in flight, GC can drive S3 to `SlowDown` on the `blobs/` prefix, which inserts share. The size
then drops to 16 and batches are skipped, but the inserts of that second already saw the refusals.

| Option | Effect |
|---|---|
| No cap (this draft) | Highest delete rate. Inserts can see `SlowDown` at each probe of the limit; they retry it |
| Cap the keys in flight at 1 750 (half of the S3 prefix limit of 3 500 requests per second) | No growth past `1750 / concurrency` = 36 keys with 48 workers: sizes adapt only downward |
| Cap by lowering the number of requests in flight as the size grows | Same keys in flight, fewer requests; by `rate = keys in flight / response time` this is not faster than small requests |

The load runs decide: count `SlowDown` answers to inserts with and without the cap.

## What goes away

- The 10 minute pause and its deadline.
- `kBlobBatchMaxKeysInFlight` and the `N / concurrency` term.

## Observability

`delete_keys_per_request` of the `pending_deletes` row is the size of the last batch wave of the round, as now.
New key: `delete_batch_skipped_calls`, shard calls of the round that skipped the batch wave after a failure.

## Tests

`Gc` unit tests with the injected clock:

- the first wave uses 16 keys; a quick wave doubles the size; it stops at `L`;
- a wave with fewer than `blob_batch_keys_` entries does not grow the size;
- `t > T / 2` halves the size, down to 2 and not below;
- a per-key error halves the size;
- a failed request sets the size to 16 and skips 1 call; the next failure skips 2; the skip stops growing at 64; a
  quick wave sets the next skip back to 1;
- the state is updated once when the call rethrows;
- a tail of one key goes single-key; a tail of two is a chunk;
- the tests of the 10 minute pause are removed.

Load, same stands as before. Acceptance:

- RustFS relaxed: batches run in most delete rounds; the phase is not slower than the base by more than 10 %.
- RustFS strict and GCS: not slower than the base by more than 10 %.
- AWS S3: the largest round uses batches; the phase is not slower than with PR 2534 by more than 20 %.
- No `Aborted` round, no lease loss.
- `SlowDown` answers to inserts are reported next to the base.
