---
description: 'Design for a CAS request contract that cannot be misused: a transport that deals in strings and is callable only with a key one class can make; one façade whose operations are admitted under a fence and whose every call names its retry policy; one deadline-bound engine for reads and writes; one five-alternative write result; and a read-modify-write primitive that replaces the hand-rolled loops.'
sidebar_label: 'Backend request contract'
sidebar_position: 43
slug: /superpowers/specs/cas-backend-token-contract
title: 'CAS backend request contract'
doc_type: 'guide'
---

# CAS backend request contract {#cas-backend-request-contract}

Revision 14 corrects these points against the code at `65159a3eefb0`: which key uses the hot-key lane,
how `ensureBlobPresent` publishes, which errors CAS treats as a credential failure, and which ref-lane
creates run under `once`. It also corrects every statement about when a request stops, when a loop stops,
who pauses and who reads after a refusal. The rest of the document is as revision 13 left it and was not
rechecked.

Revision 12 was the revision the implementation plan was written from; revision 13
brought the document in line with what landed. The construction found, and revision 13 folded in,
five things review could not have found without building it: `Conflict`, `Refused` and `GaveUp` all
carry `attempts_sent`, because an operator's attempt counters sum over every ending of a write, not
only `Committed`, while `Declined` carries none (a decline is answered by the read it was decided on, not by an
attempt); a `replace`'s resolve read checks the unchanged precondition *before* byte equality, because
byte equality is a proof only once the precondition has moved; the ambiguity a write settles is scoped
to one inner write of a `readModifyWrite`, not the call, so a conflict on write two does not retroactively
convict write one's attempts; the four bootstrap-control shapes (`claimMount` and its siblings, epoch
allocation, and the remount's re-anchor renewal) run off the mount fence, on `Pool::openRequests()`
(renamed from `gcRequests()`, which now serves more than GC) or `Pool::leaseRequests()`, because a self-remount runs with the
mount fence already latched lost; and the GC drain's liveness is the leader's own cached authority,
refreshed before every erase attempt and again before the drain-complete verdict, not a read per
decision. Revision 13 also records what six review rounds already knew but the checklist had not
yet written down: `CasOperation::pause`/`CasRequests::pause` (now `sleepFor`) for the hand-written loops that pace
themselves; the `ensureBlobPresent` inventory row's actual shape (`publish` under `once`, a fresh
envelope per physical attempt); one `txn_generation` captured at
transaction start and carried by every upload task through `resume`; that `CasFsck` only classifies
and never removes; that `stream` takes no size; that the identity probe is admitted with no liveness
predicate at all; that the engine reserves the backend's own figure per attempt (now `Backend::attemptEnvelopeMs()`), not
a field on the retry budget; and `Etag`'s class comment, which now states the role the value plays
rather than the wire field it happens to be on a given backend. `CAS_WRITE_UNATTRIBUTED` is recorded
as an open product question, not a decision: its only throw site died with the legacy write path, and
the engine now settles an ungrammatical response by resolve read. [What earlier revisions got
wrong](#what-earlier-revisions-got-wrong) keeps the record through revision 12; what remains for the
plan is checklist, not contract. This document supersedes
`docs/superpowers/cas/2026-09-02-retry-coverage-by-construction.md` and
`docs/superpowers/cas/history/2026-09-02-cas-empty-conditional-token-guard-design.md`, and revises the prerequisites of
`2026-09-01-cas-self-authored-mount-reclaim-design.md`.

## Problem {#problem}

Two audits of the same interface found two families of defect with one root.

**Identity.** Callers hold a **string** and hand it back to the backend as proof of what they
observed. Nine ways to manufacture that string were found and verified: an empty value that S3 and
Azure turn into an unconditional write; `*`; a quoted generation the GCS adapter unquotes; a write
token taken from a later, unrelated `HEAD`; a bytes/token pair assembled from two requests; dialect as
a runtime check; write and delete failing differently on the same bad input; decoders accepting an
empty persisted token that reaches the destructive delete; and a local refusal returned as remote
evidence. Two more were found reviewing the fix: a genuine observation of key `a` applied to key `b`,
and a dialect-free persisted string that `"123"` makes unclassifiable.

**Retry.** The three conditional-write primitives are pinned to a single HTTP attempt on purpose — a
transparently retried conditional write can cross a mount-lease boundary — and are safe only through
`CasRequestController`, which resolves an ambiguous attempt by an exact read before reissuing. They
are callable without it, and **twenty-three production sites do**: the pool-wide ref catalog written
twice per `CREATE TABLE` (the mechanism behind a reported ~40 % `CREATE TABLE` failure rate on GCS),
every write on the mount path, every GC-plane write, the loose table files. A dozen of those sites
are hand-rolled read-modify-write loops, each with its own discipline — unbounded, or a hundred
iterations with no sleep, or two attempts — and the reads that *are* retried are retried by the S3
SDK, up to 500 attempts at a 5 s cap with no jitter, about 41 minutes, outside any CAS deadline, so a
resolve `GET` inside a lease renewal can outlive the lease it serves.

One root: **callers touch the transport directly, and the transport accepts what it is handed.** A
value anyone can construct, a primitive anyone can call. The fixes are the same shape: make the
value unconstructible and the primitive uncallable, and give callers one layer above with one door.

A second waste rides along: `get` issues a `HEAD` and a `GET` though a `GET` returns everything a
`HEAD` does plus the body; `MountLeaseRenewer::claim` pays three requests on a successful adopt;
`GetStreamResult::token` is produced by a `HEAD` on every stream open and consumed by nobody;
`probeSentinelRaw` is a raw `HEAD`, then `get`'s `HEAD`, then a `GET`.

## The contract {#the-contract}

> **An `Etag` is minted only by `CasRequests`, from a transport response, of one key, and names
> exactly one version.** Nothing else can produce one, and nothing can apply it to another key.
>
> **`Backend` is transport: one physical request per call, strings in and strings out, and no call can
> be made without a `TransportAccess` that only `CasRequests` can construct.** No code outside a
> transport implementation calls the store. Four capability predicates on `Backend` are not transport
> and are named as such.
>
> **Every request belongs to an admitted operation.** An operation is admitted under a fence
> generation — `admit()` takes the current one, `resume(g)` one that a runtime record carries — and may
> carry one caller-supplied liveness predicate, a non-throwing `bool()` over facts the fence cannot
> see: a retired ref-table runtime, a replaced wedge, a stopping detached task. The engine consults the
> fence's generation and budget, then the predicate, at three points: before every attempt, before
> every sleep, and after a proven commit. A refusal before sending is `GaveUp{FenceLost, sent_any =
> false}`; a refusal after a proven commit is `GaveUp{FenceLost, sent_any = true}`, never `Committed`,
> because the write may be durable — the ref lane wedges on it, as it wedges on `FenceLostPostWrite`
> today. `admitted()` on the handle answers the same question where no request is made.
>
> **Every call names its retry policy.** There is no default, so a call that has not thought about
> retry does not compile.
>
> **One engine serves reads and writes alike, and every control-plane request is one physical
> attempt** — exponential backoff with full jitter, a window per request, and an exact read that settles an
> ambiguous write before it is reissued, except after a [failed connection](#retry). Under a lease-bound policy no attempt or sleep that
> would end past the lease is started.
>
> **A write reports what happened and what was seen, and never throws for a store answer.**
> `Committed`, `Declined`, `Conflict`, `Refused`, `GaveUp`; `Conflict` and `GaveUp` carry an
> `Observation` that distinguishes "nothing observed" from "proved absent" from "someone else's
> object"; `Refused` is the store's proof that the write never applied; `GaveUp` says whether anything
> was sent — because the ref lane's three arms and the renewer's "vanished" verdict hang on exactly
> those bits. `Committed`, `Conflict`, `Refused` and `GaveUp` all carry `attempts_sent`, because an
> operator's attempt counters have to sum over every ending of a write, not only the successful one;
> `Declined` carries none, since a decline is the answer of the read it was decided on, not an attempt's.

## One type {#one-type}

```cpp
class Etag;   // opaque; operator==; created only by CasRequests; no default constructor
                     // privately {backend id, key, dialect, value}; render() -> "dialect:value"
```

The word already lives in the code. It is not `Token`, because it is not something the caller
*sends*; it is something the caller *saw* — of one key, from one backend. "Etag" names the ROLE the
value plays — whatever the backend hands back as the object's identity for a conditional write — not
the wire field: it is a literal ETag on S3-compatible stores, a generation number on GCS's JSON
dialect, and a minted sequence value on the emulated/in-memory backends. A call given an
incarnation of another key or of another backend throws `LOGICAL_ERROR`: a programming error, not a
store answer. "Backend identity" is a per-instance counter id, never the address; the mount plane, the
GC plane and the tools each hold a `CasRequests` over the same `Pool`-owned backend, and their
incarnations are interchangeable by design (the mount observation map and GC's manifest-cleanup map
cross planes). A holder that keeps an `Etag` across calls — `MountLeaseRenewer::last_token`, the
mount observation map, GC's manifest-cleanup map, `CasBlobInDegree`'s condemned rows — must not
outlive the backend; all of them are owned by the `Pool` that owns it.

```cpp
static_assert(!std::is_default_constructible_v<Etag>);
static_assert(!std::is_constructible_v<Etag, String>);
static_assert(!std::is_default_constructible_v<TransportAccess>);
static_assert(!std::is_copy_constructible_v<TransportAccess>);
```

`render()` yields `dialect:value` for `system.content_addressed_log`, `CasInspect` and the one
comparison in [persisted incarnations](#persisted-incarnations). There is no inverse. Minting applies
the rules a response value must meet — the façade parsing **the transport's responses**, with the
dialect it knows from the backend it wraps:

| dialect | a response value is an incarnation iff |
|---|---|
| Generation | canonical positive decimal **after the SDK ETag-field quote strip** (`normalizeTokenValue` stays; the adapter installs the generation quoted): digits only, no leading zero, not `0` — zero is the dialect's absence sentinel |
| ETag | non-empty; not `*` after trimming whitespace; no comma — a list matches any member, and no known store puts a comma in a single entity tag |
| Emulated | non-empty |

A value that fails is not an incarnation: `CORRUPTED_DATA` naming the key on a read; the anomaly in
[the write anomaly](#write-anomaly) on a write. `list` mints through the same path where it surfaces
per-key values. `mintingTypeMatches` is deleted. "Not yet" is spelled `std::optional<Etag>`;
the sites that default-construct a `Token` today become optionals or are restructured.

## Two layers {#two-layers}

**`Backend` is transport, in strings, under a key.** It knows nothing of retries, fences or
incarnations. Each method is one physical request; each takes a `TransportAccess`, an uncopyable
token whose only constructor is private and befriended to `CasRequests`:

```cpp
class TransportAccess
{
    friend class CasRequests;
        friend class Backend;                    // migration only: the legacy forwarders need a key; deleted at the lock
    TransportAccess() = default;
    TransportAccess(const TransportAccess &) = delete;
    TransportAccess & operator=(const TransportAccess &) = delete;
};

class Backend
{
public:
    struct Raw    { String bytes; String value; };            // value: the store's own ETag/generation text
    struct RawMeta{ uint64_t size; String value; };
    virtual std::optional<Raw>     read  (key, TransportAccess &) = 0;   // one GET; bytes never from two responses
    virtual std::optional<RawMeta> head  (key, TransportAccess &) = 0;   // one HEAD
    virtual RawListPage            list  (prefix, cursor, limit, TransportAccess &) = 0;
    virtual RawRemoval             remove(key, String expected_value, TransportAccess &) = 0;      // If-Match
    virtual std::expected<String, RawConflict> write(key, bytes, std::optional<String> expected_value, TransportAccess &) = 0;
    virtual RawSentinel            probeSentinelRaw(key, TransportAccess &);   // default body kept; Native overrides
    virtual std::unique_ptr<ReadBuffer> stream(key, TransportAccess &) = 0;                        // data-plane body
    virtual void                   publish(BlobPublishRequest, TransportAccess &) = 0;             // data-plane, unconditional

    // capability predicates, not transport: answered from configuration or one preflight request; defaults kept
    virtual bool supportsListTokens() const = 0;
    virtual void checkPoolPreconditions();                // the one that issues a request (bucket versioning)
    virtual void checkSkipAccessCheckSupport();
    virtual void checkConditionalWriteSingleAttemptSupport();
};
struct RawConflict {};   // the store refused the precondition; 404 and 412 on an If-Match write collapse here,
                         // and the façade's resolve read is what tells them apart
```

`Raw` carries bytes and the store's value and nothing else: `ObjectMeta` (the owner triple no
production caller supplies or reads) and the `Range` argument of `get`/`getStream` (every production
caller uses the default window) are retired with their contract tests. The four predicates are
outside the transport contract: three answer from configuration; `checkPoolPreconditions` is
`runCapabilityProbe`'s step 0 and issues one bucket-versioning preflight.

Why a key argument and not private virtuals: C++ applies access control to the *call* through the
*static type*, so a private virtual in `Backend` leaves every public override on `InMemoryBackend` and
`ObjectStorageBackend` callable by anything holding the concrete type, and it leaves no room for a
decorator — `InstrumentedBackend`, the throttling seam, and the test decorators that forward
`inner->get(...)` today would not compile. A key closes both: no static type can call without one,
and a decorator forwards the key it was handed, so decorators keep working with no second friend.
Stated honestly: the guarantee is that **no code outside a transport implementation** can call a
transport method. An override or decorator is handed the key by reference and could store its address
for later; nothing detects that, and it is the same trust a transport implementation is given today.
Overrides may sit under any access specifier; the production backends and the test subclasses change
**signatures** (`Token` → `String`, `GetResult` → `Raw`), not access.

Why strings: the backend must consume the expected value on `write` and `remove` and produce the
observed one on every read, and if it did that in `Etag`s it would need to mint — a protected
minter every subclass inherits, which is the string-to-incarnation door under another name. So the
transport never sees the type. `CasRequests` extracts the value from an `Etag` it has verified
belongs to this key and this backend, and mints the response's value under the grammar above. The
type exists on one side of the key.

`write` is one operation with the precondition as a parameter (`nullopt` = the key must be absent);
`putIfAbsent`, `putOverwrite` and `casPut` collapse into it. `publish` returns `void` (no transport
but one can name what it wrote, and no consumer exists) and takes the key like every other method;
the three unconditional mutations on mount-owned staging keys live outside this API by design.
`stream` and `publish` are the data-plane exceptions to "one physical request": the SDK retries
inside a body stream and inside a multipart upload, and that is right for them; what the façade's
policy governs is the *initiation*.

**`CasRequests` is the only caller, and an operation is its unit.** It is constructed with a
**fence**, because the fence is a property of whoever owns the lease, not of a call: the mount plane
passes the mount fence, the GC plane a fence that only pool teardown closes (its writes are guarded by the `gc/state`
incarnation, not by a mount lease, as today), the tools an open fence (`CasDecommission` and `CasFsck`
consult no fence today — by omission, not by a stated choice; this makes the choice stated). The
bootstrap-control shapes — `claimMount`/`claimMountAwaitingExpiry`, `MountLeaseRenewer::claim`,
`claimOwnerOrThrow`, `allocateWriterEpoch`, and the remount driver's re-anchor renewal — never run on the
mount fence. The renewer's `claim` and the re-anchor renewal use `Pool::leaseRequests()`, an open fence; the
others use `Pool::openRequests()` (renamed from `gcRequests()`, which now serves more than the GC
plane), which refuses once teardown begins: a self-remount runs with the mount fence already latched lost, so a claim or a renewal made
while re-establishing that fence cannot itself be admitted under it; each of these sites' safety is
its own conditional write's precondition, never fence admission. The
fence has one non-throwing admission predicate over the two things it owns, the generation and the
remaining budget:

```cpp
struct Fence
{
    enum class Admit : uint8_t { Ok, LostOrRearmed, NoBudget };
    std::function<uint64_t()> generation;                                              // never throws
    std::function<Admit(uint64_t admitted_generation, uint64_t needed_ms)> admit;      // never throws
    std::function<void(uint64_t admitted_generation)> check_or_throw;                  // for the sites that want the exception
    static Fence open();   // generation 0 forever, admit always Ok — the lease plane and the offline tools
};
```

Landed as three closures rather than virtual methods, so a caller (or a test) swaps in a real mount's
fence or `Fence::open()` without a base class. Today the two predicates are disjoint and neither is
the one an engine needs: `checkFenceOrThrow` knows the generation and can only throw; `refAppendFenceOk`
knows the budget and never compares the generation. `admit` is both.

**The admitted generation is the operation's, not the engine's, and the fence is not the only
fact.** `ensureBlobPresent` captures the generation once and carries it across a `HEAD`, an intent read
and a publish ("this generation belongs to the operation, not to one attempt"); a part-write transaction
captures its own `txn_generation` once, at transaction start, and fans it out — not the operation
itself, which is single-threaded — so every concurrent upload task builds its own `CasOperation` via
`mountRequests().resume(txn_generation, liveness)` rather than sharing one across threads; `publishCkpt` takes it as a
parameter its callers read from **persisted runtime records**; `resolveWedgeOnce` says "never the
CURRENT generation: a retry that passes because the mount was re-armed is a write from an incarnation
that never admitted this transaction". And five ref-lane sites pass admission predicates that are
conjunctions of the generation with facts the fence cannot see — `catalog_life_invalidated`,
`superseded_by_remount`, `same_wedge_under_lock` taken under `state_mutex`, a stopping detached task —
"both are checked; neither implies the other". So the verbs are on an **operation handle**, admitted
by the caller, that carries the generation and, when the caller has them, the extra facts:

```cpp
using Liveness = std::function<bool()>;                       // non-throwing; facts the fence cannot see

class CasRequests
{
public:
    CasRequests(BackendPtr, Fence);
    CasOperation admit(Liveness = {});                             // admitted now, under generation()
    CasOperation resume(uint64_t admitted_generation, Liveness = {});   // admitted earlier; the generation came from a runtime record
    void sleepFor(uint64_t ms);                                    // a caller's own inter-iteration wait, on the engine's own clock; checks no fence, owner or deadline
};

class CasOperation                                             // move-only; every request re-checks its admission
{
public:
    bool admitted() const;                                     // fence and predicate; for verdict points
    void sleepFor(uint64_t ms);                                // same wait, for a loop that holds an operation rather than the plane

    std::optional<Object>       read  (key, const Retry &);
    std::optional<Meta>         head  (key, const Retry &);
    ListPage                    list  (prefix, cursor, limit, const Retry &);
    void                        forEachListedKey(prefix, Fn, const Retry & per_page, page_limit = 1000, on_page_fetched = {});   // Fn returns bool: false stops the walk
    Removal                     remove(key, Etag seen, const Retry &);
    Removal                     removeCurrent(key, const Retry &);           // head → remove(seen), re-head on Mismatch
    SentinelProbe               probeSentinel(key, const Retry &);
    std::unique_ptr<ReadBuffer> stream(key, const Retry &);                  // the OPEN is under policy; the body is the SDK's
    void                        publish(BlobPublishRequest, const Retry &);  // the INITIATION is under policy

    WriteResult create (key, bytes,                   const Retry &);
    WriteResult replace(key, bytes, Etag seen, const Retry &);
    WriteResult readModifyWrite          (key, DecideOnObject, const Retry &);   // reads the body
    WriteResult readModifyWriteOnPresence(key, DecideOnMeta,   const Retry &);   // HEAD only; one site
};
struct Object { String bytes;  Etag etag; };
struct Meta   { uint64_t size; Etag etag; };
enum class Removal { Removed, Gone, Mismatch };                       // a delete marker throws CAS_DELETE_MARKER, carrying the store's answer
```

At three points — before every attempt, before every sleep of its own, after a proven commit — the engine calls
`fence.admit(op.generation, needed)` and then the liveness predicate. `needed` is the reservation before an
attempt, the pause plus the reservation before a pause that ends in a reissue, the pause alone before a pause
between two decisions, and zero after a commit. `LostOrRearmed` or
a false predicate before sending is `GaveUp{FenceLost, sent_any = false}`; after a proven commit it
is `GaveUp{FenceLost, sent_any = true}`, never `Committed` — the check `putIfAbsentControlled` makes
today, reported as `FenceLostPostWrite`, on which the ref lane wedges because the write may be
durable. `NoBudget` is `GaveUp{Deadline}` with the lease as its source. The generation is bumped by
every loss *and every re-arm*, so an operation admitted under a prior lease incarnation gives up even
when the fence is currently open. The GC plane and the tools `admit()` against a fence whose generation never moves; the GC plane's
refuses once pool teardown begins. The predicate returns `bool` because the engine does not need to know why. `renew` distinguishes
"not attempted because we are stopping" from a fence or deadline refusal: it reads its cancellation flag
after the refusal, and a `GaveUp{FenceLost, sent_any = false}` with the flag set is `NotAttempted`. Every other
`GaveUp` of a renewal is terminal. There is no `Why::Cancelled`: a false predicate is
`FenceLost`.

**The owner of the work can stop it too, and that is not admission.** The owner is the query, or a
background owner such as the GC scheduler's stop (`CasOwner.h`). A background owner's stop is checked before
a mutation, a retry, a decision and a pause between decisions; it ends the call with the owner's own exception,
unless a write may have landed.
A query's stop is checked only after a failed attempt and in the pause that follows it, never before a
first attempt and never in the pause after a conflict. Outside `OwnerScope::owed`, nothing is resent after either stop; a
failure seen after a stop is never retried. A write that may have
landed is still settled by its read, and ends as `GaveUp{Unresolved}` if the read does not prove the outcome.
Work inside `OwnerScope::owed`, such as that read, is not cut short.

About forty-four hand-written admitted-generation checks exist today in seven files. The handle
replaces the ones that immediately precede a request. The ones that guard a verdict —
`ensureBlobPresent`'s dependency proof, `publishCkpt`'s `IdenticalSkip` and epoch-decrease arms, the
wedge's post-I/O recheck under `state_mutex`, `deleteCompletedRemovingAtSnapshot`'s post-read status —
become `op.admitted()` at the same place. The staging write buffer, outside this API by design, holds
a handle of its own. The five composite predicates the ref lane passes today lose their generation
term and keep the rest as the operation's liveness predicate; `publishCkpt`'s two callbacks and the
catalog's `LeaderFenceStatus` parameter are deleted with them. Sites that want the typed transient
exception with the operator message call `orThrow()`, which maps `FenceLost` back onto it.

The three write verbs are the three shapes the audit found, named by what the caller holds:
`create` holds bytes and a claim to be first; `replace` holds bytes and an observation;
`readModifyWrite` holds only a decision. `removeCurrent` is the delete-shaped sibling of
`readModifyWriteOnPresence`, for `casRemoveObject`'s `head` → `deleteExact` loop — the one hand-rolled
no-sleep loop that would otherwise survive. It re-heads after `conflictBackoff` and stops after
`kCasMaxDecisions` mismatches; under `once` the first mismatch ends it. `forEachListedKey` is the one verb whose single call is an
unbounded number of requests — `Gc::fold` over the whole refs prefix, the orphan-manifest sweep,
`CasFsck::listAll` — so its policy governs **each page**, not the walk: a walk of a thousand pages under
`standard` is a thousand request windows, never a truncated enumeration, and a partial fold is
exactly the error GC's coverage record exists to prevent. It keeps `page_limit` and `on_page_fetched`,
which `Gc::fold` and `CasFsck` set independently today, and its callback returns `bool` — `false`
stops the walk — so `probePoolBootstrapResidual`'s stop at the first decisive key is a `forEachListedKey`
and not a twelfth hand-written pagination loop. Today's five controller entry points go;
`resolveByExactGet` is the engine's own resolve step, not an entry point.

## One write result {#write-result}

```cpp
struct NotObserved {};                 // no read answered: admission was refused before sending, the resolve read itself failed, or it was never sent
struct ProvenAbsent {};                // the read completed and found no object
using Observation = std::variant<NotObserved, ProvenAbsent, Meta, Object>;   // Meta from a presence-only resolve, Object from a body read

struct Committed { Etag etag; uint32_t attempts_sent; bool resolved_by_read; };
struct Declined  { Observation seen; };                      // readModifyWrite only: decide returned nullopt; no attempts_sent — a decline is the answer of the read it was decided on, not an attempt's
struct Conflict  { Observation seen; uint32_t attempts_sent; bool any_ambiguous; };   // a competing write won; `any_ambiguous`: an attempt of the inner write was ambiguous before the resolve read settled it
struct Refused   { int store_error; String message; uint32_t attempts_sent; };      // the store proved this write never applied (the definite-failure whitelist)
struct GaveUp
{
    enum Why { Deadline, FenceLost, Unresolved, Attempts } why;   // every member has a producer; there is no Cancelled
    enum Source { Policy, Lease } deadline_source;           // which bound produced Deadline: the request's own, or the lease
    bool sent_any;
    Observation last_seen;
    uint32_t attempts_sent;                                  // the same count Committed carries; sent_any alone cannot feed an attempt counter
};
using WriteResult = std::variant<Committed, Declined, Conflict, Refused, GaveUp>;
std::optional<Etag> orThrow(WriteResult &&, std::string_view what);   // Committed → its incarnation; Declined → nullopt; the rest throw, table below; `what` names the call for the thrown message
```

`orThrow` throws, per alternative: `Conflict` → `ABORTED` with the observation rendered;
`Refused` → the store's own error code and message (today's `S3_ERROR` text); `GaveUp{Deadline}`,
`GaveUp{Unresolved}` and `GaveUp{Attempts}` → `throwCasWriteRetryLater` (`NETWORK_ERROR`, the retry-later
class today's budget exhaustion uses); `GaveUp{FenceLost}` → `throwCasTransientUnavailable`.
`allocateWriterEpoch`, which today treats non-convergence as a corruption verdict, uses the shared `orThrow`
instead: a call that does not converge after `kCasMaxDecisions` decisions, or whose request runs out of its
window, is retry-later (`NETWORK_ERROR`), not `CORRUPTED_DATA` — a recorded departure from the earlier plan,
kept because contention or a throttled store is not proof of a corrupted epoch record.

A controlled write has three outcomes today, and the third is consumed as a **protocol fact**, not a
diagnostic: `CasRefLedger::commitRefChunk` releases the transaction id only when the unresolved
reason proves nothing was sent and wedges otherwise; the recovery walk and the wedge retry act on the
same bit; `MountLeaseRenewer::renew` classifies `Committed` / `Conflict` / `NotAttempted` / `Vanished`
from the controller's fields. `std::expected<Etag, Conflict>` could express none of it and
would have collapsed "gave up" into an exception — precisely the bare-`Unresolved` collapse the ref
lane guards against. `sent_any` is the bit the wedge decision needs (today's
`unresolvedProvesNothingWasSent`, whose header says adding a member is a protocol decision — it stays
a protocol decision, now a field).

**The observation is a tri-state, not an optional.** `MountLeaseRenewer::renew` consumes
`resolve_observation_completed` on two paths: a conflict *without* an authoritative resolve is a
retry-later transient (`NETWORK_ERROR`), a conflict *with* a resolve that found nothing is
`Vanished`, terminal, fail closed. Two optionals would make "no observation" and "observed absent"
the same value, and getting them backwards either fails a healthy mount closed or keeps a mount
writing after a successor deleted its slot — the two errors this branch exists to keep apart. The
same tri-state is `slotOccupy`'s `Occupied` (an `Object` from the resolve read, and only from it),
`readModifyWrite`'s "404 on `replace` means the key vanished", and the `Why::Unresolved` case below.
It bends a rule revision 4 stated — "a `Conflict` carries no incarnation" — which is right for the
**write's own response** (today's `PutResult{PreconditionFailed, {}}` was exactly how empty tokens
entered circulation) and does not apply to an object the engine *read*.

**`Refused` is the third arm the ref lane already has.** `classifyConditionalWriteResult`'s
definite-failure whitelist (malformed request, entity too large, access denied) is returned as a
value by `putIfAbsentControlled`, and `commitRefChunk` switches on it: `DefiniteFailure` returns the
append attempt to `Ready` and reports the transaction id never used — distinct from the
`sent_any = false` arm and from the wedge. `stageManifest` compares against it too, and `isDeterministicBlobPublicationFailure` — the
publication loop's rethrow-versus-retry decision around `publish` in `ensureBlobPresent` — is its
third consumer; it stays with that loop, over `isDefinitelyRefusedWrite` without the refreshable credential class, because the loop's
next publication signs with the refreshed credentials, and moves out of the old
controller's file before the lock deletes it. Folding it into
`GaveUp{Unresolved}` would set `sent_any = true` and **wedge the lane** on an access-denied; folding
it into `sent_any = false` would be the lie `DefiniteFailureAfterAmbiguity` exists to prevent
(a definite refusal after an earlier ambiguous attempt of the same call proves nothing about that
attempt, and is resolved by read — the engine's rule, unchanged); throwing would turn a `switch` into
a `catch` at two sites. So it is an alternative, and the write surface stays exception-free.

**`Why::Unresolved`** is the outcome `slotOccupy` reports as `AttemptsExhausted` today: an ambiguous
attempt whose resolve read proves the precondition still satisfiable — `create`: the resolve found
`ProvenAbsent`; `replace`: the resolve's `Object` or `Meta` shows the *same* incarnation this call
expected — is unresolved but repeatable. When the call may not reissue (`once`,
`resend_unresolved = false`, or a stopped owner) it
ends here with `sent_any = true` and `last_seen` carrying whichever of `ProvenAbsent`, `Object` or
`Meta` the resolve produced; when that resolve read itself failed, `last_seen = NotObserved`. A call
that may reissue does so instead. A `readModifyWrite` whose own read failed before any write, with no bound refusing
that read (for example, the store refused it), also ends here, with `sent_any = false`. No deadline passed and no fence was lost — the only honest label is that it
is unresolved. (Admission lost *after* a send is not this; it is `GaveUp{FenceLost, sent_any = true}`;
a resolve read that instead shows the precondition has *moved* is not this either — it is `Conflict`.)
**`Committed`** carries `attempts_sent` and `resolved_by_read`, and **`GaveUp`** its `deadline_source`
and its own `attempts_sent`, because the mount runtime's counters (`CASMountRenewalAttempts`,
`CASMountRenewalRetries`, `CASMountRenewalRecovered`, `CASMountRenewalDeadlineExceeded`) are computed
from exactly those, and an operator reads `deadline_source` to learn whether the lease or the policy
bound ended a bounded renewal. `Declined` carries no `attempts_sent`, even though the `readModifyWrite` that
declined may have spent inner attempts before its final `decide` returned `nullopt`; a consumer that
needs that count is a reason to widen it, not a reason to assume it today.

`create`'s content-addressed corruption verdict (a different occupant at a content-addressed key is
`CORRUPTED_DATA` in `putIfAbsentControlled`, a plain `Conflict` in the mutable variant) moves to the
two callers that own the key's meaning — the ref lane and `stageManifest` — which compare the
occupant and throw.

## Retry {#retry}

```cpp
struct Retry
{
    std::optional<uint64_t> window_ms;           // how long one request may keep starting attempts; empty: the plane's window
    std::optional<uint64_t> lease_deadline_ms;   // absolute, boot clock, safety margin already subtracted
    bool single_attempt;                         // once(): one attempt, no reissue, no sleep; the resolve read is not an attempt
    bool resend_unresolved = true;               // false: an ambiguous write is settled and returned, never resent
    std::optional<uint64_t> outside_cap_ms;      // absolute; set only by cappedAt
    std::optional<uint64_t> attempt_spacing_ms;  // set: attempts start about this far apart, instead of the growing backoff

    static uint64_t backoff(uint32_t attempt);        // the engine's jittered pause after a fault, also for the hand-written loops,
                                                      // paced through CasRequests::sleepFor / CasOperation::sleepFor
    static uint64_t conflictBackoff(uint32_t loss);   // the pause after the loss-th consecutive clean lost race
    static Retry within(uint64_t ms);                 // a window of ms
    static Retry standard();                          // the window of the request plane
    static Retry untilLeaseSafe(uint64_t lease_deadline_ms, uint64_t margin, std::optional<uint64_t> window_ms = {});
    static Retry once();
    static Retry untilDefinitive();                   // no window; attempts about 1 s apart
    Retry cappedAt(uint64_t deadline_ms) const;       // ends no later than an outside deadline, such as a tool's --timeout
};
```

**One request is bounded by its window only; a loop of requests by a count.** The window runs from the
start of the call that sends the request; a lease deadline or an outside cap can only shorten it. It has no
attempts ceiling, because one "as a safety net" binds first under the throttling this design exists for: a
429 returns in tens of milliseconds, and sixteen attempts exhaust in about half a minute of jittered backoff.
`once()` is a flag. The window of a plane is the disk setting `cas_request_window_ms` (120 s by default), and
the user statement waits that long under throttling rather than failing faster.

A loop of requests never shares a deadline between them: a shared one leaves a later request no time after a
slow early one, and can refuse the read that settles a write already sent. A loop that re-decides stops at
`kCasMaxDecisions` (`GaveUp{Attempts}` in `readModifyWrite`). A paged listing has no bound of its own, and the
a server's background renewal has neither a window nor a count. The rule and its reasons are in the `Retry` doc comment
in `CasRetry.h`.

**`once` means one write attempt.** The resolve read that follows an ambiguous write or a refused precondition is
part of settling that one attempt, not a second attempt: `slotOccupy`'s contract — `Created` costs
one request, `Occupied` costs two (the create, then the resolve `GET`) — is exactly `create` under
`once`, and `Conflict{Object}` is only reachable because the resolve read is made.

**An attempt is reserved before it is started, and the guarantee is on the start side.** The engine
starts no attempt, and no sleep before a reissue, unless `now + sleep + attempt_reservation ≤ deadline`, and the
reservation is `Backend::attemptEnvelopeMs()`: the request timeout the single-attempt client is built with
plus two connect caps, one for TCP and one for TLS (zero on backends with no such
timeout, such as `InMemoryBackend`). `CasRequestBudget::attempt_timeout_ms` is not what the engine
reserves against; a test or a fixture that derives its clock arithmetic from the budget's field
instead of the backend's is calibrated to a number the engine never reads. What that timeout bounds
must be said exactly: Poco applies it as connect, send and receive inactivity windows per socket
operation, set three times inside one attempt, so it bounds an attempt that **stalls** and not one
that **trickles** — a peer that keeps sending a byte inside every window is not bounded by it. So the
promise is: no attempt that could not finish inside the bound is *started*; an attempt already in
flight against a trickling peer can outlive the bound. A read verb reserves one attempt envelope; **a write verb reserves two** — the write and the resolve
read that settles it. The reservation bounds when the write starts, not when its read ends: the read binds a
window of its own, so a write sent late in its window is still settled. The lease deadline and the fence bound
the read too, so "zero requests start after the lease boundary" stays true. Today the two controlled entry points differ:
`putIfAbsentControlled` resolves unconditionally, `putOverwriteControlledImpl` gates its resolve on
one attempt timeout and can refuse it — which is the renewer's path, so today `Vanished` is
unreachable at the lease edge; under the reservation it is reachable everywhere. Today
neither half holds: the controller budgets 5 s "as a scheduling estimate only" while the cloned
client keeps the disk's 30 s transport timeout. The carrier is the same door the profile already
opened: `object_storage_attempt_timeout_ms` beside `object_storage_retry_profile` in both settings
headers. On the CAS side `attempt_timeout_ms` and `lease_safety_margin_ms` **become parsed disk
settings** with today's values as defaults; today they are compiled-in struct defaults that
production never assigns. `CasRequestBudget` keeps those two, the request window, the connect cap and the pauses between recovery walks
(`recovery_retry_initial_backoff_ms`, `recovery_retry_max_backoff_ms`; the walks stop at
`kCasMaxRecoveryWalks`, 8) and
loses `operation_deadline_ms`, `max_attempts`, `retry_initial_backoff_ms` and `retry_max_backoff_ms`
(the engine's base and cap are its own constants); its three non-controller consumers of the deadline
— the two `CkptDeadline` constructions in `CasRefLedger` and `renew`'s `request_deadline` — become
`Retry::standard()`. `validateCasRequestBudget` keeps `attempt envelope + margin < TTL`, on which the
successor's observation threshold rests, and also requires two envelopes to fit into the request window and,
with a background renewer, `renew period + 2 envelopes + margin < TTL`.
`refAppendFenceOk` and the detached-drain deadlines read the survivors as before.

**Backoff is exponential with full jitter**: `sleep = uniform(0, min(cap, base · 2ⁿ))`, base 200 ms,
cap 5 s — the shape AWS and Google Cloud Storage both document. Today's engine has the exponent and no
jitter, so synchronized retries from many threads land in the same second under throttling; the
jitter is the one change to the algorithm. `Retry-After` is not honoured: neither `S3Exception` nor
`PocoHTTPClient` surfaces the header, and reading it would widen the upstream slice for a value the
jittered cap already approximates. Three reissues do not use this pause: a timeout of the first attempt is
reissued at once, a write whose failure names a failed connection waits 50 ms, and `untilDefinitive` spaces its
attempts by 0.8 to 1.2 s.

**What retries**, one classification for reads and writes: 429, 408, 5xx (`SlowDown`,
`InternalError`, `ServiceUnavailable` included), connection loss, client timeout, and the
credential-refresh class (`isRefreshableCredentialError`) after a refresh that installed a new client. **What does not**: 404
(an answer), 412 (`Conflict`, an answer — who reads after it is [below](#settle-rule)), the definite-failure
whitelist, and the deterministic local set. **The whitelist and the credential class are CAS-local.**
`isRefreshableCredentialError` matches named SDK codes (`INVALID_ACCESS_KEY_ID`, `ACCESS_DENIED`,
`INVALID_SIGNATURE`, `INVALID_CLIENT_TOKEN_ID`) and exception names (`ExpiredToken`, `InvalidToken`,
`InvalidAccessKeyId`, `SignatureDoesNotMatch`, `AccessDenied`, `AccountProblem`). It never matches
`S3Errors::UNKNOWN` by code alone, which is why CAS does not use `S3Exception::isAccessTokenExpiredError`:
the SDK reports every error it does not model as `UNKNOWN`, so the broad predicate would treat a
throttling answer of an S3-compatible store as a credential failure. The S3 object storage and its read
buffer keep the broad predicate ([below](#upstream-slice)).

`isDefinitelyRefusedWrite` is a malformed request, an entity too large, an access denial or a refreshable
credential error, plus two local refusals: `READONLY`, and an `errno` of `EACCES`, `EPERM` or `EROFS`. On
a build without S3 support only the local refusals remain. A credential error is therefore a refusal of
its own attempt, never an ambiguity. The rule on that class: the engine refreshes at most once per call.
If the refresh installed a client, the call reissues inside its window; if not, a write is `Refused` and
a read throws the store's error. Under `once` a write neither refreshes nor reissues; a `read`-loop verb,
`publish` included, may refresh but does not reissue, so the caller's next request signs with the new
credentials. A refusal that follows an unanswered attempt of the same write is settled by the resolve
read. **Anything unlisted is the third class, ambiguous**: settled by a read and
reissued until the window ends, never `Refused` — `NoSuchBucket`, `InvalidObjectState`, an unmodeled
name; that fall-through is what today's classifier does on purpose, because an unclassified error may
have landed, and a `Refused` on it would un-wedge the ref lane wrongly. The deterministic local set `isDeterministicLocalFailure` names today —
`LOGICAL_ERROR`, `NOT_IMPLEMENTED`, `BAD_ARGUMENTS`, `CORRUPTED_DATA` — which is rethrown at once,
because reissuing replays the same failure and buries the root cause. Three of today's four entry
points do this; `putIfAbsentControlled` — the ref lane's own — does not, and classifies any non-S3
exception as ambiguous. Unifying the rule means a `LOGICAL_ERROR` or `CORRUPTED_DATA` on the append
path becomes an exception instead of a value `commitRefChunk` switches on: it catches the exception, wedges the
lane and fails the waiting transactions. That is the intended behaviour, and the ref-lane tests that pin it change. This design adds two producers of
that set (a minting failure is `CORRUPTED_DATA` naming the key, an incarnation of the wrong key is
`LOGICAL_ERROR`), so the rule matters more, not less.

**What kind of exception is a store answer, landed.** Everything above classifies `DB::Exception`
(outside the deterministic-local set) and `Poco::Exception` — the two classes a transport failure
actually throws as — and both are settled by the resolve read like any other ambiguity. A third class,
any other `std::exception`, is never a store answer and propagates unchanged, unclassified and
unretried: a `std::bad_alloc` did not observe the store, and reissuing on it would misattribute a local
resource failure to the object store.

**The verdict is the call's, not the last attempt's.** A definite rejection or a 404 that follows an
earlier *ambiguous* attempt of the same call proves nothing about that earlier attempt — it may have
landed — so the engine resolves by exact read before it reports `Conflict` or `Refused`, exactly as
the controller rules today. A 404 on an `If-Match` write inside `readModifyWrite` means the key
vanished: re-read, and `decide` sees absence. "The same call" needs one refinement `readModifyWrite`
makes visible: whether an earlier attempt was ambiguous is a fact about one **inner write** — every
attempt of that inner write sends the same bytes, so "the resolve read found our bytes" is a
statement about *its* attempts, and a `Conflict` on it proves every earlier ambiguous attempt of *that*
inner write dead, not of the ones before it. The rest of what a call accumulates —
`attempts_sent`, `sent_any`, the last observation, the reissue count, whether a credential refresh
was already spent — stays call-wide across every inner write `readModifyWrite` makes, because those
are properties of the one logical call an operator's counters and a `GaveUp` verdict report on.

<a id="settle-rule"></a>**A conflict or an ambiguity is settled by one exact read before the call reports
anything** — an engine invariant, for every policy, `once` included. Two exceptions:

- **A clean refusal that another decision follows** returns `Conflict{NotObserved}` without that read, because
  the next decision reads after its pause. This is `readModifyWrite` before its last decision, under a policy other than `once`, and a hot-key
  submission that the caller repeats and whose base was read, not cached.
- **An attempt whose failure names a failed connection** is resent before any read, because a read would meet
  the same broken connection. This needs a policy that may resend: not `once`, not `resend_unresolved = false`.
  If the resend is refused by the fence, the lease or the window, the call gives up without a read. If an owner
  stopped, the read is made instead of the resend.

A `RawConflict` on `create`,
`replace` or the inner write of `readModifyWrite` is not an answer about *who* holds the key, and a
404 and a 412 collapse onto it below the façade; the resolve read is what tells "someone else's
object" from "vanished" — `renew`'s fail-closed `Vanished` and every "conflict terminal, its `Observation` the re-read" row
depend on it; today only `putIfAbsentControlled` does it unconditionally, and the reservation above is
what lets the overwrite path do it too. An
ambiguous write is resolved the same way: an exact read under the same policy, in a window of its own —
the engine's existing `resolved_by_get`, unchanged under the new verbs, with one ordering correction
for `replace`: the resolve first checks whether the precondition it sent is still what the read shows
**unchanged** (byte equality alone is not a proof — `decide` may hand back the same bytes on a
retry — the unchanged precondition is what makes byte equality a proof of anything), and only once the
precondition has *moved* does byte equality settle whether the new occupant is our own write landing
or someone else's. `NotObserved` therefore has these producers: an admission refused before
sending, a resolve read that itself failed, and a read that was never sent: the skipped read above, or a
resend refused before any read. A read is idempotent and needs no resolve; a retried
`read` is a fresh read with its own first ETag, so the drift check is undisturbed.

**Five policies, because there are five real differences.** (A policy names a call; a site with a
read and a write names two.)

- `standard`: everything that waits for a result and can afford a whole request window — catalog, `_ckpt`,
  table files, the GC plane, the mount at open, and most of **the capability probe**: a 429 is not an answer to
  "does the store enforce the precondition", a 412 is, so its steps retry like any other request and a writable
  mount at open succeeds under throttling.
- `untilLeaseSafe`: the bounded renewal (startup, the remount's re-anchor, a direct call, and the background
  renewal of a decommission claim (`bounded_background_renewal`), which runs `renew` on the mount fence), every
  read *inside* it, and the farewell.
- `untilDefinitive`: a server's **background renewal** only. It has no window and no lease bound. It ends on a commit, on a
  read that shows the slot changed or gone, on a local failure, or when its liveness predicate turns false.
- `once`: a request that its caller repeats by its own loop or cadence, or that is worth one attempt only, for
  example the ref lane's retries, the GC heartbeat pulse, the publication of a blob body, a multi-key conditional
  delete, the generation stamp of `_ckpt`.
- `within`: a window of its own. No production site uses it now.

The **farewell** at shutdown is a certificate of convenience: the clean marker lets `claimMount` reclaim
without the observation wait. It is worth a few seconds of a shutdown and not a whole window, so its window is the
larger of 10 s and two attempt envelopes plus 2 s. It also stops at the lease-safe deadline of the last
confirmed renewal: past it the successor's reclaim does not wait for the farewell. It is not one attempt,
because one 429 would then forfeit it. It is admitted against an **open fence**, not the mount fence: the mount fence
may already be closed, and an operation admitted under it would give up without
sending. The claim, the remount's re-anchor and a server's background renewal use the same open fence
(`Pool::leaseRequests()`). The farewell's
safety is `last_token`, the `If-Match` on the slot, not the lease it is retiring. A further shape would be a further
named constructor, never a parameter.

**The lease guarantee, mechanically.** `untilLeaseSafe` starts no attempt and no sleep that would end
past `lease_deadline − margin`, with the reservation above as the premise — the check
`pauseBeforeReissue` already makes, now with a reservation the transport is built to and with the
fence's `admit` carrying the same arithmetic for the mount's own margin. The resolve `GET` of a bounded renewal
used to live in the SDK's own loop outside this deadline — the amplifier in the audit's Gap 7 — and
now stops at the same lease deadline as the write. A server's background renewal runs past the deadline on purpose: its
`If-Match` keeps it from overwriting a successor, and the mount fence stops the writes the lease protects. `mountObservationThresholdMs` is unaffected: its
argument rests on `attempt envelope + margin < TTL` and on each attempt being bounded, and the
reservation makes the second premise true for an attempt that stalls; for an attempt that trickles it
does not, today or after this design, and that is stated here rather than claimed away.

## `readModifyWrite` {#read-modify-write}

```cpp
/// decide sees the current object (or absence) and returns the bytes to write, or nullopt: nothing to do.
/// It may consult the caller's state and may issue reads of its own through the same operation.
using DecideOnObject = std::function<std::optional<String>(const std::optional<Object> & current)>;
using DecideOnMeta   = std::function<std::optional<String>(const std::optional<Meta>   & current)>;   // presence only
```

Two verbs, one loop. `readModifyWriteOnPresence` reads by `HEAD`, never reports an `Object` in its
observations (a `Meta` instead), and has one site — `casPutObject`, whose bytes the caller froze
before the loop — so that "no operation issues a request it does not need" holds in this direction
too. The loop, once for everyone: read under the policy → `decide` → `nullopt` is `Declined{seen}`
(nothing to write; the observation is returned so the caller can say what it saw); otherwise
`replace` against what was read, or `create` if nothing was; `Committed` returns.

After a clean refused precondition (no earlier attempt of that inner write unanswered) the loop pauses,
reads the key again and re-decides on that read. A conflict costs one read, and a write that lands during
the pause cannot refuse the next decision. Only the last decision, and a call under `once`, settle a clean
refusal with a resolve read, to report what won. An ambiguous inner write is settled by an exact read,
scoped to that inner write: our bytes land as `Committed`; the precondition unchanged, or a read that failed, is
unresolved-but-repeatable and reissues (or, under `once`, ends in `GaveUp{Unresolved}`); anything else is a
`Conflict`. A 404 on the `replace` is a vanish: the next read finds nothing, and `decide` sees absence.
A deadline, a lost admission or a failed read before a decision is `GaveUp` with `sent_any` and the last observation.

Conflicts share no deadline: each request binds its own window, and after `kCasMaxDecisions` (100)
decisions the call ends in `GaveUp{Attempts}`. A query or a background owner that stopped ends it earlier. A clean lost race waits `Retry::conflictBackoff(loss)`, where
`loss` counts the consecutive clean losses of the call: `base = min(750 ms, 40 ms · (loss − 1))` plus a
uniform draw from [0, `base` / 4], so the first retry does not wait. A conflict that settled a transport
fault ends that run and waits `Retry::backoff`.

**The ref catalog key is the only key on the hot-key lane.** `CasRefCatalog::casUpdateImpl` submits to the
pool's one `CasHotKeys` instance, above this engine, which runs the submissions for that key one at a
time, so they never conflict with each other. A submission can still lose to another server, and to
`CasRefCatalog::deleteCompletedRemoving` (`deleteCompletedRemovingAtSnapshot` in the code), which replaces
the catalog without the lane. The other read-modify-write sites on shared keys stay on this engine, and
two writers of one pool can conflict there: `PoolMeta::admitOrValidate`, `publishCkpt`
(`publishCkptSnapshot` in the code), `allocateWriterEpoch`, `computeHeartbeatFloor`,
`fenceOwnClaim` and `Gc::acquireOrRenewLease`.

**The decision encodes the site's terminal conditions.** `readModifyWrite` is not "retry until
landed"; it is "re-decide, at most `kCasMaxDecisions` times, until the decision is `nullopt` or lands". A site whose conflict is
terminal today keeps it terminal by returning `nullopt` — or is not a `readModifyWrite` at all but a
`replace`. **`decide` may throw, and an exception from it propagates unchanged — never classified,
never reissued.** It is the caller's control flow, not a store answer: `casUpdateImpl`'s callers throw
four typed markers from inside `mutate`, each caught by exact type and mapped to a distinct outcome,
and `admitOrValidate`'s `LOGICAL_ERROR` on "vanished mid-admission" is the same shape; `Declined`
therefore needs no reason of its own. Anything the caller wants back it captures by reference; the
primitive carries no template plumbing. There is no between-attempts
callback (observability stays on the existing `observe` diagnostics).

The ref catalog — the site behind the `CREATE TABLE` failures — before and after:

```cpp
// today: CasRefCatalog::casUpdateImpl
for (size_t attempt = 0; attempt < kMaxCatalogCasAttempts; ++attempt)
{
    auto got = backend.get(key);                                // a 429 throws out; no retry
    auto next = apply(mutation, decode(got));
    auto res = backend.casPut(key, encode(next), got->token);   // one attempt; a 429 throws out
    if (res.outcome == CasOutcome::Committed) return …;
    /// Conflict: loop, no sleep
}
// after: one submission to the hot-key lane; `casUpdateImpl` pauses and submits again after a lost race
WriteResult result = op.hotKeys().submit(key, op, policy,
    [&](const std::optional<Object> & current) -> std::optional<String>
    {
        return encode(apply(mutation, decode(current)));
    });
```

## Where each verb goes {#inventory}

The design is the verb and the policy per site; what each site does today the migration re-reads
from the code, and the plan's checklist carries it. Rules first, then the sites.

- A loop that re-decides on conflict is `readModifyWrite`; its decide encodes the site's terminal
  conditions (declines, corruption throws, captured state such as "my previous attempt was an
  absent-create that lost") and may issue reads under a named policy.
- A site whose conflict is terminal today is `read` then `create`/`replace`, never
  `readModifyWrite`: the conflict is the verdict, and its `Observation` is the re-read the site makes
  today.
- A site whose authority is a **post-write read** rather than the write response stays hand-written
  over the verbs (`deleteCompletedRemoving`: a `Committed` whose resolution read still shows the old
  row is retry-later).
- A data-plane publish is not a conditional write and cannot be inside a `readModifyWrite`; the loop
  around it stays, its requests named.
- **A hand-written loop ends at its own count, and each request it sends binds its own window.** A server's
  background renewal is the exception: it has no count and no window.
  `ensureBlobPresent` stops after 8 publications, `deleteCompletedRemoving` after `kCasMaxDecisions` erases.
  Between iterations the loop sleeps with the engine's jitter: `conflictBackoff(loss)` after a clean refused
  precondition, `backoff(attempt)` after a fault or a refusal that settled one.
- A poll whose end is a time, such as `Pool::confirmPinnedRef`, uses that time only to decide whether the next
  pass starts. A started pass finishes, and its requests bind their own windows.

| site | after |
|---|---|
| `CasRefCatalog::casUpdateImpl` | the hot-key lane's `submit`, under the caller's policy, whose window each request binds anew, and at most `kCasMaxDecisions` submissions; `conflictBackoff` between submissions and `backoff` after a conflict that settled a fault. Namespace creation passes `resend_unresolved = false`: an unresolved write is not resent, and the loop pauses for `backoff` and submits a new decision. Every other result handled as today |
| `CasRefCatalog::deleteCompletedRemoving` | not on the hot-key lane; hand-written over `read` + `replace` + post-write `read`, each under `standard`, at most `kCasMaxDecisions` erases, jittered sleep between iterations; outcomes `Deleted` / `ProofRefused` / `EntryChanged` / `FencedOut` (via `op.admitted()`) and the retry-later throw stay. The drain's `Liveness` is not a per-decision read: it is the GC leader's own cached authority flag, refreshed by one `gc/state` read before every erase attempt and again before the drain-complete verdict is reported — a stale cache would let a deposed leader erase a row, or report completion on an authority it lost since its last erase, so both refreshes are fail-closed |
| `PoolMeta::admitOrValidate` | `readModifyWrite`, `standard` — bounded for free by `kCasMaxDecisions` (the livelock closes) |
| `PoolMeta::createOrValidate` | `read`, `standard`; on absence `create`; on conflict the row above — the steady-state open stays one `GET` |
| `publishCkpt` | `readModifyWrite`, `standard`; its decline-time verdicts (`IdenticalSkip`, the epoch-decrease arm) read `op.admitted()`. The generation stamp, `stampCkptGeneration3`, is one `replace` under `once` |
| `allocateWriterEpoch` | on `Pool::openRequests()` (bootstrap-control, not the mount fence); `readModifyWrite`, `standard`; the decide's subtree `LIST` and sentinel probe under `standard`; the post-conflict subtree re-check and its `CORRUPTED_DATA` live in captured state; non-convergence goes through the shared `orThrow` as retry-later, not its own corruption `switch` |
| `computeHeartbeatFloor` fence-out | `readModifyWrite`, `standard`; decide = the stability classification |
| `Gc::acquireOrRenewLease` | `readModifyWrite`, `standard`; decide **is** the machine: renew when ours; steal only when the lease tuple is unchanged across two observations **and** the heartbeat pair is unchanged **and** `allow_steal` (false on the manual path); `nullopt` otherwise; its `gc/hb` read under `standard`; `CORRUPTED_DATA` on vanish-after-observe |
| `Gc::pulseHeartbeat` | `read` under `standard`, then `replace` (or `create` when absent) under **`once`**, `owner = gc_id` as today; conflict terminal, the next pulse comes on cadence. `heartbeatLoop` gates each pulse on `i_am_leader`, an in-process flag reset when the deposed leader's next round completes, so a deposed leader may pulse a few more times under its own name — and the lease's liveness test is observation-based (an unchanged `(owner, hb_seq)` pair) precisely so that such stray pulses are tolerated, as today; what `once` removes is a deposed leader *fighting* for a whole request window |
| `casGcMaintenanceState` | `create` on absence, else `replace`, `standard` — "write if unchanged, else skip"; the one write made from inside a `catch (...)` is `once` |
| `CasPlainObjects::casPutObject` | `readModifyWriteOnPresence`, `standard` — a `HEAD`, never a body |
| `CasPlainObjects::casRemoveObject` | `removeCurrent`, `standard` |
| GC round commit; GC rebuild commit | `replace`, `standard` — no re-decide, and the verb says so |
| `claimMount` / `claimMountAwaitingExpiry`; `MountLeaseRenewer::claim`; `claimOwnerOrThrow` | one shape, three sites, none on the mount fence (`Pool::openRequests()`, and `Pool::leaseRequests()` for the renewer's `claim`; a claim is made precisely where no lease is yet held): `read`, then `create` or `replace`, `standard`; conflict terminal, its `Observation` the re-read; `claim`'s successful adopt goes from three requests to two. `claimMountAwaitingExpiry` repeats `claimMount` at its poll interval; it stops when the slot is claimed, when the holder is one that waiting cannot replace, or when the holder's incarnation has changed more than `kMaxObservationRestarts` times |
| `putDeterministicArtifact`; the outcomes log | `create`, `standard`; compare-adopt on the `Conflict`'s `Object` |
| `PartWriteTxn::ensureBlobPresent` | a hand-written loop of at most 8 publications (`max_publication_attempts`), with `Retry::backoff(attempt)` between them; each request binds its own window. An iteration sends a `head` under `standard`. If the body is present and its ETag names an incarnation, it reads that incarnation's deletion intent under `standard`: no intent means the body is adopted, behind `op.admitted()`; an intent means a new publication. An absent body, or an ETag that names no incarnation, also means a publication. The publication is `op.publish(…, Retry::once())`, one physical attempt, never the shared `standard`: a reissue by the engine would send the identical envelope, and on a content-derived-ETag dialect that re-publishes the incarnation GC already condemned. Each streaming publication mints a fresh envelope; a server-side copy of a staged object is sent at most once per staging object, and only when the `head` found no body. A deterministic failure, a lost admission or a stopped owner ends the loop at once; a credential error does not. After the eighth failed publication the call throws retry-later |
| `MountLeaseRenewer::renew`, `renewForRemount` | `replace`, `untilLeaseSafe` |
| `MountLeaseRenewer::renewUntilDefinitive` (a server's background renewal) | a hand-written loop of `replace` under `untilDefinitive`. After `Refused` it waits one renewal period and sends the same body again. After a `Conflict` whose resolve read failed it repeats only the read until it observes the slot. It sends the same body again if the slot still holds our last confirmed body; any other occupant, or an absent slot, is terminal |
| `MountLeaseRenewer::terminate` (farewell) | `replace`, `untilLeaseSafe` with a window of its own (at least 10 s), on an operation admitted against an open fence; the refusal's `Observation` is the re-read |
| `runCapabilityProbe` | every call `standard`, except the batch conditional delete, which is `once`; its delete-marker refusal keeps its operator message (below) |
| `probePoolBootstrapResidual` | one `read` of `_pool_meta`, then `forEachListedKey` that stops at the first decisive key and otherwise walks to the end, then one `read` of a listed catalog, all `standard`; a failed `_pool_meta` read falls through to the `LIST`, a failed `LIST` returns `Indeterminate`, and a failed catalog read returns `ResidualWithoutMeta` |
| the ref lane's first write of a record (`commitRefChunk`; the tombstone of `ensureEpochOpenForAppend`) | `create` under `standard` on a `resume(g, liveness)` handle. `Refused` and `GaveUp{sent_any = false}` return the lane to `Ready`; `GaveUp{sent_any = true}` wedges it. On `Conflict{Object}` the lane compares the occupant: its own bytes are a commit, a successor's tombstone closes the lane, and in `commitRefChunk` any other object faults the lane with `CORRUPTED_DATA`. A `Conflict` that names no occupant wedges the lane |
| the ref lane's retries (`resolveWedgeOnce`; the epoch tombstone of the recovery walk, `runRecoveryWalkOnce`) | `create` under **`once`**: the caller's own loop is the retry. `resolveWedgeOnce` runs on the generation that admitted the wedged attempt; `Refused` and `GaveUp` leave the lane wedged, and the next flush tries the same key again. In the recovery walk `Refused` and `GaveUp` throw retry-later, as does a `Conflict` that names no occupant; the recovery loop then pauses and starts another walk, at most `kCasMaxRecoveryWalks` in all, while the mount is still admitted; `Conflict{Object}` is a record the walk applies before it continues. The walk's reads run under `standard` |

## The upstream slice {#upstream-slice}

One commit under `src/IO` and `src/Disks/DiskObjectStorage/ObjectStorages/S3` (and `IObjectStorage.h`
for three overloads), generic, no CAS identifier, portable on its own. Four facts make it necessary;
its promise is stated below; its mechanism and its line count are the commit's own.

**A plain `GET` never carries a GCS generation.** The generation reaches the SDK's ETag field only
through `applyGcsConditionalDialectToResponse`, which `PocoHTTPClient` invokes only
`if (isNativeConditionalRequest(request))`; `ReadBufferFromS3::sendRequest` never marks its
`GetObjectRequest`. Today's `get` works on GCS only because its token comes from `nativeHead`, which
marks. So `ObjectStorageRequestMode` moves out of `WriteSettings.h` into its own header, `ReadSettings`
gains it, and the read buffer marks its `GET` under it. Marking every `GET` unconditionally instead
would put the generation into the ETag the Iceberg version-hint writer copies into an **unmarked**
`If-Match`; the mode gate is necessary.

**A reissued `GET` can straddle a replacement.** `ReadBufferFromS3::nextImpl` reissues from the
current offset on a mid-body failure without `If-Match`, and `getObjectMetadataFromTheLastRequest`
reports the last response, so `readSmallObjectAndGetObjectMetadata` cannot keep its own word
"consistent". The buffer records whether any reissue answered with a different ETag, and the S3
override of `readSmallObjectAndGetObjectMetadata` throws after draining if one did. That overridable
function is `read`'s implementation under the request mode, and it is the seam the Native test fakes
use — nothing in CAS casts a buffer.

**The SDK retries control-plane requests outside any CAS deadline, twice over.** `readObject` takes the
default client (500 attempts at a 5 s cap), and beneath it `ReadBufferFromS3` reissues up to
`max_single_read_retries` (default 4) with its own backoff, for every retryable S3 error including
429; `HEAD`, `LIST` and conditional `DELETE` reach `IObjectStorage` through methods that take no
settings and use the default client. `WriteSettings` already carries `object_storage_retry_profile`,
which `writeObject` honours by selecting the single-attempt client. `ReadSettings` gains the same
field, and `readObject` under it selects that client and pins `max_single_read_retries` to one; both
settings gain `object_storage_attempt_timeout_ms`, which the single-attempt clone is built with; and
`tryGetObjectMetadataWithNativeToken`, `iterate` and `removeObjectIfTokenMatches` gain overloads that
take the retry profile — default bodies forward for `Default` and refuse `SingleAttempt` with
`NOT_IMPLEMENTED` (the capability `supportsRetryProfile` already gates the writable mount), S3 bodies
select the client exactly as `writeObject` does. `S3ObjectStorage` overrides all three today, `AzureObjectStorage` only `iterate`, and no decorator
overrides any — which is what makes a writable Azure open refuse at the base default. The capability check that gates `SingleAttempt` runs
today only for a writable Native open; a **read-only** pool over a storage without the overloads keeps
its control plane on `Default` — the one regime where the SDK still retries a control-plane request,
and a regime with no lease, so no lease guarantee is at stake; a writable open over such a storage
refuses as today. The default client, with the disk's `retry_attempts`, serves the data plane and
that read-only regime only. No operator is asked to lower
`retry_attempts`; the data plane keeps the SDK's retries (a soak note records a merge that needed
them under `SlowDown`) and the control plane never uses them.

**Pinning the read to one attempt breaks credential rotation unless the storage learns of it.**
`ReadBufferFromS3::processException` refreshes an expired token into the **buffer's own** client and
returns "retry"; with one attempt the buffer rethrows and the refreshed client dies with it, and the
storage's next buffer is built from its unchanged client. (No CAS `head` recovers it either:
`tryGetObjectMetadataImpl` has no catch.) The carrier is the `credentials_refresh_callback` the storage hands the buffer — today it only
*returns* a client, which the buffer keeps for itself; under the single-attempt profile `readObject`
hands the buffer a **wrapping** callback that installs the new client into the storage before
returning it. With one attempt the buffer still throws after refreshing (`last_attempt` is true on
attempt one), so `read` recovers on the engine's next reissue, which then sees the installed client.
The buffer's refresh predicate is the access-error class `isAccessTokenExpiredError`
(`INVALID_ACCESS_KEY_ID | ACCESS_DENIED | INVALID_SIGNATURE | UNKNOWN`), and it fires on that class. The other verbs get the refresh **where their
request is actually issued**: `head` issues its request inline in `S3ObjectStorage`, and the
`refreshAndRetryOnExpiredCredentials(fn)` helper wraps it (catch the same broad class, refresh through the
callback, `client.set`, reissue once). The conditional `remove` is wrapped by the same helper only outside
the single-attempt profile; under that profile it is left to the engine. `write`
issues its request from `WriteBufferFromS3::finalize` after `writeObject` has returned, and `list`
from `S3IteratorAsync` on the list pool against the client captured at construction, so neither can
recover in place. For every verb, except a write under `once`, the engine, on `isRefreshableCredentialError`, calls
`IObjectStorage::tryRefreshCredentialsViaCallback` through the CAS backend, so the storage installs the
refreshed client, and the engine's next reissue (`remove` or `write` again; `Backend::list` rebuilds its
iterator) sees it. For `remove`, `write`, `list` and `publish` this is the only refresh; `read` and `head`
refresh in the storage first. The credential story, per verb:

| verb | request issued in | who refreshes | recovers |
|---|---|---|---|
| `read` | `ReadBufferFromS3` | the buffer, through the wrapping callback that installs into the storage; then the engine, whose own refresh decides the reissue | on the next engine reissue |
| `head` | `S3ObjectStorage`, inline | `refreshAndRetryOnExpiredCredentials` around the request | in place |
| `remove` | `S3ObjectStorage`, inline | the engine, via `tryRefreshCredentialsViaCallback` | on the next engine reissue |
| `write` | `WriteBufferFromS3::finalize`, after `writeObject` returned | the engine, via `tryRefreshCredentialsViaCallback` | on the next engine reissue |
| `list` | `S3IteratorAsync`, on the list pool | the engine, via `tryRefreshCredentialsViaCallback` | on the next engine reissue (`Backend::list` rebuilds its iterator) |

**The promise.** `read` is one request and never mixes two bodies; `head`, `remove` and `write` are
one request each; `list` is one page at a time but a page may be several `ListObjectsV2` calls,
prefetched on the list pool — so its single reservation under-reserves it, a precision gap and not a
soundness one, since `list` never runs under a lease-bound policy; the emulated sentinel keeps its container stat, because a bare local
`GET` cannot tell "key absent" from "pool directory gone", and the Native sentinel is one `GET`;
credential rotation recovers within one engine reissue on every verb whose policy may reissue, per the table
above; every attempt is bounded by the reservation as stated; `read`
refuses a body larger than the compress bound of the largest control-plane cap
(`ZSTD_compressBound` over the caps table, computed once beside it, through
`readSmallObjectAndGetObjectMetadata`'s `max_size_bytes`) — a manifest that decodes to 256 MiB may
legitimately be stored larger, and the bound is on stored bytes.

Under the project's rule for shared surfaces this slice is consulted before it is written; the user
has approved the direction.

## Persisted incarnations {#persisted-incarnations}

GC must remember which publication it condemned — a republished blob is payload-identical to the
condemned one and byte-different only by its envelope's `incarnation_tag`, which is what makes a
content-derived ETag differ. It persists the two strings the `cas_run` format already carries,
`token_type` and `token`, and the type those fields have today is `Token`, which this design deletes.
Their type becomes `PersistedEtag { String dialect; String value; }` — the target for
`TokenFields::build` and `writeTokenFields` in the wire vocabulary, the record-stream and outcomes
formats, and `CasBlobInDegree`'s condemned rows —
with one operation, comparison against a `render()`, and **no path to an `Etag`**; the
"no inverse" rule lives in that type. The persisted pair is compared, as text, against the rendering
of a live observation of the same key:

```cpp
auto op = requests.admit();          // the GC plane: no mount lease
auto meta = op.head(blob_key, Retry::standard());
if (meta && meta->incarnation.render() == persisted)
    op.remove(blob_key, meta->incarnation, Retry::standard());
```

The incarnation handed to `remove` came from `head`, of that key, from this backend; the persisted
string never became one; a dialect-tagged string cannot be misread across dialects. A stale or garbage
row fails to match: GC records `Replaced` — justified by a live `HEAD`, remote evidence — keeps the
meta and drops the row; a blob touched in the window is re-condemned by the supersession path, and a
republished-then-abandoned one is reclaimed on the next publication of that content, as today. Four
sites compare a persisted token with a live one and all become render compares: GC's redelete removes
on a match; `CasFsck`'s retirement check compares the same way but only classifies the mismatch as a
finding — `CasFsck` is read-only end to end and never removes anything itself; the fold's supersede
compare and the meta writer's confirmation registry compare only. The cost is one `HEAD` per condemned-blob delete where today there is one only
on a mismatch; GC's delete phase is background and round-budgeted.

## The write anomaly {#write-anomaly}

`write` must return a value the grammar accepts; a response without one has nothing to return.
`runCapabilityProbe` depends on write values structurally — `t1` from step 1 is step 4's
precondition — and refuses a nameless-write store today only by accident; it will refuse it by name.
At runtime a nameless response is a store anomaly and the write **may have committed**. On the
Native/S3 write path the engine settles this without ever throwing: `tryMint` returns `nullopt` for a
value no grammar accepts, and the write loop treats the reset outcome as an ordinary ambiguity, settled
by the same resolve read every other ambiguity is — `CAS_WRITE_UNATTRIBUTED` has no throw site left on
that path. The emulated dialect still throws it, from `emuMintToken`, for the one case it alone can
produce (a just-completed write the emulated store reports no etag for); the write
loop treats that throw as an ambiguity too, settled by the same read. The fallback `HEAD`
in `tokenFromWriteResult` is deleted, and because every write now goes through an operation there are
no raw callers left to reach the exception even where it is still thrown. Whether a distinct
unattributed-write *signal* (an event, a counter) is wanted on the Native path, now that the error
code no longer marks it, is an open product question this design does not settle.

## What is promised about requests {#request-promises}

**No operation issues a request it does not need**: `read`, `stream` and the Native `probeSentinel`
issue no `HEAD`; `head` issues one; `readModifyWriteOnPresence` issues no `GET`. Reading an object's
metadata is one `GET` at the caller level: `MountLeaseRenewer::claim` goes from two and three requests
to two and two; the manifest reader's own change (`2026-09-02-cas-manifest-cache-by-id-design.md`, deleted in `05b2a33ff32`; landed, see `14f423aea98`)
landed first and independently.

**Control plane and data plane are two regimes, and the line is the nature of the request.**
Control-plane requests — everything through an operation — are small, bounded by their policy, single-attempt
at the transport and retried by one engine. Data-plane requests — the blob stream on the `MergeTree`
read path (the body behind `stream`) and `publish` (multipart with its own per-part retries) — are
large streams where the SDK's per-request retry is right, and stay on it. `stream`'s *open* is under
the caller's policy because `CasBlobInDegree` streams GC blob-target runs — a control object —
through it. Retiring `stream`'s `HEAD` also retires the size it fed to the read buffer's allocation
hint; a small control object streams through a default-sized buffer, which is the cost of not
issuing the request. `stream` takes no size parameter at all — there is no way for a caller that
happens to know the size to pass it, landed or otherwise.

Not promised: multipart writes above `max_single_part_upload_size` are several requests; `list`
prefetches the next page.

## Assumptions {#assumptions}

**One, and it is assumed, not probed.** An incarnation names one version, and the store never reuses
one for **different** content; the capability probe does not test this, and it is a requirement on
every backend. What no contract can promise is that identical content never yields the same
incarnation — a restored copy of an old body may carry the old ETag — and a design that recognises its
own body by bytes also recognises a restored copy. This defeats `proven_dead_token` observation just as
much; it is stated here once.

## Seams, named {#seams}

- **Tests have one door: a `CasRequests` over an open fence, `admit()`, `Retry::once()`.** No test
  calls a `Backend` method — none can, without the key. Tests obtain incarnations by performing
  operations on `InMemoryBackend` through it; a "wrong" one for a key is that key's **previous**
  incarnation after an overwrite. The direct transport calls in the CAS gtest files, the
  `InMemoryBackend` subclasses and the four classes deriving from `Backend` directly change with the
  signatures; the plan's checklist counts them.
- **Decorators keep working.** `InstrumentedBackend`, the test decorators, and the new
  `ThrottlingBackend` forward the `TransportAccess` they receive. `ThrottlingBackend` has two modes:
  **first-per-key** — refuse the first request on every key once with a chosen retryable status,
  which is the deterministic seam the coverage gate needs — and **every-*n*-th**, for the
  distribution tests. The fake GCS service of the integration suite gains the first-per-key mode on
  its control surface.
- **`runCapabilityProbe`** constructs three synthetic tokens today and cannot under this contract. It
  is reordered so every wrong value is the same key's stale incarnation: overwrite with `t1` first,
  then the refusal check with `t1`; on the CAS key, create and commit with `ct1`, then the stale
  conflict; the wrong-token delete with `t1`. Bodies differ, so ETags differ, and the store answers as
  today. The one production site the compiler lists at the lock that is not a mechanical migration.
- `InMemoryBackend::setEnforceTokens(false)` stays; it models the store. `EmulatedSingleProcess`'s
  `emu_mutex` comment ("process-wide") is corrected; its nonce fallback for an empty stat etag throws.
  Native-over-Local convenience fixtures move to `EmulatedSingleProcess`; the two Native fake families
  gain an override of `readSmallObjectAndGetObjectMetadata`.
- `InstrumentedBackend` counts the new operations; `CAS*Get` / `CAS*GetStream` events are retired.
- **A delete marker** is a named exception, `CAS_DELETE_MARKER`, thrown by `remove`; the two consumers
  keep their verdicts by catching it — the probe rethrows `NOT_IMPLEMENTED` with its operator message
  about bucket versioning, GC's redelete rethrows `LOGICAL_ERROR` — so the message an operator sees
  today is the message they see after.

## Landing order {#landing-order}

Five steps, each green. The plan carries the site checklists; the rules that make the migration
safe are these.

1. **Safety, inside the backend, small.** In `ObjectStorageBackend`, no caller change: the full
   minting grammar enforced at the legacy write entry points as `LOGICAL_ERROR`, the same on the
   delete path across all three backends, the grammar applied where `HEAD` and `list` mint as
   `CORRUPTED_DATA`, and the fallback `HEAD` replaced by `CAS_WRITE_UNATTRIBUTED`. After it no clobber
   path is left.
2. **The upstream slice**, one commit, the four facts above; `IO/`, `ObjectStorages/S3/` and the
   three `IObjectStorage` overloads; no CAS identifier.
3. **`CasRequests`, `CasOperation`, `Retry`, `WriteResult` and `TransportAccess` beside the old,
   independent of it.** The new engine is today's controller's algorithm with three changes — jitter,
   reads, a window as the only bound of one request — under the new verbs, minting from the transport's strings.
   The old controller is **not** rewired onto it: delegation would need a `Token`→`Etag`
   conversion, which is the door, so two engines coexist for the length of the migration and the old
   one is deleted whole at step 5. The `Backend` interface gains the new string-and-key signatures
   here, and the production backends implement both sets until step 5. **The new methods are the
   primitives; the legacy methods forward to them through the virtual**, obtaining the key from a
   `protected: static TransportAccess Backend::migrationAccess()` that exists only for the window and
   goes with the legacy signatures at step 5. This is not a style choice: the CAS gtest files
   carry hundreds of *overrides* of transport methods — counting backends, scripted `putIfAbsent`s,
   `HeadThenDeleteOnceBackend`, `FailDeletesUnderPrefixBackend` — and they are the fault-injection
   seams. If the legacy methods were the primitives, a production site migrated to `op.create` would
   reach `Backend::write` and an override written against `putIfAbsent` would stop firing with the
   test still green, the worst failure a migration can have. So each test override moves to the new
   signature **in the same commit as the production site it instruments**, and the commit shows the
   fault still fires. `ThrottlingBackend` and its gate land here, **before** the migration, so the
   migration runs under it. Because the legacy methods now forward, `Range`, `ObjectMeta` and
   `GetStreamResult::token` — which a forwarding `get`/`getStream` cannot preserve — are retired
   **here**, with their contract tests, not at the lock.
4. **Migration by connected component, every call naming its policy**, tests with their production
   files. `Token` crosses files in returned and out-parameter positions, so the unit is the token-flow
   component, not the file (`Pool::stagingPutIfAbsent`'s out-token declared in one file, implemented
   in another, consumed in a third; `CasRefCatalog::Snapshot::token` compared in GC;
   `acquireOrRenewLease`'s `Token &`), and the token-carrying structs go with their component
   (`GetResult`, `HeadResult`, `ListedKey`, `CasRefCatalog::Snapshot`, `SlotOccupyResult`,
   `CasOverwriteResult`, `MountRenewResult`). Within a component the work is mechanical: `get` →
   `op.read(…, Retry::…)`, `head`, writes → `create`/`replace`/`readModifyWrite` (the loops
   collapse), deletes, `forEachListedKey`; the `read`-or-`stream` decision per site is already
   tabulated by the review of revision 1. Delegated, reviewed per component, gate green after each.
5. **The lock.** The old `Backend` signatures, the old controller and its five entry points and test
   file, `Pool::backend()`, `Token`, `mintingTypeMatches`, the fallback `HEAD` and
   `CasRequestBudget`'s dead fields, `Backend::migrationAccess` and the `friend class Backend` line
   are deleted; the four `static_assert`s go in. The compiler lists what was missed.

Unconstructibility and uncallability are properties of step 5; key binding, admission and the
write result of step 3 for every migrated site. Until then the safety rests on step 1 — what is
needed immediately — and the retries on step 3.

## Verification {#verification}

**Compile time.** The four `static_assert`s; no valued `Etag` construction outside
`CasRequests`; a `Backend` transport method called from anywhere without a `TransportAccess` does
not compile, including from a test and from code holding the concrete backend type; a verb without a
`Retry` does not compile; a verb outside an operation does not exist.

**No site without a retry, executably.** Under `ThrottlingBackend` in first-per-key mode (every
key's first request refused once with 429), the pool-level scenario tests — `CREATE TABLE`, `INSERT`,
`DROP`, `RENAME`, a writable mount at open (probe included), a GC round — all succeed, and every key
touched shows exactly one refusal and at least one reissue. Every key the gate's scenarios touch: the
first request on `gc/hb` is the pulse's `read` under `standard`, which reissues, and the `once` writes
of the pulse and the wedge retry are never a key's first request. One `once` write *is* a key's
first request — the recovery walk's epoch seal at `T+1`, a key nothing has requested — and it is
reached only by a dead-epoch recovery, which none of the gate's scenarios run; it is the gate's one
stated exclusion. This is the audit as a test: a call under
`Retry::once()` where `standard` was meant turns the gate red in seconds.

**The lease, on fake clocks.** Under sustained 429, `untilLeaseSafe` starts its last write attempt no later than
`lease_deadline − margin − 2 · attempt_reservation` and starts **zero** requests after
`lease_deadline − margin`; a bounded renewal whose
resolve `GET` is throttled terminates by the deadline rather than hanging, with
`GaveUp{deadline_source = Lease}`; the single-attempt client the fake S3 storage hands out is
constructed with `request_timeout == object_storage_attempt_timeout_ms`.

**One request is bounded by its window only.** Under zero-latency 429s, `standard` keeps reissuing until its
window has no room for one more attempt and gives up with `GaveUp{Deadline}`, never by a count; `once` sends
one write and no sleep, and its conflict costs exactly one resolve read.

**Backoff as a distribution.** Over a thousand series on fake clocks, `sleep ∈ [0, min(cap, base·2ⁿ)]`
with a mean near half the ceiling; without jitter the test is red.

**The write result.** A write whose only attempt was refused by admission before sending reports
`GaveUp{FenceLost, sent_any = false}`; one that went ambiguous and then hit the deadline reports
`GaveUp{Deadline, sent_any = true}`; one that committed and then failed admission reports
`GaveUp{FenceLost, sent_any = true}`, never `Committed`; `commitRefChunk` releases the transaction id
on the first and wedges on the other two — the existing ref-lane tests, re-pointed at the fields.
`Refused` from an access-denied fake: the ref lane returns the attempt to `Ready` and does not
wedge; `stageManifest` throws its definite-failure message. The observation is honest: every
412 on a `create` or `replace` is followed by one resolve read before the call returns, unless a bound refuses that read; a resolve that finds nothing carries
`ProvenAbsent` and `renew` reports `Vanished` on it; a resolve read that fails carries `NotObserved`
and `renew` reports retry-later — the two existing renewer tests, re-pointed.
`Committed::attempts_sent` and `GaveUp::deadline_source` feed the two mount counters as today.

**Admission.** An operation admitted under generation *g*, with the fence re-armed to *g+1* and open
before its next request, ends in `GaveUp{FenceLost}` without sending — on a second attempt of one
verb, on the *next verb* of the same handle (the `ensureBlobPresent` shape: `head`, `read`, `publish`),
and on a handle `resume`d from a recorded generation (the wedge shape); a fresh `admit()` after the
re-arm passes. A liveness predicate that turns false between two attempts ends the operation the same
way; `op.admitted()` reports false at a verdict point without a request. `admit` with `needed_ms`
larger than the mount's remaining `deadline − margin` returns `NoBudget` and the call ends in
`GaveUp{Deadline, Lease}`. `orThrow()` on `FenceLost` throws the same transient-unavailable exception
`checkFenceOrThrow` throws today.

**`readModifyWrite` under contention.** Two threads incrementing one counter through it on
`InMemoryBackend`: the total is the sum, every clean conflict after the first of a run, except the
last decision's, is followed by a sleep, and a key in perpetual conflict ends in `GaveUp{Attempts}` — the bound `PoolMeta` lacks today. `readModifyWriteOnPresence`
issues `HEAD`s and no `GET`, and its observations are `Meta`, never `Object`. A decide that declines
returns `Declined`, and `orThrow()` returns `nullopt` on it; a decide that throws propagates its
exception unchanged with no reissue. The heartbeat under `once` issues exactly one write per pulse,
conflict or not. `removeCurrent` on a key replaced between its `HEAD` and its `DELETE` re-heads and
removes the new incarnation, never the old. `forEachListedKey` over more pages than one policy's
window could serve completes the walk.

**Identity.** Key binding: `head("a")` applied to `replace("b", …)` throws before any request. Minting
refuses empty, `*`, a comma list, `00123`, `0`, and a generation still quoted after the strip.
Persisted compare: a matching row removes; a stale, garbage or foreign-dialect row does not, the round
completes, `CasInspect` renders both. The write anomaly: a fake S3 client returning no ETag on
`PutObject` makes the probe refuse the pool by name, and a mounted pool settles the write by its resolve
read without throwing.

**Requests.** `read`, `stream`, the Native `probeSentinel` issue zero `getObjectMetadata` calls; `head`
one. `read` never mixes — a scripted `GetObject` on the fake S3 client serving one body then failing
then serving another with a different ETag makes `readSmallObjectAndGetObjectMetadata` throw. On GCS a
marked `GET` returns the generation and `read` mints it. Under the single-attempt profile a throttled
`GetObject`, `HeadObject`, `ListObjectsV2` and `DeleteObject` each produce exactly one request at the
fake client; an `ExpiredToken` on a single-attempt `GET` is followed by one reissue on a refreshed
client. `read` refuses a body above the bound. A writable open over a storage without the overloads refuses
`SingleAttempt` loudly; a read-only open over it runs under `Default` and succeeds.

**Existing gates.** The CA-s3 lane, the `CAS*` gtest gate and the upstream slice's own tests green at
every step; `Cas::Probe` passes on every supported writable store.

## Acceptance {#acceptance}

1. Step 1 lands first with its isolated tests.
2. The upstream slice lands as one commit, `IO/`, `ObjectStorages/S3/` and the three `IObjectStorage`
   overloads only, no CAS identifier.
3. After step 3: `Range`, `ObjectMeta` and `GetStreamResult::token` no longer exist. After step 5: the four `static_assert`s hold; `get`, `getStream`, `putIfAbsent`, `putOverwrite`,
   `casPut`, `deleteExact`, `publishBlob`, `Token`, `mintingTypeMatches`,
   `Pool::backend()`, the old controller and its five entry points, the fallback `HEAD` no longer
   exist; no transport method of `Backend` is callable without a `TransportAccess`, and `CasRequests` is
   the only friend that can make one; every verb names a policy and belongs to an operation; no test calls a transport method; no production
   `check_fence_or_throw(admitted)` remains outside the staging write buffer.
4. The throttling gate is green with a reissue observed on every touched key, the probe included; the
   audit's twenty-three sites are all under operations.
5. `untilLeaseSafe` starts no request past `lease_deadline − margin`; one request under `standard` that keeps
   meeting transient faults gives up only when its window ends; the jitter test is red without jitter; `readModifyWrite` loses no increment under
   contention and bounds a hot key; the admission tests pass on every verb and on `resume`d handles.
6. `GaveUp::sent_any` and `Refused` drive the ref lane's three arms; the `Observation` tri-state
   drives the renewer's `Vanished`-versus-retry-later verdict; an `Object` in an observation comes only
   from a read, never from a write's response; the two mount renewal counters keep their inputs.
7. Every control-plane request is one physical attempt (a `list` verb may be several
   `ListObjectsV2` pages, prefetched off-thread) and credential rotation recovers within
   one engine reissue on every verb whose policy may reissue; no needless `HEAD` and no needless `GET`; `read` throws on drift and on the bound; no
   string becomes an `Etag` anywhere; `remove` never reports `Mismatch` for any reason other
   than the store's own; `attempt_timeout_ms` and `lease_safety_margin_ms` are parsed disk settings.
8. Existing lanes and gates green at every step.

## Companion change: the `Keeper` name {#companion-keeper-rename}

`MountLeaseRenewer`, `installRenewer`, `startRenewer`, `admitRenewerCall`, `MountLeaseRenewerState`,
`renewer_state` and `mount_renewer` read as calls into ClickHouse Keeper. They are not: the object renews
a mount lease. The collision is real and not the comment's fault — CAS lives inside
`ReplicatedMergeTree`, whose commit path goes through ClickHouse Keeper, so `CasRequestControl.h`
must name the real Keeper when it rules out a `Coordination::Exception` collision. The name is
`MountLeaseRenewer`; mechanical, its own commit.

## Out of scope {#out-of-scope}

**Azure**, when it becomes a writable CAS store: the same slice shape for its read buffer, its
override and its three overloads.

**Pre-existing, filed:** `resolved_by_get` under lockstep clones; the read-then-freeze append's
duplicate on a post-commit exception. (`PoolMeta::admitOrValidate`'s unbounded loop is closed by this
design, not filed.)

**The remount driver's ownership capability**, which the reclaim design needs and this contract does
not touch.

## What earlier revisions got wrong {#what-earlier-revisions-got-wrong}

**Revisions 1 and 2** kept `Token` in the API and locked it; each review found a leak the previous lock
had not closed, because a value callers hold must be defended everywhere it is held. **Revision 3**
removed the token from callers' hands but not from the program. **Revision 4** fixed those and was
found implementable with corrections, and is the identity half of this document in substance.
**Revision 5** added the retry half with private virtuals that bind no public override, a
two-outcome write result, an attempts ceiling that bound before the deadline, an upstream claim the
slice could not keep, and a migration step across a forbidden conversion. **Revision 6** replaced the
mechanisms — a key, strings on the transport side, a three-outcome result, a deadline-only policy —
and still had a keyless `publish`, two optionals where the renewer needs a tri-state, a `once` that
contradicted `slotOccupy`, a read pin that broke credential rotation, a heartbeat rule under which a
new leader could never pulse, a fence that could only throw, and a reservation with no carrier.
**Revision 7** supplied those and lacked `Refused` and an admitted generation that belonged to the
operation. **Revision 8** supplied those two and was found to have described admission as a single
per-plane fact when five sites conjoin it with runtime liveness, to have promised a bound on the
SDK-retried lane that no configuration provided and no arithmetic could reserve, and — across three
rounds — to have accumulated a "today" column and a census that each review found wrong in places
and that no part of the design depended on. Revision 9 made admission a fence per plane plus one
liveness predicate per operation checked at three points, widened the slice by three overloads so
every control-plane request is single-attempt, and deleted the description the migration will re-read
from the code. **Revision 9** still claimed the reservation over-estimates when Poco's timeouts are
per socket operation and a trickling peer is unbounded; promised credential rotation on verbs whose
slice bodies had no refresh; admitted the farewell under the mount fence that a terminal renewal
trips; left the two hand-written loops with no shared bound; carried a `Cancelled` nothing produced;
and deleted `Token` without naming the persisted pair's new type. Revision 10 stated the lease
guarantee on the start side, admitted the farewell against an open fence, gave the hand-written loops
one `Retry` and the engine's sleep, dropped `Cancelled`, named `PersistedEtag`, and let a list
walk stop. **Revision 10** still had an expired credential on both sides of the classification
(today's shared access-denied helper names it, so the write path treats it as definite), stated
"every conflict is resolved" only for `once` while the renewer's `Vanished` needs it everywhere,
placed the refresh in `writeObject` and `iterate`, which issue no request, and had legacy forwarders
call keyed virtuals with no way to make a key. Revision 11 made the resolve an engine invariant, narrowed the whitelist into a CAS-local predicate,
put the refresh where each request is issued, and gave the migration window a friendship the lock
deletes. **Revision 11** stated the invariant without reserving the resolve read, so at the lease edge
it contradicted "zero requests after the boundary", and drew the carve-out as two names while the
refresh predicate fires on four codes. Revision 12 reserves two attempt timeouts for a write and
defines the carve-out as the refresh predicate's complement; with that, six review rounds have found
nothing left in the contract, and the residue — a table of who refreshes which verb, a resolve read
that feeds the next decide, a deleted copy constructor — is the kind the implementation plan carries.
