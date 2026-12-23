---
id: CAS-540
title: Study splitting the shared ref catalog by server
status: To Do
assignee: []
created_date: '2026-11-26 22:11'
updated_date: '2026-12-23 11:30'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'area:gc'
  - 'area:formats'
  - 'origin:review'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'needs:decision'
  - 'complexity:large'
  - 'risk:high'
milestone: m-9
dependencies: []
ordinal: 645000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Servers can conflict while changing unrelated namespaces in the shared catalog.

**Why.** A catalog update can exhaust 100 conflict decisions and report `NETWORK_ERROR`.

**Goal.** Measure contention and recommend whether to split the catalog.

**Details.**
- Decide whether to split `<pool_prefix>/cas/ref_catalog` into one catalog object per server root. This task is a study: it ends with a written recommendation, not code.

- Today every pool member rewrites the same object on each namespace transition (`Creating`, `Live`, `Removing`), and the GC leader rewrites it to drop rows. Rows belong to their server (the `creator` fence), but the object is shared, so members that change unrelated rows still get a 412 from each other. Inside one server `CasHotKeys` already serializes writers; the conflicts are only between servers.

- Why look at it:
- False sharing between members. A catalog update that keeps losing ends after `kCasMaxDecisions` (100) submissions with `NETWORK_ERROR` "did not converge". With N members writing continuously one submission loses about (N-1)/N of the time: about 0.003% non-convergence at N=10 and about 13% at N=50 in a one-winner-per-round model. Not measured.
- Each transition rewrites O(all namespaces in the pool) bytes.
- CAS-463 already shows contention on this object: a GC round aborts in the catalog erase while tables are created and dropped.

- What a per-root catalog costs:
- GC loses its atomic snapshot. One `GET` gives a consistent list of every namespace in the pool; N catalogs are read at N instants. The GC safety arguments and the TLA+ models rely on that snapshot.
- GC needs an authoritative list of roots. `LIST` is not trusted for destruction, so the list must come from the mount registry.
- The on-disk format is frozen since 26.6.4. A split is a format change: mixed-version pools and migration of existing pools.
- N `GET`s per GC round instead of one.

- Related: CAS-463, CAS-463.1, CAS-321.3, CAS-321.5, CAS-70.2, CAS-454, CAS-515. Catalog description: `docs/en/antalya/cas/architecture/namespaces.md#catalog`; key: `Layout::refCatalogKey`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Stand measurement: mass DDL (CREATE and DROP of many tables ON CLUSTER) on N replicas of one pool for N in {2, 10, 30}; report catalog conflicts per transition, submissions per update, non-converged updates, catalog object size and PUT latency
- [ ] #2 List every reader and writer of the catalog (untruncated grep) with what each needs: one row, one root's rows, or a pool-wide consistent snapshot
- [ ] #3 State how GC obtains the set of roots without trusting LIST, and what replaces the single-GET snapshot in each GC safety argument that uses it; name the TLA+ specs that change
- [ ] #4 State the format and migration plan: coexistence of old and new members in one pool, upgrade order, downgrade behavior
- [ ] #5 Written recommendation: adopt, reject, or adopt a cheaper step first (see the group-commit study), with the measured numbers
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-23, reasons to split and a first study of the races (read at `e7c452ad3d1f`, not modelled).

Reasons: less contention and no hot key; simpler removal of an old server; the layout matches how people think about servers in a pool. Related proposal: ref-log tails in the mount lease (CAS-661).

Loss of the atomic snapshot looks acceptable for the fold:
- Only the GC leader erases a `Removing` row (`drainCompletedRemoving`). It does so before the round's catalog read and after the terminal record is folded in the adopted state.
- So between two catalog reads rows with owners can appear but cannot vanish. The union of the catalogs covers every life that existed at the first read. Take the first read as the start of the round.
- A life created later gets a blob either from a source that the round covers, or after the deletion intent is visible.

The greater risk is an incomplete list of servers:
- `NamespaceJanitor` treats a life id as dead when the catalog does not name it, and the key `cas/ns/stream/<life_id>/` does not name the server. One missed catalog makes live tables look dead and their ref logs are deleted.
- `catalog_cut_proved_empty` would accept a pool with one missed server as empty.
- A server's catalog must not disappear before GC has folded all its rows. Only GC should remove it, as the last step.

Possible rules:
- A small registry of server roots. A server adds itself before it creates its catalog. GC reads the registry first, then the catalogs. `LIST` is not the source.
- The server root in the ref-log key of new tables, so that a cleanup mistake stays inside one server. Old keys stay where they are; the catalog row says which form a life uses.

The model must cover: registry, catalogs read one after another, `CREATE` and `DROP`, a copy between servers, a leader change, removal of a server, and the tails of CAS-661. Each rule gets a switch that turns it off and must then give a counterexample. `CaRefCatalogCore.tla` has one namespace name and one catalog, so it does not cover this.
<!-- SECTION:NOTES:END -->
