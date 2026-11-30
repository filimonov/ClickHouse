---
id: CAS-591
title: >-
  `CREATE TABLE ... ON CLUSTER ... CLONE AS` creates an empty table and reports
  success
status: To Do
assignee: []
created_date: '2026-11-30 06:51'
labels: []
dependencies: []
priority: medium
ordinal: 696000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** `CREATE TABLE t ON CLUSTER c CLONE AS src` creates `t` with the schema of `src` and no data on every host, and reports success. User report 2026-11-30 (tables on a CAS disk and on a plain S3 disk alike).

**Example.** Source with 30 rows in 3 partitions; after the statement `count()` is 0 on both replicas; `system.replication_queue` is empty; the workers log a plain `CREATE TABLE` with columns and engine, without `CLONE AS`.

**Goal.** The clone copies the data on a cluster, or the statement is refused with a clear message.

**Details.**
- Not CAS and not this fork: the same code is in upstream master (`cf7ef0be053`); open upstream issue https://github.com/ClickHouse/ClickHouse/issues/119629. Reproduces with a plain local `MergeTree`.
- Mechanism: with the default `distributed_ddl_entry_format_version = 5` the create is normalized on the initiator; `getTablePropertiesAndNormalizeCreateQuery` moves the source name out of the AST (`std::swap(create.as_table, as_table_saved)`, `src/Interpreters/InterpreterCreateQuery.cpp:1099`); `executeQueryOnCluster(create)` (`:2109`) then formats the entry, and `ASTCreateQuery::formatImpl` prints `CLONE` only when `as_table` is not empty. Workers get a plain create; `fillTableIfNeeded` (`:3366`) never attaches; the initiator returned before it.
- A source whose ZooKeeper path has no `{uuid}` fails instead with `REPLICA_ALREADY_EXISTS`: the clone copies the source's expanded path.
- Entry format versions 1 and 2 send the text as written and the data arrives, but one host answers `TABLE_ALREADY_EXISTS`: not a workaround.
- Workaround: `CREATE TABLE t ON CLUSTER c AS src`, then `ALTER TABLE t ATTACH PARTITION ALL FROM src` on one replica (replicates, not doubled: 30 rows on both); for a non-replicated source run the `ALTER` on every host.
- Evidence and the test: `tmp/clone-as-on-cluster/REPORT.md` and `tmp/clone-as-on-cluster/test/` in the cas-pr1 worktree.
- Options: keep `CLONE AS src` in the dispatched entry and run the attach once per replicated table; or refuse `ON CLUSTER` with `CLONE AS` as the `Replicated` database path already does.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
