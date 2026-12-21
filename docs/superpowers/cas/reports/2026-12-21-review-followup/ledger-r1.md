# Ledger of review findings, revision 1 of the follow-up design

Spec: `docs/superpowers/specs/2026-12-21-cas-review-findings-followup-design.md` (rewritten in place, 800 lines).
Sources: `REPORT_opus.md` (ids `O-`), `REPORT_codex_final.md` (ids `X-`). Code facts checked at `87a4515908ab`.
"Where" names a section of the revised spec. `OD-n` = open decision n of the spec. Dispositions: accepted,
accepted in part, rejected, owner decision, already true.

## Review 1 (Opus): numbered findings

| Id | Severity | Claim | Disposition | Where | Note or reason |
|---|---|---|---|---|---|
| O-1 | major | A third store-layer throw site exists on the read path (`GCSConditionalDialect.cpp:246`); convert at `readLoop` instead of naming sites | accepted in part | A1 mechanism 1 | Conversion at the read boundary taken. Not in generic `readLoop`: remove and publish verbs share it (`CasRequests.cpp:813`, `:869`, `:961`, `:1244`) and publish-side codes must stay. It sits in the four read verbs and in the body refill |
| O-2 | major | A branch only in `classifyReadFault` changes write settlement, `isLocalFault` users and the forced ERROR line | accepted | A1 mechanism 1; table "classification users" | New code is in `isDeterministicLocalFailure` (ruling 3) |
| O-3 | major | Step 4 changes about 14 enums; breaks relink, `CasManifestReader`, pins | accepted | A1 mechanism 4; table "every decoder of a blob hash algorithm"; OD-4 | Narrowed to the algorithm word and byte (ruling 4). The sub-claim about `HoldReason` in `gc/state` is moot after the narrowing |
| O-4 | major | Cause table is not closed: five `fail` exits of `walkRefChain`, structure errors, manifest naming another ref, missing "stable because" column | accepted | A1 tables 1-5, column "Retry" | Each row re-read at the base commit |
| O-5 | major | "Last flush for a shard with rows and no edge" is the wrong condition: an early-flushed shard ends with an empty bucket | accepted | A2 mechanism 4; test "Early-flushed shard" | `flush_shard` early return at `CasGc.cpp:7300-7301` confirmed |
| O-6 | minor | Rows of every shard are held for the whole rebuild | accepted | A2 mechanism 2 | Read per shard just before its last flush; cost stated |
| O-7 | minor | A2 failure table depends on A1 step 1; the injected error must be the store-layer one; an absent run should fail with "state moved" | accepted in part | A2 "Order", failure table, tests | Absent run fails only when `gc/state` moved; otherwise it is refused. Opus's premise "absent only after a newer commit" leaves out a lost run, which is what the command repairs |
| O-8 | minor | Unlisted decisions of A2: `FORCE` keeps rows; a `candidate` without a manifest becomes deletable; time to delete; sweep cursors | accepted | A2 Decision, Safety argument, "Time to delete", "Not fixed"; OD-5 | |
| O-9 | result | The A2 safety claim is not refuted in 12 scenarios; it rests on the exactness of the rebuilt edge runs | accepted | A2 "Gate before the code" | The adversarial review stays, with edge-run exactness in scope |
| O-10 | minor | "The plan must show" the `start` / `requestStop` property can be stated now | accepted | A3 "Why the early signal is safe" | |
| O-11 | minor | Row "second REBUILD" already works at the base; two tests hang instead of failing; FSCK needs a parking point; FORGET has no final `gc_stopped_since` | accepted | A3 table, Tests | FORGET row removed with the reorder |
| O-12 | minor | Side effects of the early signal for the docs; FORGET change not asked for | accepted | A3 "Visible side effects"; C7 | |
| O-13 | minor | A4 table misses FORGET, the double `requestStop`, the loop exits with the request set, the running-rebuild row, the `cas_gc` column docs | accepted | A4 table, Docs | |
| O-14 | major | B2 covers 8 rules of about 17 and adds a second scoping convention; `absent` cannot take `by (job)` | accepted | B2 | Documented convention kept (ruling 9); 17 pool-wide rules listed; OD-8 |
| O-15 | major | B3 expression fires for read-only, GC-disabled and non-live disks; a rule of the same name exists | accepted | B3 state table, tests | Built on the existing rule (ruling 9) |
| O-16 | minor | B5 needs a decision, not a fixture: the counter has no disk label | accepted | B5; OD-10 | |
| O-17 | minor | The B1 test must say how a dashboard query becomes runnable; the lint needs the source of its column list | accepted | "Tests for series B" | Substitution list, exactly-once check, column list from `system.columns` |
| O-18 | minor | Sibling list names 2 of about 25 sites that test `== CORRUPTED_DATA` | accepted | A1 table "sites that test ..." and the decode-only list | Try-context read for every site |
| O-19 | major | C2 reverses a behaviour that a test and a docstring pin | accepted | C2 | Dropped (ruling 10) |
| O-20 | minor | PR 3122 item 1b has no spec item; add a sentence naming `S3HeadObjectMicroseconds` | already true | "Review comments with no product work" | The reviews disagree: Opus asks for a sentence, codex says `debugging.md` has it. Code read: `debugging.md:278-279`, `:299` hold both facts. Picked codex |
| O-21 | minor | C8 changes one of four texts and does not say what the paragraph tells the operator | accepted | C8 | `CasPool.cpp:989` is `:993` at the base |
| O-22 | major | Three "Closes" lines claim more than the series deliver | accepted | Backlog table | Ruling 11 |
| O-N1 | nit | Stale citations; `FACTS.md` was read at another commit | accepted | whole spec; "Fact base" | Every citation checked to exist at the base commit by script |
| O-N2 | nit | `TOO_DEEP_RECURSION` has two sources | accepted | A1 table 3, note under it | |
| O-N3 | nit | Goal 5 is wider than B2 delivers | accepted | Goals | |

## Review 1 (Opus): sections 2, 4, 5

| Id | Severity | Claim | Disposition | Where | Note or reason |
|---|---|---|---|---|---|
| O-2a | fact | "Three more exits reach the fallback" is undercounted | accepted | A1 tables 2-3 | |
| O-2b | fact | `garbage-collection.md:1468` is the table header; the rows are `:1470-1473` | accepted | C7 | |
| O-4a | consistency | A2 failure table against the order of A1 | accepted | A2 "Order" | |
| O-4b | consistency | Anti-goal "no new fallback" against the refused run | accepted | Anti-goals; A2 failure handling | Stated as the one kept fallback, narrowed |
| O-4c | consistency | Anti-goal "sibling sites" against A1 and B2 | accepted | A1 impact tables; B2 rule list | |
| O-4d | consistency | Non-goal "fold's held namespace" against step 4: the hold reason text changes | rejected | — | Moot: step 4 no longer touches an enum of a ref log record (`BlobRefFields::build` has two callers, part manifest and GC outcomes) |
| O-4e | consistency | Goal 1 against the "absent" rows | accepted | Goals; A1 column "Retry", value `store` | |
| O-4f | consistency | A3 table against the code | accepted | A3 table | |
| O-4g | consistency | "C7 depends on A" holds for C7 only | accepted | Approaches; OD-12 | |
| O-4h | consistency | Only A2 has a size | accepted in part | A1 and A2 "Size" | A3 and A4 have no estimate: both are small and their tables bound them |
| O-5a | scope | One PR is acceptable with the cuts; otherwise split A2 | accepted | A2 "Gate before the code"; OD-12 | The reviews disagree (codex: four PRs). Picked Opus: the owner's policy bundles related stories in one PR and ruling 10 keeps C4 as a commit here. The choice stays with the owner |
| O-5b | scope | No publish-side site moves, with three reasons | accepted | A1 mechanism 1 | Codex adds a fourth site in a gtest backend; all four keep their code |
| O-5c | scope | FORGET reorder only if stated | accepted | A3 "Not in this change" | Removed |

## Review 1 (Opus): tests that pass anyway (section 6)

| Id | Severity | Claim | Disposition | Where | Note or reason |
|---|---|---|---|---|---|
| O-6.1 | test | fsck test passes with a generic S3 error | accepted | A1 new tests | Injection named: an answer refused by `mint` |
| O-6.2 | test | "One case per read kind" names no kinds | accepted | A1 new tests, row 1 | Cursor record, epoch head, record after the cursor |
| O-6.3 | test | "Bad bytes at the cursor" is a pin | accepted | A1 new tests | Marked |
| O-6.4 | test | "`pending` and `standing` carried" passes today through the intent sweep | accepted | A2 tests | Asserts the row and the count |
| O-6.5 | test | "A store error fails the rebuild" passes with a generic error | accepted | A2 tests | |
| O-6.6 | test | "Four shards" passes with the wrong flush condition | accepted | A2 tests, "Early-flushed shard" | |
| O-6.7 | test | Four A2 tests are pins | accepted | A2 tests | Marked |
| O-6.8 | test | A3 "second REBUILD" passes at the base | accepted | A3 tests | Kept as a pin |
| O-6.9 | test | A3 START and FSCK rows hang at the base | accepted | A3 tests | Deadline, release in every outcome |
| O-6.10 | test | B3 "two disks" passes for the wrong expression | accepted | "Tests for series B" | Read-only, not-live and follower rows |
| O-6.11 | test | B2 "two pools" does not reach the other rules | accepted | "Tests for series B" | One case per pool-wide rule |
| O-6.12 | test | A4 stateless test checks the schema only | accepted | A4 tests | Called a schema pin |
| O-6.13 | test | C1 has an unstated branch: the flag may not survive the clone | owner decision | OD-13 | |

## Review 1 (Opus): open and silent decisions (section 7)

| Id | Severity | Claim | Disposition | Where | Note or reason |
|---|---|---|---|---|---|
| O-7.1 | decision | Code or subclass; recommend the code; say its retry class | owner decision | OD-3; A1 mechanism 1 | Retry class: deterministic local failure |
| O-7.2 | decision | A2 store error fails the rebuild | accepted | A2 failure table; OD-5 | |
| O-7.3 | decision | `job` as the pool label conflicts with the documented convention | owner decision | OD-8 | |
| O-7.4 | silent | Step 4 covers every enum; relink byte fetch | owner decision | OD-4 | Enum scope decided by ruling 4 |
| O-7.5 | silent | Store-layer class by enumerated sites or by conversion | accepted | A1 mechanism 1 | Conversion (ruling 3); not left to the owner |
| O-7.6 | silent | `REBUILD FORCE` trusts the adopted rows | owner decision | OD-5 | |
| O-7.7 | silent | A refused run drops its rows: a new fallback | owner decision | OD-1 | |
| O-7.8 | silent | FORGET gets the early signal | owner decision | OD-7 | Spec proposes not to reorder |
| O-7.9 | silent | Two new public columns | owner decision | OD-6 | |
| O-7.10 | silent | B3 answers the review with a tile and a rule; severity, colour, a second rule of the same name | owner decision | OD-9 | Spec now changes panel 44 and the existing rule |
| O-7.11 | silent | C2 relaxes a control the owner asked to watch | accepted | C2 | Dropped |
| O-7.12 | silent | Closing CAS-637, CAS-636, CAS-649, CAS-506 with open items | owner decision | OD-14, OD-11 | |
| O-7.13 | silent | What happens if the C1 test is red | owner decision | OD-13 | |

## Review 2 (codex): numbered findings

| Id | Severity | Claim | Disposition | Where | Note or reason |
|---|---|---|---|---|---|
| X-1 | blocker | The kept chain end commits on insufficient evidence; define a planned rebuild that fails and a separate repair mode | owner decision | OD-1; A1 Decision | Not decided here (ruling 5). Two options with cost and a recommendation |
| X-1a | blocker, part | "A retry reads the same bytes" is false for a held life, a missing manifest, a moved checkpoint, an end mismatch | accepted | A1 column "Retry"; table 4 | Held life: `yes`; absences and disagreeing reads: `store`; a moved checkpoint already fails |
| X-1b | blocker, part | `FORCE` does not separate statistics initialization from abandoning history | owner decision | OD-1, OD-5 | |
| X-2 | major | Corrected census of 21 causes; separate tables; mark unreachable branches | accepted | A1 tables 1-5 | Checked row by row. The cite `CasGc.cpp:2727-2738` for the checkpoint decode was not re-read; the spec cites `:7361-7364` |
| X-2a | major, part | An absent removed precommit is skipped and a test pins it | accepted | A1 table 5 | |
| X-2b | major, part | State the success paths | accepted | A1 table 2, rows 1-2 | |
| X-3 | major | Error codes are used as proof of origin; require attribution at the read and decode boundary, also for the adopted-run stream | accepted | A1 mechanism 1 (refill conversion); A2 failure table | |
| X-3a | major, part | Unknown algorithm byte of a run is not covered by the word change | accepted | A1 mechanism 4 (`algoFromByte`) | |
| X-3b | major, part | A stream that ends early needs a policy before the rows are discarded | accepted | A2 failure table, second read | |
| X-3c | major, part | Three malformed code families; `reportingRefusal` takes only `CORRUPTED_DATA` | accepted | A2 failure table, row "Another malformed-record code" | |
| X-3d | major, part | Statistics steps and discarded read-ahead reads are outside the guarantee | accepted | Goals | Ruling 12 |
| X-3e | major, part | Unsupported header or mandatory key must propagate through every rebuild path | accepted | A1 tables: every "newer format" row fails the round | `CasFormat.cpp:107-111`, `CasTextFormat.cpp:338` not re-read |
| X-4 | major | A branch in `classifyReadFault` alone changes nine callers; pinned tests; decide the publish sites; justify the shared file | accepted | A1 mechanism 1; both impact tables; "Tests that pin"; OD-3 | |
| X-4a | major, part | Add code-pinning, retry-count, write-settlement, recovery, fsck and logging tests | accepted in part | A1 new tests | No test for the lost forced ERROR line: it is stated as a change, and a log-level test of shared `Exception.cpp` behaviour is out of proportion |
| X-5 | major | Every unknown word as `UNKNOWN_FORMAT_VERSION` is broader than the defect; consumer table; remove the frequency claim | accepted | A1 mechanism 4 and its table | Frequency claim removed |
| X-5a | major, part | A manifest decode exception leaves the fold; "the fold holds on both codes" is too broad | accepted | A1 step-4 table, row "Regular fold" | From `CasGc.cpp:4483-4496`; the scope above `:4478` was not re-read |
| X-5b | major, part | Seven test sites pin the old code | accepted in part | A1 "Tests that pin" | Under ruling 4 only `gtest_cas_wire_vocab.cpp:82` and `gtest_cas_part_manifest_format.cpp:682-690` pin the algorithm. `:136` there is the placement word; the others are other enums. `gtest_cas_wire_vocab.cpp:328` not re-read |
| X-6 | blocker | A carried `candidate`, a writer that reuses the body, a manifest lost and restored, a skipped retired-build precommit: the body is deleted | already true | A2 "Residual exposure"; OD-2 | The sequence exists today in a pool that never rebuilds (evidence below). Not a blocker for A2 |
| X-6a | blocker, part | Add a regression test that restores the manifest and checks part readability | rejected | — | It would pin a data-loss outcome owned by CAS-648 and CAS-634; it belongs to those tasks |
| X-7 | major | The state table is stronger than the code; input invariants; `candidate` means no confirmed intent; rows also come from orphan-intent adoption; zero marker; untouched zero; `standing` bytes | accepted | A2 "Row states", "What a later regular round does", "Input invariants", mechanism 6 | `CasBlobIntents.cpp:16-48`, `CasBlobInDegree.cpp:848-881`, `CasGc.cpp:1870-1890` taken from the review, not re-read |
| X-8 | major | A diagnostic reader is reused to authorize a durable replacement; no stop callback; whole shard with zero markers | accepted | A2 mechanism 2-3 | `AdoptedRunReader` with the stop callback, as fsck uses it at `CasFsck.cpp:854-856` |
| X-8a | major, part | A planned rebuild should refuse to discard an unreadable adopted shard by default | owner decision | OD-1 | Ruling 5 |
| X-9 | major | Impossible or weak assertions: `gc/state` token, "no create and no delete", the `head`-only backend, the commit boundary, the `CAS*` filter | accepted | A1 "Unchanged state"; A2 tests and failure table; Gates | Suite names checked: all touched suites start with `CAS` |
| X-10 | major | The early signal can be consumed by a waiting START; keep the second signal; "returns last" is not a valid ordering; tests | accepted in part | A3 Decision, "Between the signals", Tests | Rejected part: a test of `shutdown` between the snapshot and the signal needs a test-only hook in product code; it is argued instead. Requests admitted between the signals are described, not prevented: a stop-pending marker changes START |
| X-11 | major | The `forgetDisk` reorder needs its own justification | accepted | A3 "Not in this change" | Removed; reason and workaround stated |
| X-12 | major | A4 misses `NotLeader`, conflates queued and running, double `mark_loop_exited`, unreachable `start` failure, `Queued` status contract | accepted | A4 Decision and table | `Queued` kept |
| X-13 | major | Monitoring guarantee broader than the fixes: panel 48, panels 26 and 27, age from another tuple, PromQL semantics of `max by (job)`, `absent`, native siblings, PR 3133 already fixed in dashboards | accepted | B1, B2, Goals, dispositions table | Panel 48 confirmed from its query. With the kept convention no join on `job` exists, so the matching question does not arise |
| X-14 | major | B3 overlaps an existing alert; the tile leaves panel 44 green; 14 GC panels; panel 24; lagging follower | accepted | B3 | Counts by script: 14 GC, 11 overview |
| X-15 | major | B5 is a stated choice; SQL sibling panel 44 | accepted | B5; OD-10 | |
| X-16 | major | C2 removes a test guarantee without evidence of a flake | accepted | C2 | Dropped |
| X-17 | minor | Docs census: README `:168`, `:180`; alert annotations; `debugging.md:548-549`, `:757-766`; label pair `:3884` / `:3932`; `gtest_cas_gc_fold.cpp:491`; `CasPool.cpp:993`, `CasServerRoot.cpp:684`, `:691`; removed against added precommit; leadership guidance; `ReplayOwners` keys | accepted | A2 Docs; A4 Docs; C6; C8 | `leader_server_root_id` is not used: the column was not checked; `gc_id` against `leader_gc_id` is in `cas_gc.md:34`, `:37` |
| X-18a | minor | The reclamation goal conflicts with the kept exceptions | accepted | Goals | |
| X-18b | minor | "No new panels" conflicts with the B3 tile | accepted | B3; Non-goals | No tile |
| X-18c | minor | "Every discarded request is logged" conflicts with a process death | accepted | Goals; A4 last row | |
| X-18d | minor | Ten production callers of `isMalformedStoredRecordError`, not eleven others | accepted | A1, paragraph "other 9 production callers" | Grep confirmed |
| X-18e | minor | Older fact file has moved lines (`:541`, not `:531`) | accepted | whole spec | |
| X-18f | minor | Closing CAS-637 with open items | accepted | Backlog | |
| X-18g | minor | PR 3144 does not reverse the CAS-506 decision | accepted | Backlog; OD-11 | Task read: owner decision of 2026-11-19 |
| X-18h | minor | No dashboard lint exists; the gate needs a name and a place | accepted | "Tests for series B"; Gates | The checks live in one new stateless test; `promtool` runs by hand |
| X-18i | minor | Retro rules of Q6 and Q7 applied | accepted | — | Information |

## Review 2 (codex): coverage table, adversarial review, testability, scope, decisions

| Id | Severity | Claim | Disposition | Where | Note or reason |
|---|---|---|---|---|---|
| X-C1 | coverage | PR 3122 question on regression PR 188 missed | accepted | dispositions table | Merge state of PR 188 not checked |
| X-C2 | coverage | PR 3165 item 2 missed | accepted | dispositions table | |
| X-C3 | coverage | PR 3174 item 2 missed | accepted | dispositions table | |
| X-C4 | coverage | C4 in this PR disregards the requested separate PR | rejected | C4 | Ruling 10: C4 stays, as its own commit |
| X-C5 | coverage | "Closes all open comments" is premature | accepted | first paragraph | |
| X-C6 | coverage | A5 needs the exact synchronization point and release discipline | accepted | A5 | Proxy wiring of that cluster not checked; failpoint named as the other way |
| X-C7 | coverage | PR 3166 item 1: the tile does not correct the reviewed panel | accepted | B3 | Same as X-14 |
| X-A1 | adversarial | 13 sequences examined; no additional deletion on a conforming store | accepted | A2 Safety argument | Recorded as the scope of the claim |
| X-A2 | adversarial | Six invariants to keep | accepted | A2 Safety argument, list | |
| X-A3 | adversarial | A row-only shard needs a forced final flush; rows supplied once per shard | accepted | A2 mechanism 4; invariant 5 | |
| X-A4 | adversarial | A life rebuilt at its chain end is safe only if the replayed owner state is authoritative | accepted | A2 "Gate before the code" | In scope of the adversarial review; not established here |
| X-T1 | test | A1: an injection during the initial recovery passes without the fix; the same-epoch test passes | accepted | A1 new tests | Injection per read of the walk |
| X-T2 | test | A1: a backend that throws `CORRUPTED_DATA` does not exercise the new code; no moved-base test | accepted in part | A1 new tests | Both injections are kept: the backend-thrown code exercises the conversion, which is the mechanism. Moved-base test added |
| X-T3 | test | A2: assert the row first; most listed tests are safe today | accepted | A2 tests, column "At the base" | |
| X-T4 | test | A2 random test may never reach the state; `may_stay` | accepted | A2 tests | |
| X-T5 | test | A2 determinism needs carried rows and a final empty bucket | accepted | A2 tests | |
| X-T6 | test | A3: assert the signal before releasing the parked operation | accepted | A3 tests | |
| X-T7 | test | A4: count and reason of each warning; `start` failure needs a reachable harness | accepted | A4 tests, table | |
| X-T8 | test | A5: deterministic pause; the move has no functional test | accepted | A5 | |
| X-T9 | test | B1: two disks, old complete and new incomplete, a disk without statistics; panel 48 | accepted | "Tests for series B" | |
| X-T10 | test | B2: two jobs, several hosts per job, overlapping instance labels | accepted in part | "Tests for series B" | Three-pool case per rule; hosts and labels of the fixture are left to the builder |
| X-T11 | test | B3: panel 44 itself; no leader, GC disabled, stale follower | accepted | "Tests for series B" | |
| X-T12 | test | B4: JSON check over every SQL timeseries target | accepted | "Tests for series B" | |
| X-T13 | test | B5: two disks, subset selection, SQL sibling | accepted | "Tests for series B" | |
| X-T14 | test | C1: assert that each profile runs its path | accepted | C1 | |
| X-T15 | test | C2: correlated retry and negative controls, if kept | accepted | C2 | Condition written for a later change |
| X-T16 | test | C3: also show independence from the record content | accepted in part | C3 | Pattern changed; no extra test: the new pattern does not occur in the record |
| X-T17 | test | C4: operation still in progress at the pause; guaranteed cleanup; cut cases | accepted | C4 | |
| X-T18 | test | C5: known-result assertions for the new queries | rejected | C5 | Runbook queries are covered as every other query of the page; a result fixture per docs query is outside this change |
| X-T19 | test | C6-C8: targeted checks, not general gates | accepted in part | C6; A4 tests | Label pair and schema pin covered; prose is not testable |
| X-T20 | test | Apply the fixture rule to every dashboard query with per-disk generation selection, also the fixed ones | accepted in part | "Tests for series B" | Extraction from the delivered JSON is the rule; the tested set is the panels this change edits. The other fixed Prometheus panels are not rendered: no harness for them exists yet |
| X-S1 | scope | Split into four pull requests | rejected | OD-12 | The reviews disagree; see O-5a. Listed as an owner decision |
| X-S2 | scope | Target the integration branch directly; wait for PR 3167 | accepted | first paragraph | |
| X-S3 | scope | Smallest alternative for item 2: a warning and a count | rejected | A2 "Considered and not taken" | Ruling 1 |
| X-D1 | decision | Shared code or a CAS-local distinction | owner decision | OD-3 | |
| X-D2 | decision | Store failure on an adopted run fails before adoption | accepted | A2 failure table | |
| X-D3 | decision | Native Prometheus pool identity | owner decision | OD-8 | |
| X-D4 | decision | Planned rebuild or repair | owner decision | OD-1 | |
| X-D5 | decision | Lost or restored manifest after promotion | owner decision | OD-2 | |
| X-D6 | decision | Scope of the unknown-enum change | accepted | A1 mechanism 4 | Ruling 4 |
| X-D7 | decision | FORGET early cancellation | owner decision | OD-7 | |
| X-D8 | decision | Keep `Queued` or add a status | accepted | A4 Decision; OD-6 | Kept |
| X-D9 | decision | Missing-statistics alert policy | owner decision | OD-9 | |
| X-D10 | decision | Estimates without a disk-labelled counter | owner decision | OD-10 | |
| X-D11 | decision | Reconfirm CAS-506 | owner decision | OD-11 | |
| X-D12 | decision | Listed-only seals and sweep cursors: state them | accepted | A2 state table, "Not fixed"; OD-5 | |
| X-D13 | decision | PR boundaries and PR 3167 | owner decision | OD-12 | |

Rows of the two coverage tables that repeat a numbered finding have no row of their own; the finding's row covers
them. Opus section 8 and codex section 8 ("not checked") are answered in "Not verified" below.

## Counts

151 rows: 64 from the Opus review, 87 from the codex review.

| Disposition | Rows |
|---|---|
| accepted | 109 |
| accepted in part | 11 |
| rejected | 6 |
| owner decision | 23 |
| already true | 2 |

Rejected: O-4d (moot after ruling 4), X-6a (test belongs to CAS-648 and CAS-634), X-C4 and X-S3 (rulings 10 and
1), X-T18 (result fixtures for docs queries), X-S1 (split into four PRs; also an owner decision, OD-12).

Where the reviews disagree, and the pick:
- PR 3122 item 1b: Opus asks for a new sentence, codex says the page has it. Picked codex; `debugging.md:278-279`
  and `:299` hold both facts.
- Pull request structure: Opus accepts one PR with a conditional split of A2, codex wants four. Picked Opus; the
  choice is OD-12.
- Absent adopted run: Opus wants a failure, codex wants a refusal only in a repair mode. Spec: fail when `gc/state`
  moved, refuse otherwise; the refusal itself is under OD-1.
- Tests of A1: Opus proposes a backend that throws `CORRUPTED_DATA`, codex says that does not exercise the new
  code. Spec keeps both injections: the answer refused by `mint` and the backend-thrown code.
- Chain end: Opus calls the A1 decision right, codex calls it a blocker. Spec: retry-curable causes fail; durable
  ones keep the chain end; planned against repair is OD-1.

## Ruling 2: does the sequence of codex finding 6 exist today without a rebuild

**Yes.** A2 keeps the exposure that regular rounds already have and adds none. It is not a blocker for A2.

Evidence at `87a4515908ab` (`CA/` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`):

| Step of the sequence | Code | Needs a rebuild |
|---|---|---|
| A `candidate` row at an untouched zero is carried by a regular fold, or becomes `pending` when the create budget allows | `CA/Gc/CasIntentRules.cpp:155-159` | no |
| A writer makes its precommit durable, then finds the body by `HEAD`, reads the intent, finds none, reuses the body | `CA/Pool/CasPartWriteTxn.cpp:373-377`, `:508-529` | no |
| The fold meets a `+1` precommit whose body is absent and whose build is under the durable floor: skipped, no edge, no hold | `CA/Gc/CasGc.cpp:4497-4521`; the comment there says "After a promote, the committed ref then names the lost body"; pinned by `CASGCFold.DeadPrecommitWithMissingBodyIsSkippedNotClampedForever`, `src/Disks/tests/gtest_cas_gc_fold.cpp:483` | no |
| The promote emits no edge | `CA/Pool/CasRefProtocol.cpp:805-808` (`OwnerTransitionShape::Promote`) | no |
| A `pending` row with the same token at an untouched zero decides the body delete | `CA/Gc/CasIntentRules.cpp:140-149` | no |
| A removed precommit with an absent body is skipped too | `CA/Gc/CasGc.cpp:4494-4495` | no |

- The rebuild appears only in step 1 of the reviewer's sequence, as the reason the row is still there. In a pool
  that never rebuilds the row is there anyway.
- Even with no `candidate` row at all, the edges of a skipped precommit are never counted. By inference, not
  traced end to end: a later removal of another owner of the same blob can then condemn and delete it. The gap is
  in the skip, not in the row.
- Against today's rebuild, A2 removes an accidental protection: today the rebuild drops the row, so that blob is
  leaked and cannot be deleted.
- The sequence needs a store that loses or hides an acknowledged manifest and returns it later. I did not find it
  on a store that keeps acknowledged objects readable.
- Spec: A2 "Residual exposure, not introduced by A2"; the safety claim is scoped to a conforming store; residual
  named with CAS-648 and CAS-634; OD-2.
- Not run: this is a code trace, not a reproduced test.

## Not verified

Code:
- Whether the GCS dialect exception (`src/IO/S3/GCSConditionalDialect.cpp:246`) reaches the CAS read lambda with its
  code intact through the S3 client. The spec makes it a test.
- Whether a body stream or a whole-object read can end early without an exception. The spec adds a second read for
  adopted runs and lets the plan replace it by a proof. Whole-object reads of ref log records are not covered.
- The scope enclosing the fold's manifest decode above `CasGc.cpp:4478` (claim "the exception leaves the fold").
- `CasGcScheduler.cpp:269` and the try-context of `CasGc.cpp:3062`, `:4046`: not needed after step 1, not read.
- Citations taken from the reviews without a re-read: `CasGc.cpp:1870-1890`, `:5166-5206`, `:4222`,
  `CasOrphanManifestSweep.cpp:322`, `CasBlobIntents.cpp:16-48`, `CasBlobInDegree.cpp:848-881`, `CasPool.cpp:1436`
  as the end of `forgetDisk`, `CasFormat.cpp:107-111`, `CasTextFormat.cpp:338`, `gtest_cas_wire_vocab.cpp:328`.
- Which GC series a disk without a scheduler exports (the B3 table says "absent" for the leader series).
- That removals of a life sent to its chain end are reclaimed later by the orphan manifest sweep when the manifest
  exists: from `FACTS.md`, not traced.
- The exactness of the rebuilt edge runs at their cursors, on which the A2 claim rests: left to the adversarial
  review.
- The size estimates of A1 and A2.

Monitoring and tests:
- The query of SQL overview panel 47 (`Unknown sums`): not read; the spec says "checked against the same table".
- Whether the stateless test job has `utils/cas-monitoring` in its tree, as it has `docs/`.
- Whether the cluster of `test_gc_rebuild_round_on_two_servers` has the S3 proxy of `test_cas_request_window`.
- How a scan of `runFsckNow` is parked in a gtest (the spec proposes a blocked `list` of the test backend).
- The 12 and 16 expected-annotation lines in the two `alerts/tests/*.test.yml` files were counted by grep, not
  read in context.
- No `promtool`, no Grafana, no test, no build was run.

Outside the code:
- Merge state of PR 3167 and of clickhouse-regression PR 188.
- Backlog tasks CAS-144, CAS-145, CAS-635, CAS-638, CAS-133, CAS-33.3 were not read; CAS-636, CAS-637, CAS-649,
  CAS-506, CAS-547, CAS-141, CAS-648, CAS-634 were read in part (description, criteria, decision lines).
- CAS-547 "stale" rests on `read_prior_seal` at `CasGc.cpp:7007-7027` only; other seal reads were not searched.
