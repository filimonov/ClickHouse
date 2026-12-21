# Ledger, second revision of the review-findings follow-up spec

Sources: `REPORT_opus_r2.md` (rows `O-...`) and `REPORT_codex_r2.raw` (rows `X-...`).
Files: MAIN = `docs/superpowers/specs/2026-12-21-cas-review-findings-followup-design.md`,
A2 = `docs/superpowers/specs/2026-12-21-cas-rebuild-condemned-rows-design.md`,
EV = `docs/superpowers/specs/2026-12-21-cas-review-findings-followup-evidence.md`.
Code was read at `87a4515908ab` in `/home/mfilimonov/workspace/ClickHouse/cas-review-followups`.

## Findings

| Source | Severity | Claim | Disposition | Landed in | Reason when rejected or partial |
|---|---|---|---|---|---|
| O-F1 | minor | `stream` carries no token: two test injections cannot be built; A2 depends on the refill conversion, not on `mint` | accepted | MAIN A1 tests, row "Request layer"; A2 lead and tests, row "Backend `stream` throws" | |
| O-F2 | minor | fsck's "callback" is a per-open retry policy, not a stop check | accepted | A2 Mechanism 2 (stop bullet), test "Stop during the row read" | |
| O-F3 | minor | SQL panel 47 reuses panel 5 and already shows `unknown` | accepted | MAIN B3 "Not changed", B tests row "overview 5"; EV "panels left as they are" | The optional rename of the `NULL` text was not taken: no defect |
| O-F4 | minor | A4 table misses the loop exit before the round mutex | accepted | MAIN A4 table, row "loop exit", and the callers bullet | |
| O-F5 | minor | A1 tables miss `ordinary_successor` overflow and exits of `chooseRecoveryGrounding` | accepted | EV table 1 (rows 1-3), table 2 (row "Cursor without a representable successor") | |
| O-F6 | minor | Decision contradicts the held-life row | accepted | MAIN A1 Decision (held life sentence), class "State of the prior seal" | |
| O-F7 | minor | A store answer can repeat on every retry | accepted | MAIN A1 "Exceptions that matter", open decision 1 (b); EV note under table 2 | |
| O-F8 | minor | Write settlement read-back does see the new code | accepted | MAIN A1 step 1 "Writes are not converted", pins paragraph; EV "Users of the error classification" | |
| O-F9 | minor | A2 transition table is false in places | accepted | A2 "Rows": states, pointer to `decideIntentStep`, the body-delete gate, four other outcomes | |
| O-F10 | minor | Goals and Anti-goals misstate what A2 drops | accepted | MAIN Goals and Anti-goals (no row claim left); A2 Decision "Not carried", "Rows" last paragraph | |
| O-F11 | minor | A3 omits STOP during FORGET | accepted | MAIN A3 table, row "FORGET running"; EV "A3: why the early signal is safe" | |
| O-F12 | minor | The proxy branch of the overlap test does not exist | accepted | EV checklist, second item | |
| O-F13 | minor | Hash-algorithm table: two false rows, two missing decoders | accepted | EV "Decoders of a blob hash algorithm" | |
| O-F14 | minor | The store-answer test must name the read after the replay | accepted | MAIN A1 tests, row 1 | |
| O-F15 | minor | Five `hold_cause` values, one reader | accepted | MAIN A1 step 2 (`newer_format_key`); EV rejected approaches | |
| O-F16 | nit | `CasBlobInDegree.cpp:242` is not decode-only | accepted | EV comparison sites, row `nextInRunChecked` | |
| O-F17 | nit | Annotation counts 12 and 12; `parent_rows` is new; `nextImpl` line; `:815` | accepted | A2 Docs, A2 Mechanism 4; MAIN A1 step 1 (`:487`); EV table 3 | |
| O-F18 | nit | `statisticsMetrics` is at `:449-478` | accepted | EV "Facts behind B3" | |
| O-F19 | nit | The predicate table test pins nothing that changes | accepted | EV test pins, last row | |
| O-C1a | check 1 | A key touched in the unfolded window of a chain-end life is an untouched zero in the rebuilt run; name it for the gate | accepted | A2 "Proof obligation", scope of the adversarial review | |
| O-C1b | check 1 | Ruling confirmed: A2 adds no exposure and no earlier deletion | rejected | A2 "What the change restores" | The reviews disagree. Picked codex: it shows two concrete differences (hold resolution at `CasGc.cpp:7575-7589`; queue restart at `:7746-7749`), both read at the base. Brief ruling 1 says the same |
| O-C5 | check 5 | The spec can lose 150-200 lines; confirm-only decisions; items with no user defect | accepted | MAIN 450 lines; EV; EV "Decisions stated in the specs" and checklist | |
| X-1 | major | "A2 adds no exposure" does not follow: hold resolution, queue restart, postponed edge | accepted | A2 "What the change restores" (statement and table), open decisions 1 and 2, review scope, differential test | |
| X-2 | major | The conversion must preserve a stored query exception | accepted | MAIN A1 "Exceptions that matter" 1, step 1, pins; EV pins (`gtest_cas_owner_stop`, `gtest_cas_ref_writer`) | |
| X-3 | major | The reader gives no stop or absence contract | accepted | A2 Mechanism 2 (typed outcomes, stop, staging, drain), "Failures of the adopted run" | |
| X-4 | major | A second START restores the wait chain | accepted | MAIN A3: promise narrowed, "Known limit", "Not in this change: serialize", test with a seam | Of the two fixes offered, the narrowing was taken (brief ruling 5) |
| X-5 | major | The `Retry` column mixes two questions | accepted | EV census columns "Stable" and "Avoidable"; MAIN A1 Decision and open decision 1 | |
| X-6 | major | Table 1 omits the recovery before the walk; re-read claim overstated | accepted | EV table 1; EV comparison sites (`replay_failed`); MAIN A1 tests rows 1 and "Recovery does not re-read" | |
| X-7 | major | Tables 2 and 3: success paths, error sites, classifications, `TOO_DEEP_RECURSION` | accepted | EV tables 2 and 3 and the paragraph under table 3; MAIN step 2 (the key is carried) | |
| X-8 | major | Table 4 wrong: a hold is not always carried; listing cases incomplete; count site | accepted | EV table 4; A2 rows table; A2 Mechanism 6 (count defined at `rebuild_at_chain_end`) | |
| X-9 | major | Table 5 mixes roles; sweep guarantee overstated | accepted | EV table 5; MAIN open decision 1 (a) | |
| X-10 | major | Impact tables and code pins wrong; `tryMint` does not throw; `END` | accepted in part | EV "Users of the error classification", comparison sites, test pins, "The error number"; MAIN step 1 | Number 1040 with `END` kept instead of a free number below 1037: those may be taken upstream. The conversion sits around `readLoop`, so the retry of the three other codes does not change and needs no new assertion; a pin covers it |
| X-11 | major | Stream-token injection impossible; a `list` entry needs a present value; count all verbs; replace the assertion at `:464` | accepted | MAIN A1 tests "Request layer"; A2 Tests (recording backend, rows 2 and "Backend `stream` throws") | |
| X-12 | major | Transition table overstates the gate; three corrections of the input invariants | accepted in part | A2 "Rows", "Inputs of the rebuild's last flush" | The reviews disagree on form. Picked Opus F9: a pointer to `decideIntentStep` plus the body-delete gate, because the table restated the function and was wrong twice |
| X-13 | major | Memory bound ignores merge outputs; `parent_rows` must be a merge input; proof obligation | accepted | A2 Mechanism 3-5, "Memory", "Proof obligation" | |
| X-14 | major | A4 misses an exit; a late request can escape the log | accepted in part | MAIN A4 Decision (one critical section), table, tests | No test with a pause inside a failing `start`: it needs a new pause, and that row uses the tested function |
| X-15 | major | The fixture runner cannot run the named panels | accepted in part | MAIN "Tests for series B" (fixture entries, panel table) | Panel 5 gets no new value and no live source: it already returns `NULL`. Descriptions of panels 26 and 27 are not edited: they state the peak semantics |
| X-16 | major | Selector substitution loses the pool that fires | accepted in part | MAIN B2 contract, open decision 3, `promtool` rule tests | No disk label: per-disk copies are renamed today (`utils/cas-monitoring/README.md:100`) |
| X-17 | major | B3 baseline and B5 aggregate need a defined set of disks | accepted in part | MAIN B3 decision and table, open decision 4, panel tests | Rule fixtures with a live input are moot: the rule is not changed (my resolution, see below). No alias fixture: it would pin a documented wrong value |
| X-18 | minor | Hash-algorithm table rows combine callers; wider catches take other format errors | accepted | EV decoders table; MAIN "Effects outside the rebuild", open decision 2, test row "Part read and relink" | |
| X-19 | minor | Visible state and lease-owner instructions too definite; FORGET rationale | accepted | MAIN A3 "Visible state", "Not in this change: `forgetDisk`", small items row `is_leader`; EV A3 proof | |
| X-20 | minor | Goal contradicts A2 exceptions; read completeness | accepted in part | MAIN Goals, Non-goals; EV "Read completeness"; A2 Decision, failures table | No clean-short-read fixtures: no stronger protection is claimed |
| X-21 | minor | Facts left to the builder can be resolved now | accepted | EV checklist (failpoint); MAIN A3 tests (FSCK park point), B tests (tree check, `type` filter) | |
| X-22 | minor | Logged attempt, metric and result confused; counts; CAS-547 | accepted in part | A2 Mechanism 6 (progress values), A2 Docs; EV backlog | The count "16 native" is rejected: `grep -c` at the base gives 12 in each test file (Opus F17) |
| X-C1 | check 1 | The narrower statement of the exposure | accepted | A2 "What the change restores", statement | |
| X-C3a | check 3 | Rejecting every differential test was unsound | accepted | A2 Tests, row "Differential" | |
| X-C3b | check 3 | The stack-depth source of `TOO_DEEP_RECURSION` is unreachable | accepted | EV paragraph under table 3 | |
| X-C4 | check 4 | 14 tests that can pass or fail for the wrong reason | accepted in part | MAIN A1, A3, A4, B tests; A2 Tests | 13 of 14 taken. Not taken: the failed-`start` row (as X-14). The B3 rule row became panel cases |
| X-C5a | check 5 | Move inventories, lists and dispositions out of the main text | accepted | EV | |
| X-C5b | check 5 | Items without a demonstrated user-facing defect | accepted | EV checklist | |

## Where the two reviews disagree

| Topic | Picked | Reason |
|---|---|---|
| Does A2 add exposure | codex | two differences read in code; brief ruling 1 |
| Annotation count in the alert tests | Opus (12 and 12) | `git grep -c` at the base |
| Shape of `hold_cause` | both | one optional field `newer_format_key`: one value (Opus F15) that names the failing key (codex 7) |
| A2 transition table | Opus | a pointer and the gate; the table restated `decideIntentStep` |
| Differential test for the restored manifest | codex | a positive control tests readability, not the loss |

## My resolutions that neither review asked for

- **`CasPoolStatisticsMissing` is not changed** (the earlier text added a live condition). The leader prerequisite
  already excludes a read-only disk and a disk without GC; a terminal pool clears the leader flag
  (`CasGcScheduler.cpp:733-737`); a transient non-live pool keeps its statistics head. MAIN B3 "Not changed".
- **`Invalid` in the A2 reader takes the three bad-bytes codes**, not only `CORRUPTED_DATA`. After A1 a read
  boundary cannot carry them, and failing the round would block the recovery command on durable damage.
- **A1 step 5 is dropped** (brief ruling 4); the unreachable branches stay as rows marked "never taken".
- **Open decision 5 of MAIN (CAS-506) has a recommendation now** ((a), withdraw the removal), because the brief
  asks for one per decision. The owner may read it as a product choice.
- **The size estimates are removed** from both specs.

## Line counts

| File | Lines |
|---|---|
| MAIN | 450 |
| A2 | 287 |
| EV | 418 |

## Open owner decisions

MAIN (6):
1. Planned rebuild or repair: may a rebuild give up a cursor. Recommendation (a), one command.
2. Relink of a fetched part whose manifest is in a newer format. Recommendation (a), byte fetch.
3. B2: how a per-pool copy of the native rules is produced. Recommendation (a), placeholder matcher and `sed`.
4. B5: what the garbage arrival panels show. Recommendation (a) now, (b) as a task.
5. CAS-506: remove `SYSTEM CAS GC REBUILD` from SQL or not. Recommendation (a), withdraw the removal.
6. New error code in `src/Common/ErrorCodes.cpp` or an exception subclass. Recommendation: the code.

A2 (4):
1. A rebuild that resolves a hold, with carried rows. Recommendation (a), accept.
2. The deletion queues restart and an edge can be installed one fold later. Recommendation (a), accept.
3. A refused adopted run: drop the rows and commit, or fail. Recommendation (a), drop.
4. Order against CAS-648 and CAS-634. Recommendation (a), land first.

EV: none.

## What I could not verify

- Nothing was built or run: no unit, stateless or integration test, no server, no `promtool`, no Grafana. Every
  "at the base" prediction is from reading source.
- The `try` scope of the 15 decode-only comparison sites and of the 10 callers of `isMalformedStoredRecordError`:
  each line was read at the base, the enclosing `try` was not re-read in this revision. Both reviews checked them.
- The AWS SDK frames between `PocoHTTPClient` and the CAS backend for the GCS dialect exception.
- Whether any supported store sends a close-delimited object body, so whether a clean short read can happen.
- The exactness of the rebuilt edge runs (A2 "Proof obligation"). It is the subject of the adversarial review.
- The B2 placeholder matcher `job=~".*"` and the `sed` and `jq` lines: not written, not run.
- Dispositions carried over without a new check: "queries with removed columns: none left" (PR 3122 1c), "fixed in
  PR 3167" and "fixed in PR 3166", the merge state of PR 3167, the acceptance criteria of CAS-649.
- `FACTS.md` and `FACTS2.md` were not re-read.
- Checklist line numbers in `gtest_cas_gc_pool_statistics.cpp` and `gtest_cas_gc_fold.cpp`: each line was read; that
  it carries the old wording was judged from that one line.
