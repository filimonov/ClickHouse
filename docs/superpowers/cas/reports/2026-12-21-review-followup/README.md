# Review follow-up of 2026-12-21: what is taken, what is deferred, and why

Open review comments of PRs 3122, 3133, 3144, 3165, 3166 and 3174 were collected into one design. Three review
rounds grew it to three files and ten open decisions, most of it for narrow cases. Owner decision, 2026-12-21: take
what is small, converged and carries no data-safety risk; defer the rest to the backlog with the research attached.

All code references in these files are at `87a4515908ab` (head of PR 3167). They drift: re-check before use.

## Taken into the follow-up pull request

| Item | Review comment | Design | State of the design |
|---|---|---|---|
| A3: `SYSTEM CAS GC STOP` signals before `lifecycle_mutex` | PR 3144 item 3 | main spec, section A3 | converged in round 3; promise narrowed to "cancels the round that runs when the command arrives" |
| A4: `rebuild_queued` and `rebuild_queued_is_forced` in `system.cas_gc`, a log line on every dropped request | PR 3144 item 3 | main spec, section A4 | converged in round 3 |
| B1: newest generation chosen once in panels 25, 30, 48 | PR 3144 item 4 | main spec, section B1 | converged |
| B3: row `no statistics` on Prometheus panel 44 | PR 3166 item 1 | main spec, section B3 | converged |
| B4: `extrapolate: false` on 16 timeseries targets | PR 3166 item 2 | main spec, section B4 | converged |
| B5: garbage arrival panel 38 in the form of SQL panel 44 | PR 3166 | main spec, section B5 | decided: the form of panel 44; an exact per-disk metric is not in scope |
| Small items: docs sentences, `is_leader` advice, two runbook queries, three test edits, `std::move` | PRs 3122, 3144, 3165, 3174 | main spec, section "Small items"; evidence, section "Checklist" | no design needed |

## Deferred

| Item | Review comment | Backlog | Why deferred |
|---|---|---|---|
| A1: rebuild fails on what a retry can change (new error code at the read boundary, narrow chain-end causes) | PR 3144 item 1 | CAS-637, CAS-547, CAS-649 | Converged as a design, but large: a new code in the shared `ErrorCodes.cpp`, five read points, 69 test sites that inject `CORRUPTED_DATA`. The trigger is a store answer that reads as a broken record during a rebuild: narrow |
| A2: a rebuild carries the condemned rows of the adopted seal | PR 3144 item 2 | CAS-33.3 | Not converged. Touches the deletion path. See below |
| B2: per-pool copies of the native alert rules | PR 3144 item 4, PR 3133 | CAS-639 | Needs a choice of how a copy is produced; affects only one Prometheus that scrapes two pools with the same disk name |

## A2: what is known and what is not

Design draft: `docs/superpowers/specs/2026-12-21-cas-rebuild-condemned-rows-design.md`. Study: `condemned-rows-study.md`.

- **Defect.** A rebuild writes a seal with an empty condemned summary. A blob in state `candidate` (condemned, no
  confirmed deletion intent) whose manifest is already deleted is then named by nothing and is never deleted. Rows in
  state `pending` are not lost: the intent sweep adopts their intents. `REBUILD FORCE` is the documented way to
  initialize pool statistics after an upgrade, so healthy pools run it.
- **Consequence.** A one-time, bounded space leak per rebuilt pool. No data loss. The size was not measured.
- **Why it is not safe to implement yet.**
  1. The draft never had its own review. It was split out of the main spec after round 2.
  2. Round 2 refuted the claim "carrying rows adds no exposure" (`review-r2-codex.md`, finding 1). A rebuild resolves
     a hold that suppresses deletion pool-wide and restarts the rotating create and redelete budgets. With carried
     rows, rows of other lives progress to deletion that regular folds would keep suppressed, and a row can reach its
     delete in an earlier round.
  3. The proof obligation is open: the rebuilt seal with carried rows must be a valid parent of a regular fold. That
     needs the rebuilt source-edge set of every life to equal the owners named by its manifests. The existing
     owner-count guard does not show it.
  4. Trust in the rebuilt edges is new for a `candidate` whose manifest is deleted, which is the row the change
     exists for.
  5. Four open decisions in the draft, two of them about item 2.
  6. Other round-2 findings on A2: `review-r2-codex.md` findings 3 (reader and failure handling), 12 (transition
     table and input invariants), 13 (edge reconstruction and memory).
- **Asymmetry.** Today's behaviour leaks space. A mistake in the change deletes a live blob.
- **Cheapest next step.** Measure the leak: count `candidate` rows without an intent at the time of `REBUILD FORCE`
  on a loaded pool. A noticeable figure justifies the work, with an adversarial review of the proof before any code.
- **Related.** CAS-648 (precommit with a missing manifest body), CAS-634 (store loses an acknowledged blob), CAS-635
  (rebuild shares the fold's code; removes the postponed-edge difference).

## Files

| File | Content |
|---|---|
| `docs/superpowers/specs/2026-12-21-cas-review-findings-followup-design.md` | main design, revision 3 with the round-3 fixes |
| `docs/superpowers/specs/2026-12-21-cas-review-findings-followup-evidence.md` | cause census, inventories, rule lists, coverage of every review comment |
| `docs/superpowers/specs/2026-12-21-cas-rebuild-condemned-rows-design.md` | A2 draft |
| `facts-1.md`, `facts-2.md` | code facts collected before the design |
| `condemned-rows-study.md` | study of the lost condemned rows and the options |
| `review-r1-opus.md`, `review-r1-codex.md`, `ledger-r1.md` | round 1: 151 findings, 109 accepted, 11 in part, 6 rejected, 23 for the owner, 2 already true |
| `review-r2-opus.md`, `review-r2-codex.md`, `ledger-r2.md` | round 2: 50 rows, 40 accepted, 9 in part, 1 rejected |
| `review-r3-codex.md`, `ledger-r3.md` | round 3, main spec only: six test and wording findings, all confirmed against the code and applied |
| `cas-321-3-churn-measurement.md` | GC under `CREATE`/`DROP` load, the basis of the priority of CAS-321.3 |

## Lessons

- Collecting every finding is not a scope. Sort by "can it reach a user" before writing a design.
- A reviewer asked to find problems in a design finds them in the narrow cases too; accepting them grows the design.
- When a design does not converge, cut scope. Do not split the hard part off and polish the rest.
