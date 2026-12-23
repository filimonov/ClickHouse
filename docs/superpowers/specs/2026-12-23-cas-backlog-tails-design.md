# Close the backlog tails on `antalya-26.8`

Close as many CAS backlog tasks as possible that only wait for a small check, a local run, a test or a safe edit. No new behavior beyond what the tasks already ask for.

Source: triage of all 562 open tasks at `65159a3eefb0` (`tmp/backlog-tails/reports/T0.md` to `T6.md`) and the umbrella CAS-653.

## Rules

- A task closes only with proof per acceptance criterion: test name, `file:line`, or a recorded run with the build SHA. A criterion that is moot gets one written reason.
- `DONE` and `STALE` verdicts of the triage are claims. A second reader checks each against the code before the task closes.
- Not in scope: on-store format, locks, lease, ref-log protocol, GC delete decisions, upstream code beyond a comment, a setting default, a new public column that the task does not ask for. A task that turns out to need one of these leaves the list with a note.
- A task whose proof is a commit gets a note with the SHA and stays open until that commit is merged. Only a task proven on the base commit, or by a run on it, closes now.
- A test that proves a fix is seen failing without the fix. A test that adds coverage is seen failing under a named mutation.
- No push, no pull request, no GitHub post, no commit in the `cas-gc-rebuild` worktree without the owner's word.
- One heavy job at a time (build, server stand or gate), inside a memory limit. Agents that only edit may run in parallel.

## Where the changes go

| Place | What | Committed |
|---|---|---|
| Branch `fix/antalya-26.8/cas-backlog-tails` (`cas-pr1`) | product code, unit, stateless and integration tests | locally, one commit per topic |
| `cas-docs`, branch of PR 3185 | user docs | locally |
| `master` worktree (`cas-gc-rebuild`) | soak harness, specs, models, backlog tasks | no, left for the owner |

## Streams

One writer per stream; streams of one worktree do not share a file.

| Stream | Tasks |
|---|---|
| A. GC and tools | 9, 118, 135 (first criterion), 142, 202, 457, 552, 88, 141, 29.11 |
| B. Pool, parts, transactions | 1.2 (warning only), 70.5, 160, 176.1, 180, 239, 308, 315, 350, 353, 474, 479, 488, 509, 529, 539, 599 |
| C. Backend, formats, tests of shared code | 226, 236, 238, 335, 526, 561 |
| After A, B and C, alone | 267 (first criterion), 600 |
| D. Integration and stateless tests | 7, 177, 254, 283, 563, 590 |
| E. Soak harness | 63, 93, 96, 121, 122, 174, 216, 219, 307, 312, 314, 316, 574, 625, 5 |
| F. Specs, models, notes | 2, 49, 70.1, 81, 171, 204, 227, 240 |
| G. User docs | 4, 397, 478, 514, 517 (draft), 592, 521, 603 |
| H. Closed by a check or a recorded decision | 29.8, 51, 112, 193, 223, 309, 377, 432, 436, 447, 522; 253, 345, 356; 237, 560, 580 |
| I. Local runs | 200 with 601, 211, 536, 76, 71.5, 101, 229, 535, 430, 585, 571, 220.1, 220.2, 220.4, 98, 100. One stand session without faults: 284, 29.13, 72, 286, 285, 79, 83, 95, 94. One with the fault proxy: 405.3, 405.6, 256 |
| Last | 130, 564: comment sweeps, after all code streams |

CAS-499, CAS-528 and CAS-652 are larger than the rest. They start only when the streams above are done.

## Waits for the owner

- Decision: 267 (no sampling in `cas-fsck`), 347, 372 (move a criterion to CAS-34), 649, 596, 80 (the edit would stop inlining `data.cmrk4` and `primary.cidx`), 1.2 (new metric), 135 (second criterion), 133, 144, 145, 159, 482 (close with unmet criteria), 431, 500, 284.5.
- Outside this repository: 445, 468, 651, 165, 440, 441.
- PR 3185 merged: 296.2, 518, 520.
- Real cloud store, CI or another build: 47, 71.3, 74, 127, 172.x, 197, 222, 519, 527, 537, 595, 602.

## Gates

- After each stream: build, the touched suites, then an independent review of the diff.
- Before the end: whole-branch review by Opus and codex `gpt-6.3-astra`, fixes, re-review of the fixes. Then, on that final commit: full `CAS*` gate in release and ASan, style check, touched stateless and integration tests. A later edit repeats the gates.
