---
id: CAS-531
title: Review deferred CAS operational and GC issues
status: To Do
assignee: []
created_date: '2026-11-23 22:36'
updated_date: '2026-11-23 23:23'
labels:
  - 'user-impact:medium'
  - cas
  - gc
  - followup
dependencies: []
priority: medium
ordinal: 636000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Review nine deferred CAS issues, from catalog reads to garbage collection and diagnostics.

**Why.** Operators may see slow rounds, misleading diagnostics, or work that cannot stop promptly.

**Goal.** Measure each issue and design a safe fix before implementation.

**Details.** The following findings were deferred on 2026-11-23. Verify each against current code before acting.

Items cut from the fix wave by the plan review (tmp/intents/fixwave/PLAN-REVIEW-astra.md; findings in tmp/intents/umbrella-2941/REPORT.md). Each needs a measurement or a design before code.
- (1) Every writable mount reads and decodes the whole ref catalog on every scheduler tick to cancel its own idle Creating rows. A gate 'read only if this mount may own a row' was written and REFUTED: inside one successful admission the catalog loop gets GaveUp::Unresolved on the first conditional PUT of Creating(n,A), decides again and mints B; B goes Live and is later dropped and erased, so the catalog bytes (and a content-derived ETag) return to C; an empty owner pass settles; the original PUT is then delivered and matches C: row A carries the current fence and is never read on idle ticks. Any future gate must survive that schedule (the held-PUT fixture in gtest_cas_gc_frontier_gate.cpp can stage it). Verified facts: a previous-life row never matches the owner's full CreatorFence; only resolveNamespaceLife inside a cold admission writes a Creating row with this mount's fence. Writer's work: branch fw-s4-full.
- (2) 'A round completes but deletes nothing' is not visible in metrics: per-reason counts exist only in one log line; unproven namespaces are counted, not named; planning and pass 1 print no progress; the reduce phase already records suppress_destructive, frontier_complete, parent_unconfirmed: measure what is still invisible first.
- (3) cas-fsck throws BAD_ARGUMENTS for scan findings (prints usage); a first attempt had an ordering bug (intent_unread tested before pending_without_intent). The soak parser's _FINDING_COUNTS (utils/ca-soak/soak/fsck.py) omits pending_without_intent, intent_malformed, intent_unread, so a partial scan with only those can be treated as a skipped timeout. Branch fw-s5-full.
- (4) The rights probe reports every failure of GET, LIST and DELETE as a missing grant. Branch fw-s9-full.
- (5) cancelStalledCreating: bool* out-parameter, one outcome value for two cases.
- (6) Owner cleanup of Creating rows hosted on the GC scheduler tick; a manual SYSTEM CAS GC RUN cannot be stopped (gcStop needs gc_scheduler_mutex, held for the whole manual round).
- (7) Cold-cursor resolution (resolveRefCursorSuccessor) is not polled for a stop and has no crossing limit; it computes the successor outside its decode catch (a record at the maximum sequence fails the round instead of holding); the checkpoint decode catch turns an allocation failure into a durable hold.
- (8) Process-global decode test hooks in Gc/CasGc.cpp; two clock seams in one round.
- (9) Round-wide deltas are unbounded for a 30-minute intake: see CAS-527; a count cap checked in pass 2 was rejected because pass 1 bypasses it, one transaction can overshoot it and sharding copies the vector.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: fixwave-20261124
created: 2026-11-23 23:23
---
Round-2 review of the branch (tmp/intents/fixwave/R2-REVIEW-astra.md), deferred items: (10) two pre-existing paths where one malformed manifest fails every fold: an orphan manifest validly encoded but stored under the wrong key throws CORRUPTED_DATA just outside the sweep's retain-and-count handler (Gc/CasOrphanManifestSweep.cpp about 991-1025), and a ref log naming a malformed manifest reaches foldManifestEdges where the decode or identity check escapes the per-life handler (Gc/CasGc.cpp about 1719-1724, 3499-3504); both need damaged pool objects (out of contract) and a change of hold semantics in the core fold. (11) cas-fsck can report 'nothing is at risk' when gc/state is recreated at generation zero between its reads (include reread_regressed in the pending path's intent_unread condition; Tools/CasFsck.cpp about 1805-1870). (12) a stored ref sequence that overflows UInt64 parses as its low bits and can match the key (Formats/CasTextFormat.cpp about 279-291; shared readIntText without overflow check): same question as the parser remark on pull request 2800. (13) the first cas-fsck request (catalog read, checkpoint read, namespace enumeration) uses the standard retry policy and can exceed --timeout.
---
<!-- COMMENTS:END -->
