---
id: CAS-568
title: Avoid changing shared exceptions during S3 copy
status: To Do
assignee: []
created_date: '2026-11-27 00:36'
labels:
  - 'user-impact:low'
  - 'area:upstream'
  - 'touches:upstream-code'
  - 'origin:review'
  - 'confidence:solid'
  - 'complexity:trivial'
  - 'risk:low'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/AB-FINAL-REVIEW-r3-astra.md
  - /home/mfilimonov/workspace/ClickHouse/cas-pr1/tmp/final-review5/CONTEXT.md
priority: low
type: upstream
ordinal: 673000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Concurrent S3 copy failures can change the same exception message.

**Example.** A killed query has two `UploadPartCopy` failures; the reported part numbers can be wrong.

**Goal.** Keep part context without mutating a shared exception.

**Details.**
- In `src/IO/S3/copyS3File.cpp` the catch around one part upload calls `e.addMessage("while uploading part #N")` on the caught exception and rethrows it.
  When the query is killed, the S3 client throws the query's stored cause, one object shared by every thread of the query, so two in-flight `UploadPartCopy` failures annotate the same object concurrently.
- Consequence: a data race on the exception's message, and a message that names the wrong or several part numbers.
  On any S3 disk.
- Exists before PR 2970. PR 2970 stopped CAS from annotating a query's stored cause (`addMessageUnlessQueryStoredCause`), but this catch is shared code.
- Fix direction: log the part context separately, or annotate a private copy of the exception.
  Upstream first.
- Reported in `tmp/intents/gaps/AB-FINAL-REVIEW-r3-astra.md` (separate upstream issue);
  listed in `/home/mfilimonov/workspace/ClickHouse/cas-pr1/tmp/final-review5/CONTEXT.md`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `copyS3File` never mutates an exception it did not create; a multipart copy failing under a killed query does not annotate the stored cause (test without CAS)
<!-- AC:END -->
