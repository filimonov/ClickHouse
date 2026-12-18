---
id: CAS-513
title: >-
  CAS unit tests leave their directories in /tmp: 12,500 leftover cas_unit_*
  directories exhausted the inodes of the temporary filesystem
status: Done
assignee: []
created_date: '2026-11-22 02:28'
updated_date: '2026-11-24 20:18'
labels:
  - tests
  - quick-win
  - 'impact:operability'
dependencies: []
priority: medium
ordinal: 618000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
On 2026-11-22 the tmpfs at `/tmp` (1,048,576 inodes) reached 0 free inodes after a few days of `unit_tests_dbms --gtest_filter='CAS*'` runs: 12,524 directories `/tmp/cas_unit_<pid>_<n>` (about 90 inodes each), the oldest from 2026-11-18. A `CAS*` run then failed 738 tests on file creation, and unrelated tools on the machine could not create files. The tests hardcode `/tmp` and do not remove their directory.

To do: create the per-test directory through one RAII helper that removes it on scope exit (also when the test fails), under the directory gtest or the build provides instead of a hardcoded `/tmp`; a death-test child must not remove the parent's directory. Check with a run: the number of `cas_unit_*` directories before and after a full `CAS*` run is equal.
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
author: Claude
created: 2026-11-24 20:18
---
Delivered in PR 2941, merged into antalya-26.8 on 2026-11-24 as 5d403850d26 (commit 44d5f2ea3a5 'Remove the working directories of CAS unit tests when each test ends'). The storage object a test helper hands out owns its directory and removes it when the last owner is destroyed, also after a failed test; only the creating process removes it, so a death-test child does not delete the parent's directory. Not covered: the directory of a re-executed death-test child that exits through `std::_Exit`.
---
<!-- COMMENTS:END -->
