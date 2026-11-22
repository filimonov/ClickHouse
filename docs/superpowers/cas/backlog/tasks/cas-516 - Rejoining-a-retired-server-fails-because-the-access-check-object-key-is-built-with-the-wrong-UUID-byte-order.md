---
id: CAS-516
title: >-
  Rejoining a retired server fails because the access-check object key is built
  with the wrong UUID byte order
status: To Do
assignee: []
created_date: '2026-11-22 10:34'
updated_date: '2026-11-22 10:34'
labels:
  - bug
  - 'impact:operability'
  - 'area:mounts'
  - 'origin:issue'
  - 'ga-20261122:major'
dependencies: []
priority: medium
ordinal: 621000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Part 2 of public issue https://github.com/Altinity/ClickHouse/issues/2837 (part 1, a race on the warning set, has its fix in PR 2939).

What happens: `rejoinRetiredOwner` tries to delete a late `IDisk::checkAccess` object before deciding that the retired server root is empty. `accessProbeKey` builds the name from the dashed `u128ToHex` of the server UUID, while `IDisk::checkAccess` writes `clickhouse_access_check_` plus `toString(UUID)`; the byte orders differ. The `HEAD` misses, `serverRootLeftover` then sees the real object, rejoin throws, and the operator is told to delete the object by hand. The root stays retired.

Trigger: `IDisk::checkAccess` writes the object after the decommission drain listed `roots/<server_root_id>/`, then a later start takes the verified retirement. Code is the same at `c5488f80d80`. Checked by reading `accessProbeKey` only; not run.

What would close it: build the key with the same UUID text as `IDisk::checkAccess` (hours), plus a test that rejoin deletes the late object.

Related: CAS-388.3 (rejoin of a retired server root, Done), CAS-371.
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
author: ga-review-20261122
created: 2026-11-22 10:34
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М14, gate G4: pool is operable and verifiable).
What a user meets: Returning a retired member to the pool fails and tells the operator to delete an object by hand.
Trigger and evidence: Public issue #2837 (https://github.com/Altinity/ClickHouse/issues/2837), part 2; checked by reading `accessProbeKey` at `c5488f80d80`, not run.
Workaround today: Delete the leftover access-check object by hand, as the error message says.
This task's part: This task is the gap: no task covered issue #2837 part 2.
Needs: Just the work (hours).
---
<!-- COMMENTS:END -->
