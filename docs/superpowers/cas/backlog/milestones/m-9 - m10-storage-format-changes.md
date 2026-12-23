---
id: m-9
title: "M10 Storage format changes"
---

## Description

Tasks that change the format of objects in the pool and may need a new pool generation. Collect them here to plan one format change and one migration for several tasks. Policy: later releases open pools of 26.8; a setting keeps the older write format so that a downgrade is possible, not below 26.8. A task that only adds a field older builds skip may not need a new generation; its design decides.

Being in this milestone is not a decision to do the task. The final choice is made when the format change is planned.
