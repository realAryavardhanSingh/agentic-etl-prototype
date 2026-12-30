# 1. A limit on harm instead of a test on a copy

Status: accepted

## Context

A repair can look right on the held rows and still be wrong. A test on a copy accepts or refuses it once, so a rare mistake is expensive: the strict test in the benchmark has a worst incident of 651 wrong rows.

## Decision

A repair on trial may let out at most 100 wrong rows, except in at most 5% of trials. The controller opens only as far as the checks allow and never asks how good the agent is.

## Consequences

Given up: speed and cleanliness in the ordinary case. A good repair takes 24 batches to reach every row instead of 12, and most incidents end with a few wrong rows where the strict test has none. The limit also needs checked rows and a fault that stays the same.
