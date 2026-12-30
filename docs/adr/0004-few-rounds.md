# 4. Few rounds, and a beam instead of trying everything

Status: accepted

## Context

An investigation could go on for as long as it finds something to ask. A search could try every pair of actions.

## Decision

The agent gets two rounds of four questions. The search without AI keeps the three best plans of each length and stops when a longer one isn't better.

## Consequences

Given up: a few hard cases. Trying plans level by level found 192 of 200 random faults instead of 191, but needed 376 instead of 45 tests on the harder faults. A beam of one plan would have done nearly as well as three: 190 of 200 with 25 tests. Three stays as a small insurance, and the numbers say that it is hardly needed.
