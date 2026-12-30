# 6. A person's repair goes on trial too

Status: accepted

## Context

When the agent is stuck, a person decides, usually under time pressure and with a suggestion at hand that may be wrong.

## Decision

The person gets a report, asks for the suggestion if they want it, and approves, changes or rejects. Their repair starts with a new budget of 100 wrong rows, and it is held to the same checks.

## Consequences

Given up: a person can't push a repair through at once, even if they are sure. One incident may now cost up to 200 wrong rows, 100 for each budget, and the log says who signed for the second.
