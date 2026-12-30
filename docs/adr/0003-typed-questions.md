# 3. Typed questions, no free queries

Status: accepted

## Context

To find the cause, the agent has to look at the held rows. Free SQL or Python would be more flexible.

## Decision

The agent asks through five probes: compare, sample, try a repair on a copy, read the change log, recall past incidents. Each is read-only, checked before it runs and gives a small answer.

## Consequences

Given up: questions nobody thought of, such as a correlation between two columns. In return an answer always fits into the next question, a recording can be played again exactly, and planted text can't turn into a query.
