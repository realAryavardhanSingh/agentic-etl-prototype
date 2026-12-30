# 2. Typed repairs, no code

Status: accepted

## Context

Agents that write patches can fix anything, and can also break anything. A patch is hard to check before it runs.

## Decision

A repair is a list of up to four actions out of ten, with typed fields. Each action has a contract that names what it needs and what it may touch. Anything else in an answer is refused.

## Consequences

Given up: every fault that these actions can't express, such as a formula over two columns. The pipeline then hands over. In return a repair can be read by a person, compared, stored, and carries no code from the data.
