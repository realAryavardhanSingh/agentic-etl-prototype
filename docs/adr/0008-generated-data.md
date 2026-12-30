# 8. Generated data, no cloud and no Spark

Status: accepted

## Context

The first version needed an AWS bucket and spoke of Databricks. Real incidents with known right answers are hard to get.

## Decision

Events are generated from a seed, and faults are broken into them. The package uses only Python's standard library.

## Consequences

Given up: proof that it works on real tables, at scale, or with a real change log. In return every wrong row can be counted, which is the point of the project, and anyone can run it without an account.
