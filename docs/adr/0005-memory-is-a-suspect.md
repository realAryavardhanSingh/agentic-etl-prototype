# 5. A memory is a suspect, not an answer

Status: accepted

## Context

Incidents come back. But two different faults can set off the same sensors, and a stored repair can be wrong or planted.

## Decision

Only a repair that passed its trial is stored, as sensors and typed actions, without rows or free text. A remembered repair is tried on a copy of today's rows and then goes on trial like any other. Two failed trials retire a case.

## Consequences

Given up: the last bit of speed. Repeating a repair blindly needs no test at all and was right in 60 of 60 repeats, against one test here. On look-alikes blind repeating was right at once in 0 of 60, checking first in 40 of 60. Memory finds no repair that the search wouldn't find without it.
