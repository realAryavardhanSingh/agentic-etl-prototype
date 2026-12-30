# Architecture

## Who is around it

```mermaid
flowchart LR
  P[Producer:<br>a shop's events] -->|batches, change log| E[The pipeline]
  S[Source of truth] -->|a few checked rows,<br>3 batches late| E
  E -->|repaired rows| R[Readers of the table]
  E -->|report| H[Person on call]
  H -->|approve, change, reject| E
```

All of it is generated here. The engine plays the producer and the source of truth, and keeps what it knows from the agent and the controller.

## The parts

```mermaid
flowchart TB
  subgraph agent side
    D[Desk<br><i>desk.py</i>] --> I[Investigator<br><i>investigation.py</i>]
    I --- A[Recorded AI<br><i>recordings.py</i>]
    I --- B[Search, no AI<br><i>search.py</i>]
    M[(Memory<br><i>memory.py</i>)] --> D
  end
  X[Sensors<br><i>sensors.py</i>] -->|findings| D
  Q[(Held rows)] --> D
  I -->|up to 3 typed repairs| C{Harm budget<br><i>budget.py</i>}
  C -->|a few rows, then more| T[(Released rows)]
  T --> U[Checks on a<br>random sample]
  U -->|3 batches late| C
  C -->|rejected: checked rows| I
  C -->|accepted| M
  C -->|stuck| H[Handoff<br><i>handoff.py</i>]
  H -->|a person's repair,<br>a second budget| C
  Q -->|replay loop with<br>a gain limit| T
  C --> L[(Log with chained hashes<br><i>ledger.py</i>)]
```

[`engine.py`](../src/agentic_etl/engine.py) connects them. The agent side never sees which fault it is, what the right repair would be, or a true row that no check has looked up. The website and the command line only call [`web_api.py`](../src/agentic_etl/web_api.py) and the engine.

## The states

```mermaid
stateDiagram-v2
  [*] --> healthy
  healthy --> asking: sensors find something
  asking --> trial: a repair is usable on a copy
  asking --> escalated: no repair
  trial --> replaying: checks accept it
  trial --> asking: checks reject it, repairs left
  trial --> escalated: three rejected, or time is up
  replaying --> healthy: held rows are out
  healthy --> escalated: the audit watch fires
  escalated --> trial: a person picks a repair
  escalated --> escalated: a person rejects
```

`asking` takes no time in this simulation, so it never shows up in a chart.

## One incident

```mermaid
sequenceDiagram
  participant S as Sensors
  participant A as Agent
  participant D as Desk
  participant C as Controller
  participant K as Checks
  participant P as Person
  S->>A: findings, 8 sample rows
  loop at most 2 rounds of 4 questions
    A->>D: compare, sample, try a repair, notes, memory
    D-->>A: small, typed results
  end
  A->>C: up to 3 repairs, with the tests that back them
  loop every batch
    C->>K: 30 random rows of this repair
    K-->>C: right or wrong, 3 batches later
    C->>C: open further, accept or reject
  end
  C->>A: rejected: up to 30 checked rows
  A->>C: other repairs
  C->>P: report, if none is left
  P->>C: a decision, tested like the rest
```

## The main classes

```mermaid
classDiagram
  class Investigator {
    <<protocol>>
    label
    investigate(desk, failed) Investigation
  }
  class Investigation {
    suspects
    tests
    verdict
  }
  class Policy {
    <<protocol>>
    arrive(candidate, audited, wrong)
    release(rows) int
  }
  Investigator <|.. RecordedInvestigator
  Investigator <|.. SearchInvestigator
  Investigator --> Investigation
  Investigator --> Desk : asks
  Investigation --> Plan : proposes
  Plan --> Action : 0 to 4
  Policy <|.. HarmBudget
  Policy <|.. CopyTest
  Policy <|.. ApplyAtOnce
  HarmBudget <|-- ShadowOnly
  CopyTest <|-- FixedCanary
  Desk --> CaseFile : recalls
```

A new investigator needs one method, and so does a new policy with two. Neither can go around the other: an investigator never releases a row, and a policy never sees one.

## What each repair promises

A plan is a list of up to four of these actions. Before an action runs, the row has to meet its precondition. Afterwards only the named columns may differ. A row that breaks either rule is held instead of being guessed at.

| Action | Needs | May touch |
| --- | --- | --- |
| `RenameColumn` | the old name is there, the new one isn't | removes the old column, adds the new one |
| `CastColumn` | text that reads as money | that column |
| `ScaleColumn` | a number, in the rows that meet the condition | that column |
| `ShiftTime` | a time, in the rows that meet the condition | that column |
| `MapEnum` | a known label, or one to replace | that column |
| `SwapColumns` | both columns are there | both |
| `FillMissing` | nothing | that column, where it is empty |
| `AddColumn` | nothing | accepts one new column |
| `Dedup` | the key wasn't seen before | nothing, it holds repeats |
| `Quarantine` | the row doesn't meet the condition | nothing, it holds the others |

`contract_of` in [`repairs.py`](../src/agentic_etl/repairs.py) is the same table as code, and random tests check that no action breaks it.
