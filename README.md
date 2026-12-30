# What if the AI's repair is wrong?

[![CI](https://github.com/realAryavardhanSingh/agentic-etl-prototype/actions/workflows/ci.yml/badge.svg)](https://github.com/realAryavardhanSingh/agentic-etl-prototype/actions/workflows/ci.yml)

A data pipeline that repairs itself: an AI agent proposes the repair, and a **harm budget** limits how many wrong rows can reach anyone while that repair is on trial.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/demo-dark.png">
  <img src="docs/img/demo.png" alt="The demo after a run. On the left, the harm budget let 66 wrong rows through, drawn as crosses inside an outlined block of 100. On the right, one test on a copy let 620 through, which fills the block and spills over into six more.">
</picture>

## What happens in the demo

A shop starts to send its amounts in cents instead of dollars, and tells nobody.

1. **Sensors** notice that the numbers look wrong and stop the stream.
2. An **agent** gets the evidence and proposes up to three repairs from a short, fixed list. It never writes code.
3. The **controller** lets a few repaired rows through, has a random sample of rows checked, and opens further only as fast as the checks allow. A bad repair is thrown out and its rows are taken back.
4. If all three repairs fail, a person takes over.

In the picture the agent is wrong on purpose, every time. You can pick another fault, change how often the agent is wrong, use recorded answers of a real AI model, and compare the harm budget with five other ways of handling a repair.

The site isn't switched on yet; run it locally with these two commands (after the [set-up](#run-it-yourself)):

```sh
uv run python scripts/build_site.py --out dist
python3 -m http.server 8000 --directory dist
```

Then open <http://localhost:8000>. The page runs the same Python code as the tests, in your browser.

## How it fits together

```mermaid
flowchart LR
  G[Event source and<br>fault injector] --> S[Sensors:<br>contract and drift]
  S -->|healthy| T[(Released rows)]
  S -->|incident| Q[(Held rows)]
  S -->|evidence| A[Agent: up to<br>3 typed repairs]
  A --> C{Harm budget<br>controller}
  Q --> C
  C -->|a few rows,<br>then more| T
  C -->|rejected| H[Next repair,<br>or a person]
  T --> U[Checks on a<br>random sample]
  U -->|3 batches late| C
  C --> L[(Log with<br>chained hashes)]
  Q -->|replay loop with<br>a gain limit| T
```

The controller works with the highest share of wrong rows that the checks still allow, and releases only as many rows as fit the budget at that share. [How it works](docs/how-it-works.md) has the maths, the proof sketch and the assumptions.

## Results

<!-- results:start -->
An agent that is wrong half of the time, 5,000 incidents of up to 30,000 rows, the same ones for every line:

| How repairs are handled | Wrong rows let through, average | 95 of 100 incidents stay at or below | Worst incident | Incidents where a wrong repair was accepted | Batches until a good repair reaches every row |
| --- | --- | --- | --- | --- | --- |
| **Harm budget** | 11.2 | 50 | 105 | 0.0% | 24 |
| One strict test on a copy | 13.6 | 0 | 651 | 2.4% | 12 |
| One test on a copy | 154.2 | 623 | 1,563 | 33.0% | 12 |
| Fixed 10% canary | 167.3 | 769 | 1,800 | 2.4% | 12 |
| Apply at once | 303.7 | 1,500 | 1,500 | 49.1% | 0 |
| Shadow only | 0.0 | 0 | 0 | 0.0% | 24 |

In most incidents the strict test lets fewer wrong rows through than the harm budget, which always spends a little to learn. Its problem is the rare miss: when it accepts a wrong repair, up to 651 wrong rows follow. The harm budget's worst incident was 105.

The promise is that at most 5% of trials let more than 100 wrong rows out, as long as the fault stays the same. The highest share measured was 0.08%, and 0.10% over a grid of 54 settings. Every number comes from generated data, and `uv run etl bench --incidents 5000` makes them again.
<!-- results:end -->

<!-- scorecard:start -->
Over a longer time, with 4 incidents in 300,000 rows and an agent that is wrong half of the time, the harm budget keeps the wrong rows below 300 in 100% of windows. But it **misses the freshness level**, 90% of rows without a delay, in 67% of them. The strict test on a copy meets the two levels in 91% and 36% of windows, shadow only in 100% and 17%.
<!-- scorecard:end -->

[All tables](results/README.md), including repairs that are only slightly wrong, a producer that changes its mind, and runs that repair generated rows one by one.

### How good are the agents?

<!-- agents:start -->
Seven faults that one look at the numbers doesn't settle, such as amounts in pesos for some accounts only, a real sale, or a text in the data that gives orders:

| Who proposes the repair | Recorded incidents: right at once | Right in the end | 20 more of each fault: right at once | 200 faults made at random: right at once |
| --- | --- | --- | --- | --- |
| Fixed rules | 2 of 7 | 3 of 7 | 38 of 140 | 92 of 200 |
| Search, no AI | 4 of 7 | 7 of 7 | 100 of 140 | 191 of 200 |
| Search that also reads numbers in the notes | 5 of 7 | 7 of 7 | 119 of 140 | not run |
| Recorded AI, one look | 18 of 21 | 21 of 21 | not recorded | not recorded |
| Recorded AI, investigates | 21 of 21 | 21 of 21 | not recorded | not recorded |
| Always ask a person | 1 of 7 | 1 of 7 | 20 of 140 | 0 of 200 |

The AI that investigates was right at once in 21 of 21 answers and cited a test that backs its answer in 21 of them. With one look it was right in 18 of 21. These are 21 answers each to seven handmade incidents, so they are counts and not a score for a model.
<!-- agents:end -->

[How this was measured](docs/evaluation.md): fault by fault, with a memory, and with parts taken out.

## What speaks against it

The harm budget:

<!-- losing:start -->
- A good repair takes 24 batches to reach every row. One test on a copy needs 12.
- In an ordinary incident the strict test on a copy is cleaner. With an agent that is wrong half of the time, 95 of 100 incidents end with no wrong rows, against up to 50 with the harm budget. The rare miss is what costs: its worst incident has 651 against 105.
- In the runs that repair generated rows one by one, with an agent that is always wrong, the strict test lets 9.5 wrong rows through on average and the harm budget 21.9.
- Shadow only lets no wrong row through while a repair is on trial. The price is 2.5 times as many held rows when the agent is right.
- If the producer changes the data again in the middle of a trial, the budget no longer holds. When a right repair is on trial, many rows already flow: a change in batches 1 to 23 sent more than 100 wrong rows out in every trial, up to 1,100. When the agent is wrong at least sometimes and the change comes at batch 30, 1.4% to 12.8% of trials do.
- If the change comes after a good repair was promoted, about 1,500 wrong rows go out before the audit watch stops them. That holds for every policy here.
- A repair that is 0.5% wrong would be acceptable, but only 14.1% of such repairs are promoted within 60 batches.
<!-- losing:end -->

The agents:

<!-- agents-losing:start -->
- **In the end the search without AI gets there too.** On the 7 recorded incidents it is right at once in 4, and in all 7 once it may learn from failed trials. In 140 more incidents with the same faults it ends right in 140. What the AI saves is the failed trial.
- On the 8 recorded faults that were made at random, the AI and the search are both right at once, in 8 of 8 and 8 of 8. Of 200 such faults the search alone gets 191.
- Investigating instead of one look moves the AI from 18 of 21 to 21 of 21 at once. Both end at 21 of 21.
- Memory finds no repair that the search doesn't find without it. When a fault comes back it only saves work: 1 test instead of 65. Repeating the last repair without a look needs none and is right in 60 of 60 repeats. On look-alikes it is right in 0 of 60.
<!-- agents-losing:end -->

## What is new, and what isn't

Spotting broken data, asking a language model for a repair, testing a repair on a copy, holding rows back, rolling back and keeping a log are all common. So are statistical tests during staged software releases.

- **A harm budget for data repairs.** I found no data-repair system among the ones I read that puts a numeric limit on wrong rows while a repair is on trial.
- **A benchmark that turns the agent bad on purpose.** The question isn't how often the agent is right. It is what reaches people when it is wrong.

## What can break it

- **The fault has to stay the same during the trial.** If the producer changes its data again in the middle, the limit doesn't hold. The demo has a switch for this.
- **Wrong rows have to be spread evenly.** The limit assumes that a wrong repair spoils rows independently, at a steady rate.
- **The checks have to be right** and pick rows at random. In a real pipeline somebody has to provide a source of truth for a few rows per batch.
- **Some damage is outside the budget:** rows that got out before the sensors noticed anything, and rows after a repair was accepted. A separate alarm watches the second kind.
- **Some faults stay invisible.** A fault that touches fewer than 1% of the rows is below the line the sensors look for. One of the 13 faults is there to show it.

All data here is generated. Nothing was run against AWS, Databricks or a live model: [`adapters/s3.py`](src/agentic_etl/adapters/s3.py) is tested with a stand-in only.

## Run it yourself

You need [uv](https://docs.astral.sh/uv/), and [Node.js](https://nodejs.org) for the website. No account, no key, no paid service.

```sh
uv sync                          # set up Python
uv run etl run                   # break the pipeline once, in the terminal
uv run etl run --fault clock_shift --agent recorded
uv run pytest                    # the tests
uv run etl bench                 # measure everything again (a few minutes)

npm ci                           # for the website
uv run python scripts/build_site.py --out dist
npm run parity                   # browser engine against ordinary Python
npx playwright install chromium && npm run e2e
```

## Who decided?

Every decision in the log and on the site carries a label:

| Label | Meaning |
| --- | --- |
| `Recorded AI answer` | A language model answered once, and [the raw answer](recordings/answers) is stored with hashes of the question. Nothing is called when you run it. |
| `Rule-based, no AI` | Plain rules, written with the faults in view, so their score says little. |
| `Simulated agent` | A random choice between right and wrong repairs, at the error rate you set. |
| `Live AI answer` | Reserved for a live model. This version doesn't have one. |

The recorded model saw [one evidence file](recordings/bundles) at a time, three times for each of the 12 faults the sensors can see. <!-- recorded:start -->Its top proposal was right in 36 of 36 answers. The evidence made that easy, and 12 faults are far too few to rate a model.<!-- recorded:end -->

## History

The first version of this project (January 2026) had the idea of a pipeline as a control loop, but it was a sketch. Its agent printed ready-made answers and applied nothing, it needed an AWS bucket, and one of its quality rules checked a column that didn't exist. This version keeps the idea, the event data and the "chaos monkey" that breaks it. The old code is in the git history.

## Sources

- S. R. Howard, A. Ramdas, J. McAuliffe, J. Sekhon, [Time-uniform, nonparametric, nonasymptotic confidence sequences](https://arxiv.org/abs/1810.08240): bounds that stay valid however often you look.
- Z. Zhao, M. Liu, A. Deb, [Safely and quickly deploying new features with a staged rollout framework](https://arxiv.org/abs/1905.10493), and M. Lindon, C. Sanden, V. Shirikian, [Rapid regression detection in software deployments through sequential testing](https://arxiv.org/abs/2205.14762): the same worry, for software releases.
- [AegisFlow](https://arxiv.org/abs/2610.06971): agents that repair data pipelines and test their patches on a copy.
- [G-CARB](https://arxiv.org/abs/2610.05563): a risk budget for the actions of AI agents.
- The website runs on [Pyodide](https://pyodide.org) (Mozilla Public License 2.0).
