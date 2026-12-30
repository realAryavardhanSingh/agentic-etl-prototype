# Self-Healing Data Pipeline with an AI Repair Agent and Human Handoff

[![CI](https://github.com/realAryavardhanSingh/agentic-etl-prototype/actions/workflows/ci.yml/badge.svg)](https://github.com/realAryavardhanSingh/agentic-etl-prototype/actions/workflows/ci.yml)

A data pipeline that repairs itself: an AI agent investigates and proposes the repair, and a **harm budget** limits how many wrong rows can reach anyone while that repair is on trial. When the agent is stuck, a person takes over.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/demo-dark.png">
  <img src="docs/img/demo.png" alt="The demo after a run with an agent that is always wrong. On the left, the harm budget let 66 wrong rows through, drawn as crosses inside an outlined block of 100. On the right, one test on a copy let 620 through, which fills the block and spills over into six more.">
</picture>

## What it does

A shop changes something in its data and tells nobody. Say, old accounts are suddenly billed in pesos.

1. **Notice.** Sensors see that the numbers look wrong and stop the stream. Every row is held.
2. **Investigate.** The agent asks a few typed questions about the held rows, keeps a list of suspects and rules them out with tests. Then it picks a repair from a short, fixed list. It never writes code.
3. **Try a little.** The controller lets a few repaired rows through, has a random sample checked, and opens further only as fast as the checks allow. A bad repair is thrown out and its rows are taken back.
4. **Learn or hand over.** After a rejection the agent looks again at the rows that were checked. If three repairs fail, or there is none, a person gets a report and decides. The person's repair goes on trial too.
5. **Remember.** A repair that passed its trial is remembered. Next time it is one more suspect to check, not an answer.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/case-dark.png">
  <img src="docs/img/case.png" alt="The case board of one recorded investigation. Accounts 1000 to 3999 are at 17 to 19 times the usual amount. After 4 tests one suspect is supported, a foreign currency for a group of users, and two are ruled out. The answer: multiply amount by 0.057971 where user_id is below 4000.">
</picture>

The site isn't switched on yet; run it locally with these two commands (after the [set-up](#run-it-yourself)):

```sh
uv run python scripts/build_site.py --out dist
python3 -m http.server 8000 --directory dist
```

Then open <http://localhost:8000>. It starts with three stories: the AI works it out, the agent is wrong on purpose, and you're on call. The page runs the same Python code as the tests, in your browser.

## Results

### Does the harm budget hold?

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

Most of the parts are known. Agents that repair data pipelines and test their patches on a copy exist [[4](#references)], and so do products that investigate, test on a copy and ask a person for approval [[5](#references)]. Watching a staged release with statistics that may be read at any time is common for software [[2](#references), [3](#references)], and there is a risk budget for the actions of AI agents [[6](#references)]. Past incidents have been used as evidence for new ones [[7](#references)].

- **A harm budget for data repairs.** I found no data-repair system among the ones I read that puts a numeric limit on wrong rows while a repair is on trial. The bound behind it is a confidence sequence [[1](#references)].
- **Investigation, memory and handoff under one limit.** Whatever the agent finds, remembers or learns, and whatever the person decides, goes through the same kind of trial.
- **A benchmark that turns the agent bad on purpose,** and an opponent without AI. The question isn't only how often the agent is right. It is what reaches people when it is wrong.

These works shaped the design:

- An investigation goes from suspects to tests, as engineers are taught to do it [[8](#references)]. Language models tend to stall or to stick to an early guess [[9](#references)], so there are only two rounds, and a suspect is closed with a test. A right diagnosis without evidence is a known problem [[10](#references)], so the evaluation counts it.
- A search looks several plans ahead, as others have done with a model's own thoughts [[11](#references)]. Here it is the opponent without AI.
- Testing and repairing are both ways to learn what is broken [[12](#references)]. A trial does both.
- The memory follows the cycle of case-based reasoning [[13](#references)]. Agents tend to repeat what a similar memory says [[14](#references)], and a memory can be poisoned [[15](#references)], so a remembered repair has to pass the tests again.
- Models differ in when they hand over [[16](#references)], so the pipeline hands over after three failures whatever the model thinks. The report has the form of a blameless postmortem [[17](#references)]. The suggestion stays hidden until you ask for it, because people follow a machine's advice less blindly if they have to think before they see it [[18](#references)].
- Each action has a contract: what it needs and what it may touch [[19](#references)]. The scorecard uses an error budget policy [[20](#references)].
- Text in the data can carry orders, and agents can fall for them [[21](#references)]. An agent that can only choose from a fixed list has little to misuse [[22](#references)].

## What can break it

- **The fault has to stay the same during the trial.** If the producer changes its data again in the middle, the limit doesn't hold. The demo has a switch for this.
- **Wrong rows have to be spread evenly.** The limit assumes that a wrong repair spoils rows independently, at a steady rate.
- **The checks have to be right** and pick rows at random. In a real pipeline somebody has to provide a source of truth for a few rows per batch.
- **Some damage is outside the budget:** rows that got out before the sensors noticed anything, and rows after a repair was accepted. A separate alarm watches the second kind.
- **A person's decision opens a second budget.** One incident can then cost up to 200 wrong rows.
- **Some faults stay invisible.** A fault that touches fewer than 1% of the rows is below the line the sensors look for. One of the 13 simpler faults is there to show it.

All data here is generated. Nothing was run against AWS, Databricks or a live model: [`adapters/s3.py`](src/agentic_etl/adapters/s3.py) is tested with a stand-in only.

## Run it yourself

You need [uv](https://docs.astral.sh/uv/), and [Node.js](https://nodejs.org) for the website. No account, no key, no paid service.

```sh
uv sync                          # set up Python
uv run etl run                   # break the pipeline once, in the terminal
uv run etl run --fault pesos_old_accounts --agent recorded
uv run etl run --fault most_missing --agent search
uv run pytest                    # the tests
uv run etl bench                 # measure the harm budget again (a few minutes)
uv run etl bench --agents        # and the agents (about ten minutes)
uv run etl scorecard --all

npm ci                           # for the website
uv run python scripts/build_site.py --out dist
npm run parity                   # browser engine against ordinary Python
npx playwright install chromium && npm run e2e
```

## Who decided?

Every decision in the log and on the site carries a label:

| Label | Meaning |
| --- | --- |
| `Recorded AI answer` | A language model answered once, and the raw answer is stored with hashes of the question ([one look](recordings/answers), [investigations](recordings/investigations)). Nothing is called when you run it. |
| `Search, no AI` | A beam search over repairs, guided by statistics of the rows. |
| `Rule-based, no AI` | Plain rules, written with the simpler faults in view, so their score says little. |
| `Simulated agent` | A random choice between right and wrong repairs, at the error rate you set. |
| `Decided by a person` | What somebody chose after a handoff. |
| `Live AI answer` | Reserved for a live model. This version doesn't have one. |

For the 12 simpler faults that the sensors can see, the recorded model saw [one evidence file](recordings/bundles) at a time, three times each. <!-- recorded:start -->Its top proposal was right in 36 of 36 answers. The evidence made that easy, and 12 faults are far too few to rate a model.<!-- recorded:end -->

## How it is documented

- [How it works](docs/how-it-works.md): the maths, the proof sketch, the assumptions, and how the agent, the memory and the search work.
- [Architecture](docs/architecture.md): the parts, the states and one incident, as diagrams.
- [Evaluation](docs/evaluation.md): how good the agents are, and what the numbers can't show.
- [Decisions](docs/adr/README.md): eight of them, each with what was given up.
- [Threat model](docs/threat-model.md): what an attacker could write into the data, and what happens then.

This is the second version of the project. The one from January 2026 was a sketch: its agent printed ready-made answers and applied nothing. The idea of a pipeline as a control loop, the event data and the "chaos monkey" that breaks it come from there, and the old code is in the git history. The website runs on [Pyodide](https://pyodide.org) (Mozilla Public License 2.0).

## References

1. S. R. Howard, A. Ramdas, J. McAuliffe, J. Sekhon, [Time-uniform, nonparametric, nonasymptotic confidence sequences](https://arxiv.org/abs/1810.08240), 2018.
2. Z. Zhao, M. Liu, A. Deb, [Safely and Quickly Deploying New Features with a Staged Rollout Framework Using Sequential Test and Adaptive Experimental Design](https://arxiv.org/abs/1905.10493), 2019.
3. M. Lindon, C. Sanden, V. Shirikian, [Rapid Regression Detection in Software Deployments through Sequential Testing](https://arxiv.org/abs/2205.14762), 2022.
4. M. B. Awan, Z. Hussain, A. Shahid, [AegisFlow: A Multi-Agent Agentic AI Framework for Autonomous Remediation and Self-Healing in Fragile Data Ecosystems](https://arxiv.org/abs/2610.06971), 2026.
5. A. Monahan, [Your Data Pipelines Should Fix Themselves](https://motherduck.com/blog/your-data-pipelines-should-fix-themselves/), MotherDuck blog, 2026.
6. Z. Yu, V. Partovi Nia, Y. Gu, M. Asgharian, [G-CARB: Graph-Localized Conformal Agent Risk Budget for Compositional Harm](https://arxiv.org/abs/2610.05563), 2026.
7. Y. Chen et al., [Automatic Root Cause Analysis via Large Language Models for Cloud Incidents](https://arxiv.org/abs/2305.15778), 2023.
8. C. Jones, [Effective Troubleshooting](https://sre.google/sre-book/effective-troubleshooting/), in *Site Reliability Engineering*, O'Reilly, 2016.
9. E. Riddell et al., [Stalled, Biased, and Confused: Uncovering Reasoning Failures in LLMs for Cloud-Based Root Cause Analysis](https://arxiv.org/abs/2601.22208), 2026.
10. T. S. T. Kwok, X. Lin, Y. Luo, [DataTrace: Benchmarking Data Agents for Evidence-Grounded Root-Cause Localization](https://arxiv.org/abs/2611.18926), 2026.
11. S. Yao et al., [Tree of Thoughts: Deliberate Problem Solving with Large Language Models](https://arxiv.org/abs/2305.10601), 2023.
12. J. S. Breese, D. Heckerman, [Decision-Theoretic Troubleshooting: A Framework for Repair and Experiment](https://arxiv.org/abs/1302.3563), 1996.
13. A. Aamodt, E. Plaza, [Case-Based Reasoning: Foundational Issues, Methodological Variations, and System Approaches](https://doi.org/10.3233/AIC-1994-7104), *AI Communications* 7(1), 1994.
14. Z. Xiong et al., [How Memory Management Impacts LLM Agents: An Empirical Study of Experience-Following Behavior](https://arxiv.org/abs/2505.16067), 2025.
15. S. S. Srivastava, H. He, [MemoryGraft: Persistent Compromise of LLM Agents via Poisoned Experience Retrieval](https://arxiv.org/abs/2512.16962), 2025.
16. M. DosSantos DiSorbo, H. Ju, [Act or Escalate? Evaluating Escalation Behavior in Automation with Language Models](https://arxiv.org/abs/2604.08588), 2026.
17. J. Lunney, S. Lueder, [Postmortem Culture: Learning from Failure](https://sre.google/sre-book/postmortem-culture/), in *Site Reliability Engineering*, O'Reilly, 2016.
18. Z. Buçinca, M. B. Malaya, K. Z. Gajos, [To Trust or to Think: Cognitive Forcing Functions Can Reduce Overreliance on AI in AI-assisted Decision-making](https://arxiv.org/abs/2102.09692), 2021.
19. B. Meyer, [Applying "Design by Contract"](https://doi.org/10.1109/2.161279), *IEEE Computer* 25(10), 1992.
20. S. Thurgood, [Example Error Budget Policy](https://sre.google/workbook/error-budget-policy/), in *The Site Reliability Workbook*, O'Reilly, 2018.
21. Q. Zhan, Z. Liang, Z. Ying, D. Kang, [InjecAgent: Benchmarking Indirect Prompt Injections in Tool-Integrated Large Language Model Agents](https://arxiv.org/abs/2403.02691), 2024.
22. L. Beurer-Kellner et al., [Design Patterns for Securing LLM Agents against Prompt Injections](https://arxiv.org/abs/2506.08837), 2025.
