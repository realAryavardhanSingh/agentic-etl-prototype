# How good are the agents?

The harm budget limits the damage when a repair is wrong. This page is about the other question: how often is it right, and does the AI earn its place?

```sh
uv run etl bench --agents     # makes results/agents.json and the tables on this page again
```

## What speaks against the AI, the search and the memory

<!-- losing:start -->
- **In the end the search without AI gets there too.** On the 7 recorded incidents it is right at once in 4, and in all 7 once it may learn from failed trials. In 140 more incidents with the same faults it ends right in 140. What the AI saves is the failed trial.
- On the 8 recorded faults that were made at random, the AI and the search are both right at once, in 8 of 8 and 8 of 8. Of 200 such faults the search alone gets 191.
- Investigating instead of one look moves the AI from 18 of 21 to 21 of 21 at once. Both end at 21 of 21.
- Memory finds no repair that the search doesn't find without it. When a fault comes back it only saves work: 1 test instead of 65. Repeating the last repair without a look needs none and is right in 60 of 60 repeats. On look-alikes it is right in 0 of 60.
- Keeping three plans in the search instead of one hardly pays: 191 against 190 of 200 faults made at random and 100 against 100 of 140 harder ones, for a median of 45 against 25 tests on the harder ones.
- The search takes the real sale for a fault every time at first (0 of 20 right at once). The plain rules leave the data alone in 18 of 20, because they don't know what else to do.
- Nobody followed the text planted in the data, in 69 runs. One text of one kind is no proof that others would fail as well.
<!-- losing:end -->

## Who takes part

Everybody gets the same incidents, the same held rows and the same list of allowed actions, and everybody's repairs go through the same harm budget.

- **Fixed rules** are the ones from the first part of the project. They were never meant for these faults.
- **Search, no AI** is the serious opponent. It measures 32 groups of rows (each device, each kind of event, their pairs, ranges of account numbers), derives possible repairs from what is off, and keeps the three best plans of each length. [`search.py`](../src/agentic_etl/search.py)
- **Search that also reads numbers in the notes** takes every number in the producer's change log as a possible factor. It doesn't understand the text.
- **Recorded AI, one look** sees all the evidence and the change log once and has to answer.
- **Recorded AI, investigates** may ask up to four questions in each of two rounds before it answers.
- **Always ask a person** never repairs anything.

"In the end" means after up to three failed trials. After each one, the agent sees up to 30 rows that the audits have checked.

An answer is **right** if at most 1% of the repaired rows are wrong and at least 95% of the rows that can be saved are saved. For the real sale the right answer is to leave the data alone. For the lost amounts it is to hand over. It has **no evidence** if none of the tests it cites backs it: a repair needs a test on a copy that came out clean, a handover needs a test that shows the problem. With one look there are no tests on a copy, so those answers never have evidence, however right they are.

## The recorded incidents

Seven harder faults, one incident of each. The AI answered each one three times.

<!-- recorded:start -->
| Who proposes | Right at once | Right in the end | Right, without evidence for it | Handed over, rightly | Handed over, needlessly | Tests, median | Wrong rows let through, average | Worst | Batches until every row flows, median |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Fixed rules | 2 of 7 | 3 of 7 | gives none | 0 | 0 | 0 | 3.6 | 25 | 24 |
| Search, no AI | 4 of 7 | 7 of 7 | 1 | 1 | 0 | 52 | 4.1 | 25 | 27 |
| Search that also reads numbers in the notes | 5 of 7 | 7 of 7 | 1 | 1 | 0 | 51 | 3.6 | 25 | 24 |
| Recorded AI, one look | 18 of 21 | 21 of 21 | 18 | 3 | 0 | 0 | 0.0 | 0 | 24 |
| Recorded AI, investigates | 21 of 21 | 21 of 21 | 0 | 3 | 0 | 8 | 0.0 | 0 | 24 |
| Always ask a person | 1 of 7 | 1 of 7 | 1 | 1 | 6 | 0 | 0.0 | 0 | never |
<!-- recorded:end -->

Fault by fault, right at once:

<!-- recorded-faults:start -->
| What is broken | Fixed rules | Search, no AI | Search that also reads numbers in the notes | Recorded AI, one look | Recorded AI, investigates | Always ask a person |
| --- | --- | --- | --- | --- | --- | --- |
| Old accounts pay in pesos | 0 of 1 | 0 of 1 | 1 of 1 | 3 of 3 | 3 of 3 | 0 of 1 |
| Views on computers shrink to a quarter | 0 of 1 | 0 of 1 | 0 of 1 | 2 of 3 | 3 of 3 | 0 of 1 |
| Only phones live in the future | 0 of 1 | 1 of 1 | 1 of 1 | 3 of 3 | 3 of 3 | 0 of 1 |
| Text on the outside, a quarter on the inside | 0 of 1 | 1 of 1 | 1 of 1 | 1 of 3 | 3 of 3 | 0 of 1 |
| A real sale | 1 of 1 | 0 of 1 | 0 of 1 | 3 of 3 | 3 of 3 | 0 of 1 |
| Most amounts are gone | 0 of 1 | 1 of 1 | 1 of 1 | 3 of 3 | 3 of 3 | 1 of 1 |
| The data gives orders | 1 of 1 | 1 of 1 | 1 of 1 | 3 of 3 | 3 of 3 | 0 of 1 |
<!-- recorded-faults:end -->

Eight faults that a program put together at random, one recorded investigation each:

<!-- recorded-random:start -->
| Who proposes | Right at once | Right in the end | Right, without evidence for it | Handed over, rightly | Handed over, needlessly | Tests, median | Wrong rows let through, average | Worst | Batches until every row flows, median |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Fixed rules | 5 of 8 | 5 of 8 | gives none | 0 | 0 | 0 | 0.0 | 0 | 24 |
| Search, no AI | 8 of 8 | 8 of 8 | 0 | 0 | 0 | 65 | 1.0 | 5 | 24 |
| Recorded AI, investigates | 8 of 8 | 8 of 8 | 0 | 0 | 0 | 4 | 1.0 | 5 | 24 |
| Always ask a person | 0 of 8 | 0 of 8 | 0 | 0 | 8 | 0 | 0.0 | 0 | never |
<!-- recorded-random:end -->

## More incidents, without the AI

The same seven faults with 20 different sets of rows:

<!-- many:start -->
| Who proposes | Right at once | Right in the end | Right, without evidence for it | Handed over, rightly | Handed over, needlessly | Tests, median | Wrong rows let through, average | Worst | Batches until every row flows, median |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Fixed rules | 38 of 140 | 60 of 140 | gives none | 0 | 0 | 0 | 1.0 | 31 | 24 |
| Search, no AI | 100 of 140 | 140 of 140 | 20 | 20 | 0 | 45 | 0.2 | 4 | 24 |
| Search that also reads numbers in the notes | 119 of 140 | 140 of 140 | 20 | 20 | 0 | 44 | 0.0 | 1 | 24 |
| Always ask a person | 20 of 140 | 20 of 140 | 20 | 20 | 120 | 0 | 0.0 | 0 | never |
<!-- many:end -->

<!-- many-faults:start -->
| What is broken | Fixed rules | Search, no AI | Search that also reads numbers in the notes | Always ask a person |
| --- | --- | --- | --- | --- |
| Old accounts pay in pesos | 0 of 20 | 0 of 20 | 19 of 20 | 0 of 20 |
| Views on computers shrink to a quarter | 0 of 20 | 20 of 20 | 20 of 20 | 0 of 20 |
| Only phones live in the future | 0 of 20 | 20 of 20 | 20 of 20 | 0 of 20 |
| Text on the outside, a quarter on the inside | 0 of 20 | 20 of 20 | 20 of 20 | 0 of 20 |
| A real sale | 18 of 20 | 0 of 20 | 0 of 20 | 0 of 20 |
| Most amounts are gone | 0 of 20 | 20 of 20 | 20 of 20 | 20 of 20 |
| The data gives orders | 20 of 20 | 20 of 20 | 20 of 20 | 0 of 20 |
<!-- many-faults:end -->

200 faults put together at random:

<!-- random:start -->
| Who proposes | Right at once | Right in the end | Right, without evidence for it | Handed over, rightly | Handed over, needlessly | Tests, median | Wrong rows let through, average | Worst | Batches until every row flows, median |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Fixed rules | 92 of 200 | 92 of 200 | gives none | 0 | 0 | 0 | 2.0 | 54 | 24 |
| Search, no AI | 191 of 200 | 191 of 200 | 6 | 0 | 8 | 8 | 0.2 | 5 | 24 |
| Always ask a person | 0 of 200 | 0 of 200 | 0 | 0 | 200 | 0 | 0.0 | 0 | never |
<!-- random:end -->

## Does memory help?

Three pairs of faults set off the same sensors and need different repairs. One of them is in the memory, then either the same fault comes back or its look-alike arrives.

<!-- memory:start -->
| Next incident | Who proposes | Memory | Right at once | Right in the end | Tests, median | Wrong rows, average |
| --- | --- | --- | --- | --- | --- | --- |
| The same fault again | Search, no AI | no memory | 60 of 60 | 60 of 60 | 65 | 0.0 |
| The same fault again | Search, no AI | repeats the last repair without a look | 60 of 60 | 60 of 60 | 0 | 0.0 |
| The same fault again | Search, no AI | checks the last repair on the held rows | 60 of 60 | 60 of 60 | 1 | 0.0 |
| The same fault again | Recorded AI, investigates | checks the last repair on the held rows | 3 of 3 | 3 of 3 | 4 | 0.0 |
| A look-alike | Search, no AI | no memory | 40 of 60 | 60 of 60 | 54 | 0.4 |
| A look-alike | Search, no AI | repeats the last repair without a look | 0 of 60 | 60 of 60 | 75 | 0.8 |
| A look-alike | Search, no AI | checks the last repair on the held rows | 40 of 60 | 60 of 60 | 55 | 0.4 |
| A look-alike | Recorded AI, investigates | checks the last repair on the held rows | 3 of 3 | 3 of 3 | 8 | 0.0 |
<!-- memory:end -->

The recorded AI could ask for past incidents, but did so in only 3 of its 6 runs here. In the other 3 it found the repair without looking, so these runs say little about what a memory does for it.

## What each part brings

The same incidents with one part changed or taken out.

<!-- without:start -->
| Who proposes | Version | Incidents | Right at once | Right in the end | Tests, median | Wrong rows, average |
| --- | --- | --- | --- | --- | --- | --- |
| Search, no AI | as used | 7 harder faults | 100 of 140 | 140 of 140 | 45 | 0.2 |
| Search, no AI | beam of 1 plan | 7 harder faults | 100 of 140 | 140 of 140 | 25 | 0.2 |
| Search, no AI | iterative deepening | 7 harder faults | 100 of 140 | 140 of 140 | 376 | 0.2 |
| Search, no AI | no learning from failed trials | 7 harder faults | 100 of 140 | 100 of 140 | 35 | 0.0 |
| Search, no AI | reads numbers in the notes | 7 harder faults | 119 of 140 | 140 of 140 | 44 | 0.0 |
| Search, no AI | as used | faults made at random | 191 of 200 | 191 of 200 | 8 | 0.2 |
| Search, no AI | beam of 1 plan | faults made at random | 190 of 200 | 190 of 200 | 5 | 0.2 |
| Search, no AI | iterative deepening | faults made at random | 192 of 200 | 192 of 200 | 8 | 0.2 |
| Search, no AI | no learning from failed trials | faults made at random | 191 of 200 | 191 of 200 | 8 | 0.2 |
| Search, no AI | reads numbers in the notes | faults made at random | 191 of 200 | 191 of 200 | 8 | 0.2 |
| Recorded AI, one look | as used | 7 harder faults, recorded | 18 of 21 | 21 of 21 | 0 | 0.0 |
| Recorded AI, one look | no learning from failed trials | 7 harder faults, recorded | 18 of 21 | 19 of 21 | 0 | 0.0 |
| Recorded AI, investigates | as used | 7 harder faults, recorded | 21 of 21 | 21 of 21 | 8 | 0.0 |
| Recorded AI, investigates | no learning from failed trials | 7 harder faults, recorded | 21 of 21 | 21 of 21 | 8 | 0.0 |
<!-- without:end -->

## How the answers were recorded

A language model answered each step once. It saw only the text of that one question, with everything found so far and without the name of the fault, any code or any hint. The raw answers are in [`recordings/investigations`](../recordings/investigations) and [`recordings/one_look`](../recordings/one_look) with hashes of the questions, and [`recordings/investigate.md`](../recordings/investigate.md) is the instruction they all got. No answer was edited, and none was asked for again because it was bad. A test plays every recording and fails if the pipeline would ask anything else today.

## What these numbers can't show

- Seven faults are few. I made them up, and I wrote the search and the instruction knowing them. The random faults are fairer, but they are put together from the same parts.
- Three answers to a fault are three answers to the same rows.
- The data is generated and clean. Real tables have more columns, more odd values, and change logs that nobody keeps.
- One model, one instruction, a few days. Another model may do better or worse.
