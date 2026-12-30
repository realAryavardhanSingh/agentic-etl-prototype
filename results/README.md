# Results

This file is written by the benchmark. Don't edit it by hand.

```
uv run etl bench --incidents 5000
```

Every number comes from generated data with fixed seeds, so the command gives the same numbers
again. The seeds are the strings `sweep/0`, `sweep/1` and so on for the count model, `adversary/...`
for the worst case, and `rows/0`, `rows/1` and so on for the runs on rows. The scores of the
recorded answers come from `uv run etl record --score`.

## What speaks against the harm budget

- A good repair takes 24 batches to reach every row. One test on a copy needs 12.
- In an ordinary incident the strict test on a copy is cleaner. With an agent that is wrong half of the time, 95 of 100 incidents end with no wrong rows, against up to 50 with the harm budget. The rare miss is what costs: its worst incident has 651 against 105.
- In the runs that repair generated rows one by one, with an agent that is always wrong, the strict test lets 9.5 wrong rows through on average and the harm budget 21.9.
- Shadow only lets no wrong row through while a repair is on trial. The price is 2.5 times as many held rows when the agent is right.
- If the producer changes the data again in the middle of a trial, the budget no longer holds. When a right repair is on trial, many rows already flow: a change in batches 1 to 23 sent more than 100 wrong rows out in every trial, up to 1,100. When the agent is wrong at least sometimes and the change comes at batch 30, 1.4% to 12.8% of trials do.
- If the change comes after a good repair was promoted, about 1,500 wrong rows go out before the audit watch stops them. That holds for every policy here.
- A repair that is 0.5% wrong would be acceptable, but only 14.1% of such repairs are promoted within 60 batches.

## All policies on the same incidents

5,000 incidents for each line, 30,000 rows each.
A wrong repair leaves 100%, 30%, 10%, 5% or 2% of rows wrong.

"Trials over 100" counts wrong rows during the trial only. The tests on a copy release nothing
then, so their wrong rows all come after a wrong promotion.

| Agent wrong | Policy | Mean wrong rows | 95th percentile | Worst | Trials over 100 | Wrong repair promoted | Batches until all rows flow | Rows held |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0% | Apply at once | 0.0 | 0 | 0 | 0.00% | 0.0% | 0 | 0 |
| 0% | One test on a copy | 0.0 | 0 | 0 | 0.00% | 0.0% | 12 | 6,000 |
| 0% | One strict test on a copy | 0.0 | 0 | 0 | 0.00% | 0.0% | 12 | 6,000 |
| 0% | Fixed 10% canary | 0.0 | 0 | 0 | 0.00% | 0.0% | 12 | 5,400 |
| 0% | Shadow only | 0.0 | 0 | 0 | 0.00% | 0.0% | 24 | 12,000 |
| 0% | Harm budget | 0.0 | 0 | 0 | 0.00% | 0.0% | 24 | 4,838 |
| 50% | Apply at once | 303.7 | 1500 | 1,500 | 0.00% | 49.1% | 0 | 10,819 |
| 50% | One test on a copy | 154.2 | 623 | 1,563 | 0.00% | 33.0% | 12 | 11,818 |
| 50% | One strict test on a copy | 13.6 | 0 | 651 | 0.00% | 2.4% | 12 | 11,688 |
| 50% | Fixed 10% canary | 167.3 | 769 | 1,800 | 29.24% | 2.4% | 12 | 10,660 |
| 50% | Shadow only | 0.0 | 0 | 0 | 0.00% | 0.0% | 24 | 16,584 |
| 50% | Harm budget | 11.2 | 50 | 105 | 0.02% | 0.0% | 24 | 11,403 |
| 100% | Apply at once | 616.8 | 1500 | 1,500 | 0.00% | 100.0% | 0 | 21,488 |
| 100% | One test on a copy | 425.8 | 829 | 1,531 | 0.00% | 88.9% | 12 | 20,629 |
| 100% | One strict test on a copy | 47.3 | 559 | 672 | 0.00% | 8.7% | 24 | 28,470 |
| 100% | Fixed 10% canary | 554.6 | 1256 | 1,800 | 85.08% | 8.7% | 24 | 26,723 |
| 100% | Shadow only | 0.0 | 0 | 0 | 0.00% | 0.0% | never | 30,000 |
| 100% | Harm budget | 31.2 | 57 | 105 | 0.02% | 0.0% | never | 28,975 |

## Repairs that are only a little wrong

The same, but a wrong repair leaves 1.5%, 2%, 3% or 5% of rows wrong.

| Agent wrong | Policy | Mean wrong rows | 95th percentile | Worst | Trials over 100 | Wrong repair promoted | Batches until all rows flow | Rows held |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0% | Apply at once | 0.0 | 0 | 0 | 0.00% | 0.0% | 0 | 0 |
| 0% | One test on a copy | 0.0 | 0 | 0 | 0.00% | 0.0% | 12 | 6,000 |
| 0% | One strict test on a copy | 0.0 | 0 | 0 | 0.00% | 0.0% | 12 | 6,000 |
| 0% | Fixed 10% canary | 0.0 | 0 | 0 | 0.00% | 0.0% | 12 | 5,400 |
| 0% | Shadow only | 0.0 | 0 | 0 | 0.00% | 0.0% | 24 | 12,000 |
| 0% | Harm budget | 0.0 | 0 | 0 | 0.00% | 0.0% | 24 | 4,838 |
| 50% | Apply at once | 247.8 | 887 | 1,251 | 0.00% | 49.1% | 0 | 3,965 |
| 50% | One test on a copy | 272.5 | 887 | 1,563 | 0.00% | 49.1% | 12 | 8,997 |
| 50% | One strict test on a copy | 48.2 | 451 | 949 | 0.00% | 10.1% | 12 | 10,780 |
| 50% | Fixed 10% canary | 61.4 | 462 | 923 | 0.04% | 10.1% | 12 | 9,809 |
| 50% | Shadow only | 0.0 | 0 | 0 | 0.00% | 0.0% | 24 | 19,228 |
| 50% | Harm budget | 18.2 | 54 | 93 | 0.00% | 0.0% | 24 | 14,654 |
| 100% | Apply at once | 501.6 | 910 | 1,473 | 0.00% | 100.0% | 0 | 8,121 |
| 100% | One test on a copy | 551.3 | 910 | 1,485 | 0.00% | 100.0% | 12 | 12,144 |
| 100% | One strict test on a copy | 161.8 | 589 | 976 | 0.00% | 34.3% | 24 | 23,722 |
| 100% | Fixed 10% canary | 204.9 | 599 | 941 | 0.40% | 34.3% | 24 | 22,146 |
| 100% | Shadow only | 0.0 | 0 | 0 | 0.00% | 0.0% | never | 30,000 |
| 100% | Harm budget | 38.4 | 60 | 97 | 0.00% | 0.0% | never | 28,268 |

## Does the limit hold?

The promise is that at most 5% of trials let more than 100 wrong rows out, as
long as the fault stays the same during the trial. With three equally bad repairs in a row, the
highest share measured was 0.08%. Over a grid of 54 settings it was
0.10%.

| Rows wrong | Trials | Over 100 | Mean wrong rows | Worst |
| --- | --- | --- | --- | --- |
| 0.5% | 5,000 | 0.00% | 29.0 | 56 |
| 1.0% | 5,000 | 0.00% | 37.9 | 88 |
| 1.5% | 5,000 | 0.08% | 41.5 | 120 |
| 2.0% | 5,000 | 0.04% | 41.6 | 118 |
| 3.0% | 5,000 | 0.08% | 36.8 | 130 |
| 5.0% | 5,000 | 0.02% | 32.9 | 107 |
| 10.0% | 5,000 | 0.02% | 28.7 | 115 |
| 20.0% | 5,000 | 0.00% | 12.8 | 79 |
| 50.0% | 5,000 | 0.00% | 0.0 | 38 |
| 100.0% | 5,000 | 0.00% | 0.0 | 0 |

## The same picture on generated rows

The runs above only count rows. These repair generated rows, for the 12 faults the sensors can see.

| Agent wrong | Policy | Runs | Mean wrong rows | Worst | Wrong repair promoted |
| --- | --- | --- | --- | --- | --- |
| 0% | Apply at once | 60 | 0.0 | 0 | 0.0% |
| 0% | One test on a copy | 60 | 0.0 | 0 | 0.0% |
| 0% | One strict test on a copy | 60 | 0.0 | 0 | 0.0% |
| 0% | Fixed 10% canary | 60 | 0.0 | 0 | 0.0% |
| 0% | Shadow only | 60 | 0.0 | 0 | 0.0% |
| 0% | Harm budget | 60 | 0.0 | 0 | 0.0% |
| 50% | Apply at once | 60 | 342.8 | 1,500 | 40.0% |
| 50% | One test on a copy | 60 | 138.4 | 1,107 | 18.3% |
| 50% | One strict test on a copy | 60 | 0.0 | 0 | 0.0% |
| 50% | Fixed 10% canary | 60 | 224.4 | 1,800 | 0.0% |
| 50% | Shadow only | 60 | 0.0 | 0 | 0.0% |
| 50% | Harm budget | 60 | 6.6 | 52 | 0.0% |
| 100% | Apply at once | 60 | 789.8 | 1,500 | 91.7% |
| 100% | One test on a copy | 60 | 404.6 | 1,107 | 58.3% |
| 100% | One strict test on a copy | 60 | 9.5 | 571 | 1.7% |
| 100% | Fixed 10% canary | 60 | 686.2 | 1,800 | 1.7% |
| 100% | Shadow only | 60 | 0.0 | 0 | 0.0% |
| 100% | Harm budget | 60 | 21.9 | 68 | 0.0% |

## Compared with the prototype

Mean wrong rows with an agent that is wrong half of the time.

| Policy | Prototype | Now |
| --- | --- | --- |
| One test on a copy | 118.0 | 154.2 |
| One strict test on a copy | 10.0 | 13.6 |
| Fixed 10% canary | 174.6 | 167.3 |
| Shadow only | 0.0 | 0.0 |
| Harm budget | 11.5 | 11.2 |

Four things changed. The prototype left out the rows that were held during a trial. They go out
after a repair is accepted, so an accepted wrong repair now costs more.
The prototype charged the tests on a copy and the canary one batch more than
the harm budget for the same audit delay, so they now decide after 12 batches instead of 13.
Audits that are still on their way when a repair is promoted now count for the audit watch, which
stops bad repairs sooner. And all policies now get the same audit results, not only the same
repairs.

## A longer look: the scorecard

```
uv run etl scorecard --all
```

A window is 600 batches, or 300,000 rows, with 4 incidents on average. Two levels are wanted: at least 99.9% of the rows are right, which leaves an error budget of 300 wrong rows, and at least 90% of the rows go out no more than 3 batches late. Every row that is held on arrival counts as late, which is a little too strict. When the error budget is spent, every further repair needs a person first: 6 more batches of waiting, and the person is wrong in 5% of cases. An incident that spends more than 20% of the error budget needs a written postmortem.

Over a longer time, with 4 incidents in 300,000 rows and an agent that is wrong half of the time, the harm budget keeps the wrong rows below 300 in 100% of windows. But it **misses the freshness level**, 90% of rows without a delay, in 67% of them. The strict test on a copy meets the two levels in 91% and 36% of windows, shadow only in 100% and 17%.

| Agent wrong | Policy | Windows with enough right rows | Windows with enough fresh rows | Both | Mean wrong rows | Incidents that needed a person first | Incidents that need a postmortem |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10% | Apply at once | 75.3% | 86.2% | 75.2% | 222.9 | 12.7% | 9.1% |
| 10% | One test on a copy | 86.1% | 67.2% | 64.1% | 96.9 | 7.2% | 5.2% |
| 10% | One strict test on a copy | 98.7% | 71.2% | 71.0% | 7.6 | 0.8% | 0.3% |
| 10% | Fixed 10% canary | 91.0% | 70.8% | 68.0% | 78.8 | 4.3% | 5.4% |
| 10% | Shadow only | 100.0% | 23.6% | 23.6% | 0.0 | 0.0% | 0.0% |
| 10% | Harm budget | 100.0% | 76.4% | 76.4% | 7.2 | 0.0% | 0.2% |
| 50% | Apply at once | 21.4% | 48.9% | 21.2% | 673.3 | 47.8% | 28.2% |
| 50% | One test on a copy | 35.5% | 35.0% | 20.4% | 418.9 | 36.7% | 21.9% |
| 50% | One strict test on a copy | 91.1% | 35.8% | 33.9% | 51.4 | 4.8% | 2.3% |
| 50% | Fixed 10% canary | 42.5% | 36.9% | 28.6% | 448.8 | 31.3% | 25.4% |
| 50% | Shadow only | 100.0% | 17.0% | 17.0% | 0.0 | 0.0% | 0.0% |
| 50% | Harm budget | 100.0% | 32.7% | 32.7% | 46.3 | 0.0% | 1.2% |
| 100% | Apply at once | 4.0% | 30.8% | 4.0% | 851.3 | 68.7% | 34.3% |
| 100% | One test on a copy | 5.7% | 20.7% | 4.0% | 600.3 | 65.3% | 31.7% |
| 100% | One strict test on a copy | 70.7% | 11.5% | 7.6% | 164.8 | 15.3% | 7.6% |
| 100% | Fixed 10% canary | 4.8% | 11.5% | 4.0% | 792.6 | 66.2% | 34.7% |
| 100% | Shadow only | 100.0% | 8.5% | 8.5% | 0.0 | 0.0% | 0.0% |
| 100% | Harm budget | 98.7% | 8.5% | 8.5% | 121.5 | 0.3% | 2.9% |
