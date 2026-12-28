# How it works

The pipeline is a control loop. Sensors watch the data, an agent proposes repairs, and a controller decides how many rows a repair may touch. The controller doesn't trust the agent. It doesn't even ask how good the agent is.

The settings below are in [`params.py`](../src/agentic_etl/params.py).

## One incident

Rows arrive in batches of 500. When the sensors find something, the stream stops and every row is held.

| State | What happens |
| --- | --- |
| `healthy` | All rows flow. 30 random rows per batch are checked against the truth. |
| `trial` | A repair is on trial. Some rows go out, the rest are held. Checks arrive 3 batches late. |
| `replaying` | The repair was accepted. New rows flow, and held rows follow. |
| `escalated` | Three repairs failed, or time ran out. Everything is held until a person decides. |

A repair is a list of actions from [`repairs.py`](../src/agentic_etl/repairs.py), such as "multiply this column by this number" or "rename this column". Anything else in an agent's answer is refused. Rows that break the contract after the repair are held for every policy.

## The harm budget

For the repair on trial, let

- θ be the unknown share of wrong rows it leaves, among the rows that meet the contract afterwards,
- R the rows released under it so far,
- U the highest value of θ that the checks still allow.

The controller keeps

    room = 75 − (closed accounts) − R · U

at or above zero. In each batch it does this:

1. Add the checks that have arrived, and update U and the matching lower bound L. U never goes up.
2. If L is above 1%, reject the repair. Its rows are taken back, and its account is closed at R · U. The next repair starts with an empty account but with less room.
3. If U is at most 1%, accept the repair.
4. Otherwise release `0.5 · room / U` rows, picked at random. Before the first check arrives, release nothing.

U comes from a *confidence sequence*: a bound that holds at all times at once, so the controller may look after every batch and act on what it sees. An ordinary confidence interval would lose its meaning that way. The code is in [`evidence.py`](../src/agentic_etl/evidence.py), and the controller in [`budget.py`](../src/agentic_etl/budget.py).

## Why the limit holds

The claim: **a trial lets more than 100 wrong rows out with probability at most 5%, whatever the agent proposes.** It rests on the assumptions in the next section.

**Step 1: the bound on the rate.** Each of the three repairs gets a confidence sequence with error 0.025 / 3. So with probability at least 97.5%, θ ≤ U holds for all repairs at all times. When it does, the sum of θ · R over the repairs, call it A, never exceeds 75, because the controller keeps the sum of R · U below that.

**Step 2: from the rate to a count.** A is the number of wrong rows to *expect*. The actual number W can be higher by bad luck. How many rows go out depends on earlier checks, so a plain binomial tail doesn't apply. This does: for any λ > 0,

    M = exp(λ · W − (e^λ − 1) · A)

can only shrink on average with each released row, because a row that is wrong with probability θ multiplies the first part by at most exp(θ · (e^λ − 1)) on average. That is true for every way of choosing the next release from what is already known. M starts at 1, so by Ville's inequality it ever reaches a level c with probability at most 1/c.

If W reaches 100 while A is at most 75, then M is at least exp(100 · λ − 75 · (e^λ − 1)). With λ = ln(100/75) that is e^3.77, so the probability is at most e^−3.77, about 2.3%.

**Together:** 2.5% + 2.3% is just under 5%.

The benchmark tries to break this with repairs of the worst possible share of wrong rows. See ["Does the limit hold?"](../results/README.md#does-the-limit-hold) for what it found.

## What the limit assumes

- The share θ stays the same during the trial, and rows are wrong independently of each other.
- Released and checked rows are random picks from the same stream.
- The checks are correct.

It says nothing about wrong rows that went out before the sensors noticed, or after a repair was accepted. After that, the contract and drift sensors no longer decide anything. Only an alarm (a CUSUM test of 1% wrong against 10% wrong, in [`watch.py`](../src/agentic_etl/watch.py)) can stop the stream and take the rows back.

If the producer goes back to normal in the middle of a trial, θ jumps, and the first assumption is gone. The results page lists what that costs.

## Putting held rows back

After a repair is accepted, the held rows go out in small portions so that they don't flood whoever reads the table. In each batch, the loop releases the share K of the backlog it measured d batches ago. With q for the backlog:

    q[k+1] = q[k] − K · q[k−d]

This settles only for 0 < K < 2 · cos(d · π / (2d + 1)). Above that it swings further and further. The controller refuses any K above half of the limit. The website lets you go past it.

## The other ways of handling a repair

All of them meet the same faults, the same proposals and the same checks.

| Policy | Rule |
| --- | --- |
| Apply at once | Use the repair on every row, straight away. |
| One test on a copy | Test on held rows only. Accept if at most 10% of 300 checked rows are wrong. |
| One strict test on a copy | The same, but accept only at 1% or less. |
| Fixed 10% canary | The strict test, while 10% of the rows already go out. |
| Shadow only | Use the harm budget's checks, but release nothing until the repair is accepted. |
| Harm budget | As described above. |

## Two models

- The **count model** ([`count_model.py`](../src/agentic_etl/count_model.py)) only counts rows, so it can run thousands of incidents. Held rows that go out after a repair is accepted count too. The big tables come from it.
- The **row model** ([`engine.py`](../src/agentic_etl/engine.py)) breaks and repairs actual generated rows. The website and `etl run` use it.

Both use the same controller. The website runs it in the browser through Pyodide, and a test compares its decisions with ordinary Python.

## The log

Every decision is an entry with its reason, the numbers behind it and a label that says who proposed the repair. Each entry holds the hash of the one before, so a changed entry is noticed. Entries cut off at the end are not, unless you kept the last hash somewhere else.
