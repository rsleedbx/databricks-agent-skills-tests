---
name: lfc-perf-method
description: "How to run performance tests that start small and grow: a gate before each run, short isolated runs, one variable at a time, and each phase's growth for 2x N classed log, linear or superlinear, stopping on superlinear. Use when planning, running or reading a scale or sizing test (FlowThrough, Zerobus, gateways), or before asking for a long run."
---

# Performance method: start small, find causes, keep growth sublinear

A scale test answers one question: how does each phase's time grow as N (tenants, tables, gateways) grows, and what
causes it. Big runs are slow and costly, and one big run shows a time, not a cause. So grow from small runs, change one
thing at a time, and stop at the first phase whose time grows more than in proportion to N. The steps below are the order to follow; the
FlowThrough runner ([lfc-flowthrough](../lfc-flowthrough/SKILL.md)'s `flowthrough_test.py`) checks the ones marked
**(runner)**.

## 1. Gate: no decision, no run (runner)

Before a run, write three things:

| Field | What it says |
|---|---|
| `prediction` | what the run should show, from the model, the docs and earlier runs (a time per phase, a pass or fail, a class) |
| `decision` | which choice changes if the run shows something else (a warehouse size, a route, a setting, a design change) |
| `why_not_known` | why the docs, the system tables and earlier runs can't settle it |

- No decision at stake: don't run it.
- Evidence already there (earlier results in [lfc-test-results](../lfc-test-results/SKILL.md)'s `recall.py`, a docs
  page, a skill): make the change, run the offline checks (each skill's `tests/`), say what wasn't run. No long run.
- Record the prediction next to the result.

`flowthrough_test.gate` holds the three fields; `run` refuses without them (exit 2) and `plan` prints them.

## 2. Start small

- Runs of about five minutes, each isolated: its own schema and its own change log, so a run's result is its own.
- Start from the route that already passes. A new route or a large difference from a passing one: get the passing
  one running first, then change one thing.
- Grow N by doubling (`ladder: {start, target, factor: 2}`). Check the plan before each run: the tenants, gateways,
  warehouse and flags it prints are the ones meant.

## 3. Causes: one variable at a time (runner)

- A sweep varies one thing: a ladder over tenants on one warehouse, or a list of warehouses at one N. The runner
  refuses a test that varies both.
- An unexplained result: run two to four narrowing variants, each removing one suspect (fewer tables, one gateway, no
  history ends, a larger warehouse). A suspect whose removal doesn't change the result has no causal link: drop it.
- A size where pass turns to fail: bisect it to within 10 to 20 percent, with small cheap sources, then look in the
  code for a constant near that edge (a batch size, a cache size, a quota).
- Runs one after another, each result shown before the next starts; a failed step stops the ladder.
- Skip work already done: the same configuration and code with a result on record is not run again.
- Name the workload in every result: `origin:model` (for example `synth:tpce`), the shape, the capture (CT or CDC),
  the route and the warehouse.

## 4. Growth for 2x N: log is the goal, linear is accepted, superlinear stops (runner)

For each phase (land, silver, the round as a whole), the ratio of its time when N doubles. Steps that are not exactly
2x are scaled to 2x: `ratio = 2 ** (ln(t2/t1) / ln(N2/N1))`.

| Ratio for 2x N | Class | What to do |
|---|---|---|
| under 1.5 | log/flat | the goal |
| 1.5 to 2.0 | linear | accepted; track its slope (seconds per added tenant) and lower it |
| over 2.0 | superlinear | a design problem (2x N gave more than 2x time): stop and fix it before the next N |

- Class only from two or more N steps; one step has no class.
- Steady rounds only. The first round builds silver and the first measured round runs slow (caches, compiled plans,
  warehouse warm-up): it is reported as the warm round, apart from the fit. A ladder needs three rounds or more.
- A fixed cost (start-up, a floor such as a polling interval) makes small N look flat. A class from small N only
  is a lower bound; the next doubling tells.
- Skip a step the fit already rules out: when the least-squares fit of the steady rounds predicts a round over the
  budget (`budget_s`, default the round minutes), that step and the larger ones are recorded as `predicted`, not run.
  A predicted value is labelled as one wherever it's shown.
- Build the data once per N and reuse it across variants at that N (warehouse sizes, settings).
- `continue_on_superlinear: true` keeps climbing after a superlinear phase, for a run that measures how bad it gets.

## 5. After a run

- Check the plan and the output against these rules before reporting: the right N, one variable, steady rounds,
  every check passed, nothing predicted shown as measured.
- Keep what the next step needs: the per-phase timings (`results.jsonl`) and, when the next step reads them, the run's
  objects (`keep: true`; `--cleanup <epoch>` later).
- Each result row carries the gate, the step, the measured steady times, the warm round, the prediction made before
  the step and the growth rows.

## Example: a tenant ladder

```yaml
flowthrough_test:
  gate:
    prediction: "round time grows linearly with tenants and stays under the budget up to the target"
    decision: "warehouse size for the target tenant count"
    why_not_known: "no earlier run of this shape on this warehouse size; the docs give no per-tenant cost"
  source: synth
  synth: {shape: /Volumes/<catalog>/<schema>/<volume>/shape.tsv, master: <catalog>.<master_schema>, capture: ct}
  ladder: {start: 50, target: 800, factor: 2, vary: tenants, budget_s: 600}
  warehouse: {size: xs}
  rounds: 4
  results: /Volumes/<catalog>/<schema>/<volume>/results/
```

A complete config with this section: [examples/ladder.yaml](examples/ladder.yaml).

```bash
T=skills/lfc-flowthrough/scripts/flowthrough_test.py
python3 $T plan examples/ladder.yaml --profile <PROFILE>   # the gate, the N steps, each run's flags; makes nothing
python3 $T run  examples/ladder.yaml --profile <PROFILE>   # step by step; the growth table after each
```

The runner prints a growth table after each step and ends with one of: the target reached, a step predicted over
the budget, a superlinear phase (exit 3), or a failed step.

## Stage expectations

An end-to-end run on a real source has per-stage times to compare against: [lfc-flowthrough's stage-expectations.yaml](../lfc-flowthrough/stage-expectations.yaml)
(`stage_check.py check`). Read it before the run and check each stage's band after it; a stage over its band comes before a larger N.

## Where this method runs

- **Debezium + Zerobus** and **the synthetic gateway producer** (`source: synth`): everything runs inside a Databricks
  workspace, so any scale step can be run there.
- **A real gateway** reads a source database the workspace can reach. PostgreSQL can be a database the workspace
  manages ([Lakebase](https://docs.databricks.com/oltp/)); other engines need a database the user can reach. Without
  one, the gateway's own capture is not measured: the synthetic producer stands in for its change files, and a result
  says which one ran.

## Related Skills

[lfc-flowthrough](../lfc-flowthrough/SKILL.md) (the runner), [zerobus-debezium-test](../zerobus-debezium-test/SKILL.md)
(the harness; `references/scaling.md` there lists each phase's measures), [lfc-test-results](../lfc-test-results/SKILL.md)
(earlier results).
