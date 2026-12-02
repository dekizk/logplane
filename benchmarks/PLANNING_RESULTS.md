# Coordinator planning pass

Measured 2026-11-27 in a Linux 6.8 arm64 virtual machine (4 cores), Python
3.10.12. "Before" is commit `2d92172`; the same harness was run before and
after the change. Fixtures are built in memory with the real reducer and
planner; no server, agent or database is used.

Reproduce from the repository root:

```sh
.venv/bin/python benchmarks/planning.py --sizes 200 1000 3000 --repeats 9
```

The coordinator plans after every event it reads, heartbeats included, so the
cost of one pass is paid continuously while work is queued. Three passes are
timed, each as the median of the samples:

- **All workers busy:** four workers of capacity two are full and the given
  number of tasks wait in ten workflows. The pass finds nothing to do. This is
  the pass every heartbeat triggers during a long backlog.
- **One slot free:** the same, after one task completes. The pass chooses the
  next task and worker.
- **New workflows:** the given number of tasks have just been submitted, one
  workflow each, as `logplane submit` does. The pass records the first of
  their default policies.

| Open tasks | All workers busy ms, before → after | One slot free ms, before → after | New workflows ms, before → after |
| ---: | ---: | ---: | ---: |
| 200 | 12.8 → 0.41 | 16.8 → 1.11 | 1.65 → 0.35 |
| 1,000 | 237 → 2.13 | 369 → 5.54 | 38.9 → 1.66 |
| 3,000 | 2,069 → 6.80 | 2,986 → 17.7 | 346 → 6.08 |

Before, each pass grew with the square of the open tasks: for every open task
the planner scanned every task again to learn its workflow's active count,
budget and first task, and every worker's load. It now reads the tasks once
per pass into a `PlanningIndex`, returns early when no worker has a free slot,
and finds each new workflow's first task in the same read. For the workload
measured here, a fixed handful of workers, a pass now grows in step with the
number of tasks. It is not linear in general: when workers have free slots,
each eligible task is still checked against each worker, so the cost is tasks
times workers. The rules are unchanged: `tests/test_planning_index.py`
compares the indexed answers and the planner's choice with the scanned ones
across several thousand generated states.

Settling a burst of 600 submissions (one workflow each, one policy recorded
per pass) took 6.4 s before and 0.7 s after; 3,000 took 18.1 s after and was
not measured before.

What this does not show:

- **End-to-end throughput.** In this virtual machine one append to the bus
  took about 125 ms, with or without a coordinator and workers running, so a
  400-task run here was limited by storage, not planning (tasks all started
  63 s after submission before, 52 s after). The large fan-out trial below is
  the measurement on real hardware.
- **Settling is still one emission per pass.** A burst of N new workflows
  takes N passes, each proportional to N, so the whole burst is still
  quadratic.
- **Replay and admission.** The reducer still scans tasks when it applies an
  assignment (`agent_limit_reached`, workflow limits and budgets), so replay
  of a long history with many assignments has not been made linear. The
  indexes are not kept in the projection between passes.

## One read of the tasks per pass, 2026-12-02

Measured in the same virtual machine with the same command, v0.15.0 against
v0.15.1. The planner used to scan the tasks once for each kind of decision
(cancellations, deadlines, pauses, expiries, failed dependencies and so on)
before it reached assignment; it now gathers the first candidate of every kind
in one scan. Its choices are unchanged.

| Open tasks | All workers busy ms, v0.15.0 → v0.15.1 | One slot free ms | New workflows ms |
| ---: | ---: | ---: | ---: |
| 200 | 0.42 → 0.25 | 1.06 → 0.92 | 0.32 → 0.17 |
| 1,000 | 2.14 → 1.03 | 5.17 → 4.46 | 1.85 → 0.91 |
| 3,000 | 6.28 → 3.41 | 16.2 → 14.0 | 5.70 → 2.66 |

The pass that finds nothing to do, and the one that records a default policy,
take about half as long. The pass that makes an assignment gains little: most
of its time goes on choosing a worker for each eligible task, which this
change does not touch.

## Live fan-out trial on real hardware, 2026-11-30

`python scripts/fanout_trial.py --tasks 1000` on a MacBook Pro, at `main`
commit `2cfc5c0` (v0.15.0 plus the trial scripts): one workflow of a root,
1,000 leaves, 20 joins and a final task, submitted before any worker started,
then run on 4 stand-in workers with 4 slots each and 0.2 s of simulated work a
task. A real bus and coordinator; no agents or model calls.

Result: **passed all five checks.** Every task completed on its one attempt,
nothing expired, failed or blocked, each task was delivered its planned
parents' completions, and the final count and sum were right.

| Measure | Value |
|---|---|
| Submitting 1,022 tasks | 17.7 s (about 58 a second) |
| Running them | 54.6 s (18.7 tasks a second), 4,141 events |
| Completion to next assignment | median 19 ms, p95 41 ms, max 91 ms |
| One planning pass, replayed against the run's log | 1.5 ms with every slot busy, 2.4 ms after the next completion |

What it shows:

- **Planning no longer limits a large workflow.** The coordinator made the
  next assignment within 41 ms of a completion 95 times in 100, with up to
  1,000 tasks open. Before the change one pass alone cost 237 ms at 1,000
  open tasks in the isolated benchmark above.
- **The limit is now the rate of events.** Sixteen slots at 0.2 s a task could
  finish 80 tasks a second; the run finished 18.7. Each task needs an
  assignment, a start and a completion, and the coordinator records one
  assignment per pass, so the slots were rarely all full. That is far more than
  real agents need (their tasks take minutes), and where the time per event
  goes has not been measured.

One caveat on the last row: the pass was sampled the first time all 16 slots
were busy, which in this run happened near the end, with 5 tasks still open.
It is therefore the cost of a pass over 1,022 recorded tasks, most of them
finished, not over a 1,000-task backlog. The planner reads every recorded
task once per pass either way, and the figure is close to the 2.1 ms measured
above at 1,000 open tasks, on a different machine.
