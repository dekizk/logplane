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
  63 s after submission before, 52 s after). Run the large fan-out trial on
  real hardware before drawing conclusions about throughput.
- **Settling is still one emission per pass.** A burst of N new workflows
  takes N passes, each proportional to N, so the whole burst is still
  quadratic.
- **Replay and admission.** The reducer still scans tasks when it applies an
  assignment (`agent_limit_reached`, workflow limits and budgets), so replay
  of a long history with many assignments has not been made linear. The
  indexes are not kept in the projection between passes.
