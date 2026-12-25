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

## Overnight soak on real hardware, 2026-12-02

The same trial stretched over a night, on a MacBook Pro (macOS 26.2, Python
3.13.7) at v0.15.1 (`9f532e3`): 1,022 tasks of 112 s each on 4 stand-in
workers with one slot each, which keeps every slot busy for eight hours.

```sh
caffeinate -i python -u scripts/fanout_trial.py --tasks 1000 --join-size 50 \
  --workers 4 --capacity 1 --work-seconds 112 --timeout 36000 --output DIR
```

Result: **passed all five checks** after 28,804 s (8.0 hours) and 27,021
events.

| Measure | Value |
|---|---|
| Submitting 1,022 tasks | 3.5 s (about 291 a second) |
| Completion to next assignment | median 14 ms, p95 35 ms, max 106 ms |
| Assignment to the worker starting it | median 22 ms, max 176 ms |
| One planning pass with 1,017 tasks open | 0.89 ms with every slot busy, 4.0 ms after the next completion |
| Heartbeats | 22,924, 5,731 from each worker, longest gap 5.15 s |
| Requests to the bus | 59,457, every one answered 200 |
| Event-stream connections | 5: one per worker and one for the coordinator, none reconnected |

What it shows:

- **The core holds for a night.** No lease expired, no task ran twice, and no
  heartbeat, write or stream failed in eight hours.
- **Reused connections hold up at the heartbeat interval.** Every worker sent
  a heartbeat every 5 seconds over a pooled connection, the same interval at
  which the bus closes an idle one, and none was lost (see v0.15.1 in the
  release notes). Submission was also five times as fast as in the run above,
  which opened a connection per request.
- **The planning figures are for a real backlog this time:** the pass was
  sampled with 1,017 tasks still open, and agrees with the isolated benchmark.

What it does not show: memory use was not recorded, the laptop was kept awake
throughout, and the workers were stand-ins. A night of real agents under
standing approval rules is a separate trial.

## Hardening branch overnight soak, 2026-12-19 to 2026-12-20

**Passed all five checks.** On development commit `019743b`, all 1,022 tasks
were assigned, started and completed exactly once. No task expired, failed
or blocked. The dependency references matched the planned graph, and the
final result counted all 1,000 leaves and summed them to 500,500.

The trial ran on macOS 26.2 (arm64), CPython 3.13.7, from a pinned source
copy. The [December 2 run](#overnight-soak-on-real-hardware-2026-12-02)
used the same trial script and parameters: four single-slot stand-ins, one
root, 1,000 leaves, 20 joins and one final task. No model calls were made.

```sh
caffeinate -i python -u scripts/fanout_trial.py --tasks 1000 --join-size 50 \
  --workers 4 --capacity 1 --work-seconds 112 --timeout 36000 --output DIR
```

| Measure | Dec 2 · v0.15.1 (`9f532e3`) | Dec 19–20 · `019743b` |
|---|---:|---:|
| Submission | 3.51 s | 6.53 s |
| First assignment to final completion | 28,803.90 s | 28,822.45 s |
| Completion to next assignment, median / p95 / max | 14 / 35 / 106 ms | 14 / 47 / 105 ms |
| Assignment to start, median / max | 22 / 176 ms | 18 / 192 ms |
| Planning pass with 1,017 tasks open, all slots busy / after next completion | 0.888 / 4.046 ms | 0.974 / 4.602 ms |
| Events / heartbeats | 27,021 / 22,924 | 26,453 / 22,356 |
| Longest heartbeat gap | 5.15 s | 5.61 s |
| HTTP requests (all 200) / stream connections | 59,457 / 5 | 55,509 / 5 |

Rechecking both event logs reproduced the five results. The 568-event
difference consists entirely of heartbeats. Total runtime rose by 18.55 s
over eight hours. Submission and p95 refill time were higher; one run per
version cannot establish why.

This is a **development baseline**, not release sign-off. It predates the
approval-rule, cancellation-handoff and aggregate-cost fixes. Exercise those
cases separately and repeat the clean soak on the frozen candidate.

## Candidate soak, 2026-12-21 to 2026-12-22 — failed

The `22baeb5` wheel and driver used the same overnight parameters as above,
on macOS 26.2 arm64 with CPython 3.13.7. After ten hours the driver timed
out. The JSON export was empty, but all 5,288 events were readable from
SQLite. Replay found 165 completed tasks, 857 open and no active workers.

The coordinator logged seven connection timeouts in two clusters. The
longest gap between heartbeats from one worker was 170.27 seconds. The
progress monitor kept receiving HTTP 200s on a reused connection. This
does not establish why new connections timed out.

Four leases expired during work. The old stand-in slept for 112 seconds
without a cancellation hook. Each affected worker began shutting down
about ten seconds after revocation, as required by the runtime's grace
period. Four replacement assignments expired when those workers stopped.
No workers remained after 22:04 AEST; the monitor waited until 06:39.

### Follow-up checks, 2026-12-22

The same wheel with a revised driver passed a short recovery trial: six
injected heartbeat timeouts caused one lease loss. The same worker cancelled
the old attempt, finished the replacement and ran another task after the
grace period. No stale outcome was recorded. Separately, stopping both
workers in an eight-task trial caused an expected failure in 2.49 seconds;
the driver exported all 19 events. A full-size rehearsal with 0.05-second
tasks passed all five checks in 28.23 seconds of execution.

These tests do not replace the required clean overnight run.

## v0.16.0 candidate soak, 2026-12-23

**Passed all five checks** on [`31ccc01`](https://github.com/dekizk/logplane/commit/31ccc0157e73ab5df5b71684047ec8d0fb0b235e).
All 1,022 tasks were assigned, started and completed exactly once. No lease
expired and no attempt failed or blocked. The dependency references matched
the planned graph. The final task counted 1,000 leaves and summed them to
500,500. The four single-slot workers were stand-ins; no model calls were made.

The first run of this same candidate on December 22 **failed** after 81
completions. Repeated connection timeouts preceded lease expiries on tasks
83 and 84. The driver stopped early and preserved 3,138 events. After a
Mac restart, a 75-minute diagnostic completed 6,300 connection probes without
error. The rerun used the same wheel, driver and lease settings. The clean
result does not establish the cause of the earlier timeouts.

### Reproduction

macOS 26.2 arm64, CPython 3.13.7, installed Logplane 0.16.0 wheel,
Uvicorn 0.58.0 (asyncio and h11), HTTPX 0.29.0. Use the driver from
the same commit in a directory without a source checkout so it imports
the installed wheel. Choose a new output directory.

```sh
caffeinate -i python -B -u scripts/fanout_trial.py --tasks 1000 --join-size 50 \
  --workers 4 --capacity 1 --work-seconds 112 --timeout 36000 --output DIR
```

| Measure | [v0.15.1 baseline](#overnight-soak-on-real-hardware-2026-12-02) | v0.16.0 candidate |
|---|---:|---:|
| Submission | 3.51 s | 2.47 s |
| First assignment to final completion | 28,803.90 s | 28,798.37 s |
| Completion to next assignment, median / p95 / max | 14 / 35 / 106 ms | 10 / 21 / 28 ms |
| Assignment to start, median / max | 22 / 176 ms | 15 / 125 ms |
| Planning pass with 1,017 tasks open, all slots busy / after next completion | 0.888 / 4.046 ms | 0.833 / 3.638 ms |
| Exported events / heartbeats | 27,021 / 22,924 | 27,053 / 22,956 |
| Longest heartbeat gap | 5.15 s | 5.06 s |
| HTTP responses (all 200) / stream connections | 59,457 / 5 | 59,469 / 5 |

Re-running the verifier on the exported events reproduced all five checks.
The export matched the first 27,053 SQLite rows exactly; only four orderly
worker stops followed. SQLite's integrity check passed. The logs showed no
connection timeout, failed heartbeat or stream reconnect. The timings
describe these two runs, not a controlled performance comparison.
