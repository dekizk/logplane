# Testing routine

What to run, and when, beyond the test suite CI already runs on every push.
Everything here is run from a development checkout (see
[Development](../README.md#development)) on the machine where the agents are
installed. Checks marked **paid** make real model calls and ask for `--yes`.

## After every merge to `main`

Run these in order and stop at the first failure.

1. **Suite, lint and types.**

   ```sh
   python -m pytest -q
   ruff check .
   mypy
   ```

2. **The four demos.** Each starts its own bus, coordinator and stand-in
   workers, and exits non-zero if the scenario does not play out.

   ```sh
   for scenario in recovery approval budget audit-triage; do
     logplane demo "$scenario" --yes --no-keep-running --pace 0.5 || break
   done
   ```

3. **The gate trial**, with the stand-in agent. It takes about a minute, makes
   no model calls and ends with `GATE TRIAL (stand-in): PASS`.

   ```sh
   python -m examples.claude_code.gate_trial
   ```

   After a change to the approval gate, the Claude Code example or Claude Code
   itself, also run it against the real agent (**paid**, two short runs, about
   seven minutes; see [what it checks](#the-gate-trial)):

   ```sh
   python -m examples.claude_code.gate_trial --agent claude --yes
   ```

4. **One real task through each worker you use** (**paid**, one call each).

   ```sh
   python -m examples.claude_code.live_smoke --yes --auth login
   python -m examples.hermes.live_smoke --model MODEL --provider PROVIDER
   ```

   Codex has no one-command check yet: it runs as a contest worker, described
   in [`examples/contest_hunt/`](../examples/contest_hunt/README.md).

## Weekly

One overnight run of three to five agents under standing approval rules and a
cost cap. In the morning, note every approval request that reached you and
every task that did not finish, and why.

## One-off trials

- **Large fan-out**, after a change to scheduling or planning:

  ```sh
  python scripts/fanout_trial.py --tasks 1000
  ```

  See [the fan-out trial](#the-fan-out-trial).
- **Outage**: close the laptop lid, and restart the bus, in the middle of a
  run. No task should fail.
- **Crash and freeze** (**paid**): the interruption trial in
  [`examples/openclaw/`](../examples/openclaw/README.md) kills one worker and
  freezes another mid-task.

## The gate trial

`examples/claude_code/gate_trial.py` sets up a scratch git repository with no
remote, a bus, a coordinator and one Claude Code worker started with
`--gated-tools Bash,Write,Edit`. It submits two tasks in one workflow whose
standing rules allow `git status` and deny `git push`, answers the approval
requests itself through `logplane approve`, and then checks the event log and
the repository:

| Check | How it is exercised |
|---|---|
| The gate hook ran | The first task produced approval events |
| An allow rule settles a call | `git status` ran with no request |
| A slow answer does not end the attempt | One request is approved only after more than `--timeout` seconds; the same attempt carries on |
| An unanswered call is denied | `git add` is never answered; the gate denies it after `--approval-wait` seconds |
| A denied call never runs | The file it would have staged is still untracked |
| An expired request cannot be answered | `logplane approve` on that request, after the attempt ended, exits with status 4 and records nothing |
| Human approvals continue the same attempt | Write, `git add` and `git commit` are approved one by one and the commit lands |
| A deny rule stops a call without asking | `git push` is denied by the rule; no request for it is ever recorded |

With `--agent stand-in` (the default) only the model is replaced: a script
makes the same tool calls through the same hook, worker, gate and bus. With
`--agent claude` the real Claude Code makes them; add `--auth api-key` to use
`claude --bare` with `ANTHROPIC_API_KEY`, which also shows whether the hook
loads in bare mode. A real model may word a command differently from the
script, so read a failed check against `approval-events.json` in the evidence
directory before treating it as a regression.

The waits are derived from `--timeout` (15 seconds for the stand-in, 120 for
Claude Code); `--slow-answer` and `--approval-wait` override them. The exit
status is 0 on PASS and 1 on FAIL, and the evidence directory holds
`summary.json`, the event log and the process logs.

## The fan-out trial

`scripts/fanout_trial.py` submits one workflow of a root task, `--tasks`
leaves, joins of `--join-size` leaves each, and a final task, all before any
worker starts, then runs it on `--workers` stand-in workers (no model calls).
It passes when every task completed exactly once, nothing expired, failed or
blocked, and the final result accounts for every leaf. It also reports:

- how long the run took, and tasks per second;
- the gap from a completion to the next assignment while leaves were still
  waiting, which is the coordinator's reaction time;
- what one planning pass costs when replayed against this run's own log at its
  busiest moment.

The timings are reported, not judged, unless you pass `--max-refill-seconds`.
Compare them with `benchmarks/PLANNING_RESULTS.md`, and run the trial on the
machine you care about: a slow disk or a virtual machine changes the result
far more than the scheduler does.

## Recording a run

Add a dated entry to the notes beside what you exercised
(`examples/<name>/TRIAL_NOTES.md`): the commit, the command, the result, and
every failure or stall. Do not record prompts, credentials, private task
content or full transcripts; for a contest hunt, record counts, timings and
failures only, never findings.
