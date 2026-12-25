# Testing routine

What to run, and when, beyond the test suite CI already runs on every push.
Everything here is run from a development checkout (see
[Development](../README.md#development)) on the machine where the agents are
installed. Checks marked **paid** make real model calls. The Claude commands
require `--yes`; the Hermes smoke runs immediately when invoked.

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
   (
     for scenario in recovery approval budget audit-triage; do
       logplane demo "$scenario" --yes --no-keep-running --pace 0.5 || exit "$?"
     done
   )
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
   ```

   Run the Hermes command separately, only when you intend to spend provider
   credit or quota. It has no `--yes` flag or confirmation prompt:

   ```sh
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
- **Overnight soak**, before trusting a new release with a night of real
  work. The same script with slow stand-in tasks keeps every slot busy for
  about eight hours, at no cost:

  ```sh
  caffeinate -i python -u scripts/fanout_trial.py --tasks 1000 --join-size 50 \
    --workers 4 --capacity 1 --work-seconds 112 --timeout 36000 --output DIR
  ```

  Keep the lid open and the charger in, and leave the checkout alone while it
  runs. `benchmarks/PLANNING_RESULTS.md` has the last result.
- **Outage**: close the laptop lid, and restart the bus, in the middle of a
  run. No task should fail.
- **Crash and freeze** (**paid**): the interruption trial in
  [`examples/openclaw/`](../examples/openclaw/README.md) kills one worker and
  freezes another mid-task.

## The gate trial

`examples/claude_code/gate_trial.py` sets up a scratch git repository with no
remote, a bus, a coordinator and one Claude Code worker started with
`--gated-tools Bash,Write,Edit`. It submits two tasks in one workflow whose
standing rules allow exactly `git status` and deny `git push`. The trial
ignores inherited Git settings and disables Git hooks and transports for the
scratch run. Its operator approves only the planned calls, on the expected
assignment and in order: a Bash call must be exactly the planned command, and
a Write exactly the planned path and content. An unexpected request is denied
and the trial fails, saying what differed. It then checks the event log and
the repository:

| Check | How it is exercised |
|---|---|
| The gate hook ran | The first task produced approval events |
| An allow rule settles a call | `git status` ran with no request |
| A slow answer does not end the attempt | One request is approved only after more than `--timeout` seconds; the same attempt carries on |
| An unanswered call is denied | `git add` is never answered; the gate records `approval.expired` for that request before the attempt blocks |
| A denied call never runs | The file it would have staged is still untracked |
| An expired request cannot be answered | `logplane approve` on that request, after the attempt ended, exits with status 4 and records nothing |
| Human approvals continue the same attempt | Each exact Write, `git add` and `git commit` has its own human answer before the next call; the commit lands |
| A deny rule stops a call without asking | `git push` is denied by the rule, not sent to a human; both tasks report blocked on their original attempts after their respective denials |

With `--agent stand-in` (the default) only the model is replaced: a script
makes the same tool calls through the same hook, worker, gate and bus. With
`--agent claude` the real Claude Code makes them, through your Claude login
with your user configuration loaded: the gate is a hook, and the worker
refuses gated tools with an API key, where Claude Code runs no hooks. If no
approval event is recorded for the first task, the trial stops there, says
that the gate never ran, and prints the agent's own report.
A real model may word a command differently from the
script; the trial then stops with an `out-of-plan` error that names the call
it expected and the one it got, which is the model departing from the script
and not a fault in the gate.

The waits are derived from `--timeout` (15 seconds for the stand-in, 120 for
Claude Code); `--slow-answer` and `--approval-wait` override them. The exit
status is 0 on PASS and 1 on FAIL, and the evidence directory holds
`summary.json`, the event log and the process logs.

## The fan-out trial

`scripts/fanout_trial.py` submits one workflow of a root task, `--tasks`
leaves, joins of `--join-size` leaves each, and a final task, all before any
worker starts, then runs it on `--workers` stand-in workers (no model calls).
A pass requires one assignment, start and completion per task, no expiry,
failure or block, and the expected final count and sum. It also checks that
each task was created with the intended parents and assigned references to
those parents' actual completions. The submitted IDs and join size are kept
in `summary.json` so this check can be repeated. The trial also reports:

- how long the run took, and tasks per second;
- the gap from each completion to the first subsequent assignment while leaves
  remain unassigned. Several completions can share that same next assignment;
  `--max-refill-seconds` checks the nearest-rank p95 of these gaps, not time to fill every slot;
- what one planning pass costs when replayed against this run's own log at its
  busiest moment.

The timings are reported, not judged, unless you pass `--max-refill-seconds`.
Compare them with `benchmarks/PLANNING_RESULTS.md`, and run the trial on the
machine you care about: a slow disk or a virtual machine changes the result
far more than the scheduler does.

The clean trial stops early if its bus or coordinator exits, all workers exit,
or a task event makes a clean pass impossible (including a lease expiry).
The stand-in interrupts only the revoked assignment's wait. Recovery is
useful to test separately, but a successful retry cannot turn an expired
attempt into an exactly-once pass.

For a failed run, check `summary.json` for the cause and process exit codes,
then compare the UTC timestamps in `logs/fanout-*.log` with `logs/pm.log` and
the heartbeat events. `events.json` comes from a read-only SQLite query, so
export does not need a new HTTP connection. On failure the export can include
shutdown events. If export itself fails, keep `.logplane/events.db` and any
sidecars alongside the logs and check `export_error`. Use a fresh output
directory for the next attempt.

## Recording a run

Add a dated entry to the notes beside what you exercised
(`examples/<name>/TRIAL_NOTES.md`): the commit, the command, the result, and
every failure or stall. Do not record prompts, credentials, private task
content or full transcripts; for a contest hunt, record counts, timings and
failures only, never findings.
