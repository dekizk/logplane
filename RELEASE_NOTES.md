# Release notes

## v0.16.0

This version focuses on recovering interrupted work without repeating finished
tasks, reusing stale approvals or losing reported usage. Event schema v2 and
executor protocol v1 remain in use.

**Before upgrading:** stop submitters, workers, the coordinator and other
writers. Make and [verify a backup](RECOVERY.md#create-and-verify-a-complete-bundle).
Upgrade the components together. Start the bus first, inspect the log, then
start the matching coordinator and fresh workers. Do not point older writers
at the upgraded database. For rollback, restore the pre-upgrade backup into
a separate directory with the matching old version.

### Coordination and worker recovery

- A stream can still wait 30 seconds between reads, but a connection attempt
  now times out after 10 seconds. A transient reconciliation failure no
  longer drops a healthy stream or stops the coordinator on the next event.
  The coordinator catches up before replanning. A worker tries one earlier
  heartbeat after a transient failure without extending its lease.
- When a pause wins a race with a decision request, failure or dependency
  failure, the coordinator can issue the still-needed event after resume.
- A worker rechecks ownership before starting an executor. If a revoked
  executor or its cancellation hook remains stuck beyond the grace period,
  the worker retires instead of continuing to advertise unusable capacity.
- Invalid results, including malformed artifact references, fail the attempt
  without taking down a healthy worker. An in-process agent calling
  `sys.exit()` follows the [executor exception policy](docs/integration.md).
  If an unexpected error interrupts a lifecycle write, the worker stops and
  the coordinator recovers from committed events. External effects still
  need retry-stable identities.

### Tool approvals

- New requests carry their wait limit and the observed rules revision.
  The bus checks the revision when recording the first decision or request.
  An unanswered request can expire; `approval.expired` is now a known topic.
- A timely human answer still applies to the same call on the same active
  attempt after the wait window or a rule change. A late live poll cannot
  grant access. A worker must still own the attempt to act on an allow.
  See [approval events and legacy fields](docs/events.md#additive-fields-and-historical-rows).

### Usage, budgets and upgrades

- The bus commits a terminal workflow model event and its usage receipt
  together. Startup and restore can append missing receipts from older
  histories. Existing events are not rewritten. Check the workflow before
  resuming: recovered usage may exhaust its budget. An older worker's
  conflicting second write can return HTTP 409; [verify the original receipt](RECOVERY.md#upgrading-model-usage-accounting).
- New cost-limited assignments use `cost_arithmetic: "decimal_v1"`. An
  ambiguous legacy admission without sufficient completion evidence stops
  scheduling across the database for [operator review](RECOVERY.md#legacy-cost-admission-review).
- Cost reporting skips null fields but preserves zero. Integer token totals
  retain precision. If a total cannot be displayed, [operator views](docs/operations.md#agent-limits-and-workflow-budgets)
  mark the bounded number with a corresponding `*_overflow` flag. Budget
  admission uses the exact amount, not the displayed value.

### Artifact compatibility

The bus distinguishes file checksums from stored artifacts. Use
`file_sha256` for a standalone checksum; an artifact needs its full reference.
The first reference fixes a digest's byte size across the database. A
conflicting write is refused. On upgrade, conflicting historical sizes stop
the index build and identify both events. Preserve the log and follow the
[storage audit and recovery guidance](RECOVERY.md#file-checksums-and-stored-artifacts).

## v0.15.1 — 2026-12-02

Faster planning, reused connections to the bus, and event streams that recover
from a dead socket. No event, executor-wire, database or backup format
changes.

Behaviour that changes on upgrade:

- **Workers and the coordinator reconnect a silent event stream.** The bus
  sends something on every stream at least every 15 seconds, so 30 seconds of
  silence means the connection is gone, as happens to an open socket when a
  laptop sleeps. Both now reconnect after that long and resume from the last
  event they read. A worker did this before only when a disconnect timeout
  was set. For the coordinator a reconnect starts the usual one-lease grace
  before it expires anyone for silence. A worker left idle against a bus older
  than 0.15.0, which could starve a stream of keepalives, reconnects every 30
  seconds; that is harmless.
- **`BusClient` and `ObserverClient` reuse connections.** A client keeps its
  connection to the bus open between requests and replaces one that has been
  idle for 2 seconds, well before the bus closes it at 5. `BusClient` gains
  `close()`, works as a context manager, and accepts your own `httpx.Client`
  as `client=`. It creates its `.offsets` directory when it first saves an
  offset, not when it is constructed, so a client that only publishes or
  queries leaves no directory behind.
- **Repeating `logplane approve` or `logplane deny` is safe.** Running the
  same answer again returns the answer already recorded, including after the
  attempt has ended, where it used to report the request as expired. A
  different answer to a request that already has one is refused as already
  resolved.
- **`logplane.worker.HEARTBEAT_SECONDS` is gone.** It was read once at import
  and nothing used it. Call `configured_heartbeat_seconds()`.

Also in this release:

- **The coordinator reads the tasks once per planning pass.** Each kind of
  decision used to scan them again. Its choices are unchanged. In the planning
  benchmark, a pass with every worker busy and 3,000 tasks waiting went from
  6.3 ms to 3.4 ms; see `benchmarks/PLANNING_RESULTS.md`.
- **`logplane doctor` and the task and workflow listings** build their view of
  worker load and workflow limits once per command instead of once per task.
- **The bus starts without rescanning history.** The tables that keep external
  origins and supersessions unique were refilled from every `task.created`
  event at each start. They are now filled only when they are created: on a
  new database, on the first start after an upgrade that adds them, and after
  a restore.
- **`ObserverClient.iter_events`** shares its checks with `BusClient`. It still
  raises `ValueError` for a malformed history, with different wording.

Examples, trials and documentation (in the repository, not the wheel):

- **The Claude Code worker refuses `--gated-tools` with `--auth api-key`.**
  The approval gate is a hook, and `claude --bare` runs no hooks: in a live
  run the gate recorded nothing and Claude Code still ran `git status`. Use
  `--auth login --load-user-config`. The example's README no longer says such
  a call would be denied.
- **Two trials are now scripts.**
  `python -m examples.claude_code.gate_trial` checks the approval gate end to
  end and prints PASS or FAIL, with a stand-in agent by default and the real
  Claude Code with `--agent claude --yes`. `python scripts/fanout_trial.py`
  runs one workflow of 1,000 or more tasks. `docs/testing.md` says what to run
  after a merge.
- **Both passed on real hardware, against v0.15.0.** 1,022 tasks ran in
  54.6 s with the next assignment within 41 ms of a completion at the 95th
  percentile, and the gate trial passed all eight checks against Claude Code
  with a login. The results are in `benchmarks/PLANNING_RESULTS.md` and
  `examples/claude_code/TRIAL_NOTES.md`.

## v0.15.0 — 2026-11-28

Tool-call approvals, and a set of changes that let work survive the things
that interrupt a long unattended run: usage limits, a coordinator restart, a
sleeping laptop, a hung agent, and a worker being stopped.

New events and fields are additive: the approval topics, `agent.stopping`,
`agent.stopped`, and the optional `lease_policy`, `retry_after_seconds` and
`released` fields. Histories written by earlier releases replay unchanged.
The executor envelope and protocol version are unchanged; an executor's
retryable-failure outcome may now carry an optional `retry_after_seconds`,
which v0.14.1 ignored. There are no database, backup, or configuration format
changes.

Behaviour that changes on upgrade:

- A bare `logplane submit` now gets the bus's default of two retries, not
  zero. Pass `--max-retries 0` for the old behaviour.
- For new tasks, losing a worker counts against its own allowance of three and
  no longer uses up a retry.
- Workers exit with a non-zero status when they stop over a failure (75 when
  the bus could not be reached, 1 otherwise), and treat `SIGTERM` like Ctrl-C.
- `SubprocessExecutor` and the CLI adapter run the command in its own session
  and stop its whole process group when an attempt ends.
- The bus refuses a decision or approval recorded under the name of the
  worker that asked for it.

- **Planning no longer slows down with the square of the backlog.** One
  coordinator planning pass, which runs after every event including
  heartbeats, took about 2 seconds with 3,000 open tasks and every worker
  busy; it now takes about 7 milliseconds. A burst of submissions, each a
  workflow of its own, was similarly affected. Scheduling decisions are
  unchanged. The measurements use four workers; with free slots a pass still
  checks each eligible task against each worker. See
  `benchmarks/PLANNING_RESULTS.md`.

- **`logplane submit` no longer forces zero retries.** Without
  `--max-retries`, `submit` and `supersede` used to record a policy of 0,
  overriding the bus default of 2 (`LOGPLANE_MAX_RETRIES`). A task submitted
  from the command line therefore failed on its first retryable failure, such
  as a usage limit or an attempt timeout, instead of waiting and retrying.
  They now leave the policy out and the bus records its default. **This
  changes what a bare `logplane submit` does:** pass `--max-retries 0` for the
  old behaviour. Tasks already recorded keep the policy they were created
  with. `--max-retries 0` disables retries after a reported failure only: a
  lost or stopped worker can still lead to another attempt, so it is not a
  way to make a task run at most once.

- **A worker stopped on purpose hands its work back at once.** A worker
  stopped with Ctrl-C or `SIGTERM` now publishes `agent.stopping` if it has
  work running, so it is sent nothing more, cancels its attempts, and
  publishes `agent.stopped` when cleanup finishes or its grace period ends.
  The coordinator
  reassigns the work as soon as it reads that, and does not count it against
  the task's lost-worker allowance or retry budget, even if the worker has
  already been started again under the same name. Before, the work waited for
  the lease to run out (20 seconds by default, and for as long as a cancelled
  executor took to finish) and each stop used one of the task's three lost
  workers. The executor and its cancel/close hooks share a single 10-second
  grace period. An assignment recorded after its worker had already begun
  stopping, stopped or been replaced is handed back without spending an
  allowance; an unexpected stream error is not a requested stop, and a worker
  that stops itself over a failure counts as a lost worker for what it held. `WorkerRuntime.stop()` now returns at once
  and does the hand-back in the background, so it no longer waits for
  executors. `task.assignment_expired` gains an optional `released`
  flag, `logplane workers` shows `stopping` and `stopped`, and
  `WorkerRuntime.run()` now treats `SIGTERM` like Ctrl-C when no other handler
  is installed. A worker that is killed outright is still recovered by its
  lease, as before.

- **A worker can limit how long one attempt runs.** Off by default.
  `logplane demo-worker --attempt-timeout SECONDS`, or
  `WorkerRuntime(attempt_timeout_seconds=...)`, cancels an attempt that has
  been executing that long and reports it as a retryable `attempt_timeout`
  failure, so a hung agent no longer holds its task and worker for as long as
  the worker keeps heartbeating. It is for executors with no limit of their
  own; the example workers and the CLI and HTTP adapters already have one. A
  worker whose executor ignores cancellation for 10 seconds retires: it takes
  no more work, reports the timeout if it can, stops renewing its lease (at
  once, or after cancelling any other tasks it is running), and ends with
  exit status 1 once the stuck call returns (a supervisor may need to kill
  the process if it never does). The demo worker's executor now honours
  cancellation, so the demo worker also stops promptly.
- **The subprocess executor stops the whole process tree.** On POSIX,
  `SubprocessExecutor` and the CLI adapter run the command in its own session
  and stop its process group whenever an attempt ends: exit, timeout,
  cancellation, oversized output or shutdown. Processes the command started
  used to keep running after a timeout or cancellation, and could hold the
  output pipes open after a normal exit. A command that deliberately left a
  background process running will now have it stopped. The timeout now also
  covers writing the assignment to the command: one that never read a large
  input used to block the worker before the timeout had started.

- **A worker can give up on a bus that stays unreachable.** Off by default.
  Set `LOGPLANE_WORKER_DISCONNECT_TIMEOUT_SECONDS` in the worker's
  environment, or pass `disconnect_timeout_seconds` to `WorkerRuntime`, and a
  worker whose heartbeats and lifecycle writes have failed for that long stops
  accepting work, cancels what it is running, logs the assignments it could
  not confirm, and stops. It does not mark tasks failed; the coordinator's
  lease rules still decide that. The timeout must be at least twice the
  heartbeat interval. See "Stopping a disconnected worker" in
  `docs/operations.md`.
- **Workers report why they stopped in their exit status.** `logplane
  demo-worker`, `logplane adapter run` and the example workers used to exit 0
  however they stopped. They now exit 75 when the worker stopped because it
  could not reach the bus (the disconnect timeout, or an incoming assignment
  it could not verify), 1 when it stopped itself over another failure (the
  bus rejected a write, or an assignment could not be resolved safely), and 0
  only when asked to stop, so a supervisor can restart on failure. A
  heartbeat the bus refuses with a 4xx answer now stops the worker, as a
  refused lifecycle write always has; it used to be logged and retried
  forever.
  `WorkerRuntime` gains `exit_code` and `stopped_by_disconnect`.
- **`logplane demo-worker` now honours `LOGPLANE_HEARTBEAT_SECONDS`.** Only
  `python -m logplane.worker` read it before; the command always used 5
  seconds.
- **Event streams filtered to quiet topics now get their keepalives.** The bus
  restarted a stream's 15-second keepalive wait whenever anything was appended
  to the log, so a subscriber filtered to topics with no traffic (a worker
  waiting for assignments while heartbeats flow) was never sent one. Each
  stream is now sent a keepalive after 15 seconds of being sent nothing.
  `BusClient.subscribe` gains an optional `stream_timeout`, and its reconnect
  delay now returns to one second when a keepalive arrives, not only when an
  event does.

- **Losing a worker no longer uses up a task's retries.** New tasks record a
  lease policy (`lease_policy.max_expiries`, default 3 from
  `LOGPLANE_MAX_LEASE_EXPIRIES`). A lease expiry counts against that allowance
  instead of the retry budget, and a task that loses more workers than allowed
  fails with `lease_expiry_limit_exhausted`. Tasks created earlier keep the old
  rule, so existing histories replay unchanged. `logplane task` shows the
  count. After `logplane retry`, `--additional-retries N` allows exactly N
  further assignments in total, however each one ends.
- **A coordinator that was not watching no longer expires live work.** At
  start-up, when its event stream reconnects, and after it has not looked at
  the log for longer than a lease (a suspended laptop), the coordinator waits
  one lease period for workers to be heard from before expiring a lease for
  silence. `BusClient.subscribe` gains an optional `on_reconnect` callback. Restarting
  `logplane up` during a long task used to expire it, and with no retries fail
  it; it now completes on the same attempt.
- **A retryable failure can ask for a wait.** `RetryableFailure` gains an
  optional `retry_after_seconds`, carried as an optional field on
  `task.attempt_failed`; the coordinator does not reassign the task until that
  long after the failure, and `logplane task` and `explain` show the wait.
  Failures without it retry immediately, as before, and existing histories
  replay unchanged. The HTTP adapter honours a `Retry-After` header given in
  seconds. The Claude Code and Codex workers now report a plan usage limit as
  a retryable failure that waits for the reset time, instead of failing the
  task permanently; the Claude wording was seen in a live run, the Codex
  wording has not been.
- **Tool-call approvals: ask before one tool call without restarting the
  agent.** A running attempt can publish `approval.requested` and keep its
  assignment while it waits; `logplane approvals`, `approve` and `deny` answer
  it, and the same attempt continues. `logplane approval-rules` sets standing
  allow and deny rules per workflow (`TOOL` or `TOOL:INPUT_PATTERN`), and each
  call a rule settles is recorded as `approval.rule_applied`. Anything the
  gate cannot establish is a denial. The four `approval.*` topics are
  validated but stay outside PM replay, so coordination state, snapshots and
  existing histories are unchanged. Python executors use
  `logplane.approvals.ApprovalGate`; `logplane gate claude-hook` is a Claude
  Code `PreToolUse` hook, and the Claude Code worker gains `--gated-tools` to
  grant Bash, Edit and similar tools behind it; time spent waiting for an
  answer does not count against the worker's `--timeout`. Deny rules for Bash
  also match each part of a compound command and see through git's global
  options, while allow rules stay literal. `--gated-tools` has been run live
  with `--auth login --load-user-config`, including a rule denial and an
  unanswered call; `--auth api-key` has stand-in coverage only.
- **An agent's own name can no longer answer its own question.** The bus now
  refuses a `decision.made`, or an approval, recorded under the actor of the
  worker that asked. This applies to new events only; existing histories
  replay as before. Actor names remain self-reported, so this is a guard, not
  authentication.
- **New example: a multi-model contest hunt.** `examples/contest_hunt/` runs a
  bug bounty contest as a Logplane workflow. One model maps the in-scope changes
  into hunting areas, every hunter model reviews every area, and one model
  triages the candidates against the code, the rules and the known issues into
  a ranked report. Workers are Claude Code (read-only tools), Codex (read-only
  sandbox) and Hermes (no tools, material given inline), so each stage can use
  a different model. Includes the Templar Precept contest as a worked example.
  Nothing is ever submitted to a contest.
- **New example: Codex as a Logplane worker.** `examples/codex/` runs one
  `codex exec` turn per assignment with your ChatGPT login, in a read-only
  sandbox, without user config, rules or saved sessions. It checks the login
  before accepting work, removes API keys and endpoints from Codex's
  environment, discards runs that changed files or called MCP tools, and
  reports token usage to Logplane.
- The Claude Code and Hermes executors gain optional `max_prompt_bytes`, and
  the Claude Code executor an optional `result_schema` for structured results.
  Defaults are unchanged.
- **New example: Claude Code as a Logplane worker.** `examples/claude_code/`
  runs one non-interactive `claude -p` turn per assignment. You choose how it
  authenticates. `--auth login` uses your Claude Code login in `--safe-mode`,
  with user-level settings only, and checks `claude auth status` against those
  same settings before accepting work. `--auth api-key` runs `--bare` with
  `ANTHROPIC_API_KEY`. Both modes remove every variable that would switch
  authentication or provider. Every run must report the expected credential
  source and no unexpected tools in its init message, or its outcome is
  discarded. Tools are off
  by default, with an optional read-only mode (Read, Grep, Glob) that refuses
  to start if user settings or symlinks would widen reads beyond the working
  directory. MCP tools and slash commands are disabled, approvals are denied,
  and sessions are not saved. Outcomes come back through Claude Code's structured output.
  Each call's tokens and estimated cost reach Logplane's workflow accounting,
  so workflow cost caps cover Claude workers. The OpenClaw worker's
  `RecordingExecutor` gains a `report_key` argument; its default is unchanged.
- **New example: an interruption trial across Hermes and OpenClaw.**
  `examples/openclaw/interruption_trial.py` runs each worker as its own process.
  It kills one OpenClaw worker mid-task, freezes a second past its lease, and
  checks three things: Logplane expires both attempts, every attempt receives
  the same dependency, and only the third attempt's result is accepted. A
  labelled probe then sends the frozen attempt's stale completion, which replay
  must ignore. The OpenClaw worker launcher gains `--name`,
  `--heartbeat-seconds` and `--record`. The trial runs with stand-in agents in
  the test suite, so it needs no model calls there.
- **New example: OpenClaw as a Logplane worker, and a Hermes → OpenClaw
  handoff.** `examples/openclaw/` runs OpenClaw's one-shot `agent exec` once per
  assignment, with every tool denied and plugins disabled. `mixed_trial.py` runs
  a real two-agent workflow: Hermes produces a result, and OpenClaw, starting
  from an empty context, receives it as a resolved dependency and builds on it.
  The live run passed all 13 checks on the first attempt for each task. Nothing
  in Logplane's core changed. See `examples/openclaw/TRIAL_NOTES.md` for the
  recorded runs and what they do not yet show (interruption and recovery,
  OpenClaw usage in Logplane's budget accounting, tool-enabled editing).
- **CI now runs Ruff and mypy.** A new lint-and-type-check job runs on every
  pull request and push to `main`, and publishing to PyPI waits for it. Both
  tools are pinned in `requirements-lint.txt` and configured in
  `pyproject.toml`. Ruff checks for correctness only (undefined or unused names,
  syntax), not style. mypy covers `projection`, `event_validation` and `bus` to
  start with. Fixing its 14 findings changed no behaviour: replaying the
  recorded test-suite events, plus 157,642 single-field and 46,440 multi-field
  variants, through the reducer before and after found no difference.
- **Event validation moves out of the bus and into one function per topic.**
  Envelope and payload rules now live in `event_validation.py`, with no
  database or HTTP dependencies; reference checks against stored history and
  HTTP error handling stay in `bus.py`. The 559-line `validate_event` is now a
  short dispatcher over per-topic validators, and a test fails if a built-in
  topic has no validator. Accepted payloads, validation order, and error
  messages are unchanged: an old-versus-new comparison over 68,251 recorded and
  mutated events found no difference. `logplane.bus` still exposes
  `validate_event` and `EventValidationError`; limits and topic constants
  should be imported from `logplane.limits` and `logplane.topics`.
- **The coordinator's reducer is split into one handler per topic.** The
  1,219-line `apply_event` in `projection.py` is now a short dispatcher: shared
  checks (envelope, task lookup, stale-event guard, workflow checks) stay in one
  place and each topic has its own `_apply_<topic>` function. Behaviour is
  unchanged: replaying 24,523 events recorded from the test suite, plus 176,836
  mutated variants, through the old and new reducers found no difference in
  return values or resulting state, and the comparison caught all five
  deliberately broken versions it was checked against.
- **Snapshot fingerprints now cover topic-to-handler routing.** Pointing a topic
  at a different handler now invalidates saved PM snapshots, as changing a
  handler's code already did. Because the reducer's code changed, existing PM
  snapshots are rebuilt from the log once on first start; no data is lost.

## v0.14.1 — 2026-10-26

Hardening from an external review of v0.14.0. No event, executor-wire,
database, or backup format changes.

- **Startup checks identify this launch's bus.** `logplane up` gives its bus
  child a fresh readiness marker and checks the health-response header before
  launching the coordinator. Another listener taking the port after the early
  check can no longer be mistaken for the new bus while its child is starting.
- **Source review stops when Git filtering fails.** Missing Git, timeouts,
  ownership errors, and broken checkouts no longer silently disable ignore
  rules. Only a confirmed non-checkout uses directory filtering alone.
- **External-send consent is explicit.** The Hermes code-review preview now
  defaults to **no**, so pressing Enter declines where it used to approve.
  Piped/redirected or non-interactive runs stop unless `--yes` is passed;
  automatic answers in simulated demos do not authorize paid source uploads.
- **Shared worker and demo setup.** Both demo-worker entry points use the same
  flag validation and runtime wiring. Scripted demos and Hermes fleet examples
  share directory setup, cleanup, and reopening instructions. The standalone
  worker's environment-only launch remains supported.

## v0.14.0 — 2026-10-24

Easier first runs. No event, executor-wire, database, or backup format
changes.

### Changes

- **`logplane up` runs the bus and the coordinator together.** The quick
  start drops from four terminals to three: `logplane up`, a worker, and a
  terminal for commands. `up` starts the bus, waits until it is healthy,
  starts the PM, writes both logs to `.logplane/logs/`, and shows the PM's
  reconciliation lines. Ctrl-C or `SIGTERM` stops the PM and then the bus; if
  either exits on its own, `up` stops the other and exits with status 1. It
  refuses to start when a PM is already running for that bus. `serve` and `pm`
  are unchanged for running the two separately.
- **`logplane up` refuses a port something else is already answering on**,
  rather than starting the coordinator against whatever is there, and a reply
  only counts as the new bus if the child process is still running.
- **The code review example previews what it will send and skips what it
  should not.** Hidden, ignored (`.gitignore`), dependency, build, lock, and
  secret-looking files are never sent to the model, and the run lists every
  chunk and asks before the first paid call.
- **`logplane doctor` says whether a coordinator is running.** For a local bus
  it checks the PM's lock on this machine and reports `running` with its
  process ID, or `not running` with the command to start one. Before, a task
  with no PM to assign it just stayed `open`. The JSON output gains a `pm`
  object (`status`, `detail`); existing fields are unchanged.

## v0.13.3 — 2026-10-23

Fixes for bugs found when the [code review example](examples/hermes/README.md#review-a-codebase-with-a-fleet-of-reviewers)
reviewed logplane's own source with real models. No event, executor-wire,
database, or backup format changes.

### Fixes

- **An empty `LOGPLANE_TOKEN` no longer means "no auth".** A set but empty or
  blank value, usually an unexpanded variable, now stops the bus with a clear
  message instead of starting it unauthenticated. Unset the variable to run
  without a token.
- **A non-ASCII `Authorization` header gets a 401, not a 500.** The token
  comparison now works on bytes.
- **Changing a reducer's default argument values invalidates PM snapshots.**
  The snapshot fingerprint hashed function code but not default values, so a
  changed default could replay an old snapshot under new behavior. Existing
  snapshots are discarded once after upgrading and rebuilt from the log.
- **Snapshots containing NaN or Infinity are rejected** as corrupt, matching
  the encoder, which never writes them.
- **The PM lock checks that its file was not replaced while locking.** If the
  lock file is deleted and recreated between opening and locking it, the PM
  now stops instead of holding a lock another PM could also take.
- **Telemetry and usage idempotency keys include the assignment.** An adapter
  that reuses invocation or tool-call ids across attempts (numbering calls
  from 1 each time, say) no longer has a later attempt's telemetry and usage
  silently dropped as duplicates. Keys for events already in the log are
  unchanged.

`BusClient.pause_task` and `resume_task` keep a unique default key per call,
because a task can be paused and resumed more than once; their docstrings now
say to pass `idempotency_key` when retrying the same request.

## v0.13.2 — 2026-10-22

Hardening from an external review. No event, executor-wire, database, or
backup format changes.

### Fixes

- **No silent fallback to another bus during migration.** When only
  `agent-bus.local.json` exists, read commands and `cancel`, `retry`, and
  `decide` now stop with the rename message instead of falling back to
  `LOGPLANE_URL` or the default port, which could reach a different bus. An
  explicit `--url` still works. `logplane init` refuses to create a fresh
  config next to an old one, which would have started an empty history.
- **Demo effects are enforced by the receiver.** The approval and
  audit-triage demos used to check their ledger and then write to it as two
  steps, so two overlapping attempts of one task could both perform the
  effect. Their simulated payments system and contest platform now accept each
  `effect_id` once in a single atomic SQLite write (`refunds.db`,
  `contest-inbox.db`), and a new test runs overlapping attempts.
- **Wording matches the guarantees.** `effect_id()` gives a stable key; the
  system you call must enforce it as an idempotency key. The docs no longer
  suggest that checking before writing is equivalent. Budgets are described as
  admission control rather than a billing cutoff, and every demo says that its
  agents' outputs, token counts, and costs are simulated.
- **No false lease expiry when the PM falls behind.** The PM applies events one
  at a time and checks leases against the clock. On a busy host it could read
  an old heartbeat, expire a worker that was still alive, and hand its task to
  another attempt while the first kept running. Before expiring a lease, the
  PM now reads to the head of the log and expires only if the lease is still
  stale. This surfaced as an intermittent CI failure in the audit-triage demo.
- **Releases are validated before upload.** The publishing workflow now runs
  the regression suite and the installed-wheel check against the exact files it
  uploads, on Linux and macOS and with minimum dependencies, and publishes only
  if all of them pass.

## v0.13.1 — 2026-10-21

Fixes the project page on PyPI. No code changes.

- README images and links use absolute GitHub URLs, so the demo animations
  and documentation links work on pypi.org as well as on GitHub. A test keeps
  relative links out of the README.
- The PyPI description now shows the `pip install logplane` instructions;
  v0.13.0's still said to install from a clone.

## v0.13.0 — 2026-10-21

agent-bus is now **logplane**, and the code moves to a `src/` layout. This is
a clean break in names only: no event, executor-wire, database, or backup
format changes, and existing history replays unchanged.

### Changes

- The PyPI distribution, import package, and command are `logplane`.
  `pip install logplane`, `import logplane`, and
  `logplane demo recovery` replace their agent-bus equivalents.
- All implementation modules live in `src/logplane/` and import as
  `logplane.<module>` (for example `logplane.bus`, `logplane.cli`). The flat
  top-level modules and the `agent_bus` package are removed, with no
  compatibility shims.
- `python -m logplane` runs the CLI.
- Environment variables use the `LOGPLANE_` prefix (`LOGPLANE_TOKEN`,
  `LOGPLANE_URL`, `LOGPLANE_DB_PATH`, and the rest). `logplane init` writes
  `logplane.local.json` and keeps runtime data in `.logplane/`.
- Leftover `AGENT_BUS_*` environment variables stop the CLI, bus, PM, and demo
  worker with a message naming each replacement, rather than being ignored. An
  ignored `AGENT_BUS_TOKEN` would otherwise start an unauthenticated bus.
- When `logplane.local.json` is missing but `agent-bus.local.json` exists, the
  error says to rename the file.

### Unchanged on purpose

These identifiers are stored in event history or shared with external
adapters, so they keep their original spelling:

- the task ownership owner `agent-bus`;
- the effect-key salts behind `assignment.effect_scope` and `effect_id()`, so
  a retried task never repeats an external effect that already happened;
- the executor protocol name `agent-bus.executor` and the
  `X-Agent-Bus-Assignment-Id`, `X-Agent-Bus-Effect-Scope`, and
  `X-Agent-Bus-Protocol-Version` HTTP headers;
- the `agent_bus_conformance_probe` context key that adapters check to skip
  side effects during `adapter check`;
- the `agent-bus-backup` and `agent-bus-restore` bundle kinds, so earlier
  backups still verify and restore.

### Migrating from agent-bus

1. Stop the bus, PM, and workers.
2. Reinstall under the new name: `python -m pip uninstall agent-bus`, then
   `python -m pip install logplane` (or `python -m pip install -e .` in an
   updated checkout).
3. Rename `agent-bus.local.json` to `logplane.local.json`. Its
   `database_path` can keep pointing at `.agent-bus/events.db`; to tidy up,
   move that directory to `.logplane/` and update the path.
4. Rename environment variables from `AGENT_BUS_*` to `LOGPLANE_*` and unset
   the old ones, including in shell profiles, service files, and CI.
5. Replace `agent-bus` with `logplane` in scripts that run the command, and
   `agent_bus` with `logplane` in Python imports. Code that imported flat
   modules such as `bus` or `client` should use the public `logplane`
   package, or `logplane.bus` and similar for internals.
6. Start the bus, PM, and workers again and check `logplane doctor`.

External CLI and HTTP agents need no changes.

## v0.12.0 — 2026-10-20

Demonstrations and everyday operator ergonomics. No event, executor,
configuration, or database changes.

### Changes

- `agent-bus demo <scenario>` plays a scripted, narrated scenario against a
  real bus, PM, and workers started as separate processes in a fresh
  directory on a free port. It never touches existing history or a running
  bus, and crashes are genuine `SIGKILL`s. Scenarios: `recovery` (worker and
  PM killed mid-task), `approval` (an agent asks before an irreversible tool
  call and makes it at most once), `budget` (a workflow cost cap stops new
  work, and raising it resumes), and `audit-triage` (fan-out reviewers, a
  crashed reviewer, a human severity call, and exactly-once submission via
  `assignment.effect_id`). Stand-in agents report model usage through the
  normal telemetry sink, so every demo shows token and cost accounting, and
  the live event tail shows usage and policy events. Options: `--pace`, `--yes`, `--dir`,
  `--keep-running`, and `--read-pauses`, which holds each narration long
  enough to read for recordings and talks. The history is kept for
  inspection afterwards.
- `agent-bus submit --depends-on TASK_ID` (repeatable) creates DAG edges
  without composing raw events.
- `agent-bus demo-worker` gains `--block`, `--fail`, `--fail-permanently`,
  and `--delay`, matching the standalone `worker.py`.
- `agent-bus serve` stops promptly. Event streams now notice a departed
  client or a stop signal within about a second instead of up to 15 seconds,
  so Ctrl-C no longer waits, or hangs until a second Ctrl-C, while the PM or
  workers are connected. Idle keepalives and history re-reads keep their
  15-second cadence, and clients reconnect with their normal backoff.
- `agent-bus serve` now exits with status 2 and a short message when it
  cannot start, for example when the port is in use. It previously exited
  with uvicorn's status (1 or 3, depending on the uvicorn version); 3
  contradicted the documented "not found" meaning.
- The README is now a short introduction: an animation of
  `agent-bus demo recovery` (with `approval` and `budget` animations one click
  away), the one-command demos, install, a first task, a
  command cheat sheet, and links. Reference material moved, largely verbatim,
  to `docs/architecture.md`, `docs/operations.md`, `docs/integration.md`,
  `docs/events.md`, and `RECOVERY.md`, rewritten as current behaviour rather
  than per-version history. `scripts/record_demo.sh` re-records the animation
  with asciinema and agg.
  [`examples/audit_triage/`](examples/audit_triage/README.md) explains the
  audit pipeline and how to replace its stand-in agents with real ones.

### Validation

- 358 regression tests passed on the latest dependencies and on the declared
  minimums (one existing dependency deprecation warning). They include live
  runs of all four demo scenarios and a real `agent-bus serve` stopped with
  Ctrl-C while a client stream is open.
- Release wheel built from a clean checkout and verified by
  `scripts/check_release.py`.
- GitHub CI matrix passed for the merged demo work (PR #1).
- Live trials: all four demos on Linux and `audit-triage` on macOS, with
  every process log free of tracebacks; the bus stopped and restarted under a
  connected PM and worker, both of which resumed and completed new work.

### Upgrade and operating limits

Follow the normal [upgrade steps](COMPATIBILITY.md#upgrade-downgrade-and-deployment-versions).
Nothing is migrated, and the v0.11.0 released-database baseline continues to
pass against this release. Editable installs must be reinstalled
(`python -m pip install -e .`) so the new `demo` module is importable.

Demo agents are deterministic stand-ins with canned results; they show
coordination behaviour, not model quality. Demos use POSIX signals. The
v0.11.0 operating limits below still apply.

## v0.11.0 — 2026-09-13

Local scale and recovery hardening, preserving immutable event history and
framework-neutral agent integration.

### Changes

- Transactionally maintained, rebuildable task identity index avoids scanning
  task history for identity and dependency lookup.
- Opt-in local PM snapshots accelerate startup. Checksums, database identity,
  event anchors, and reducer fingerprints protect cache validity; invalid
  caches fall back to replay without changing authoritative history.
- Bounded-page worker admission reduces temporary history memory while
  retaining independent exact-prefix validation.
- Read-only artifact reachability/integrity audits and verified backup/restore
  bundles provide conservative local recovery tooling.

### Validation

- 276 regression tests passed (one existing dependency deprecation warning).
- Release wheel built and installed into a separate environment outside the
  checkout; version, CLI initialization, recovery/snapshot help, and core module
  import origins verified. Dependencies were reused from the host environment;
  this is not a fresh-machine dependency-resolution test.
- Benchmarks cover task lookup, replay, and worker admission memory;
  measurements are machine/workload specific, not performance guarantees.
- Live snapshot/restart and post-restore DAG checks passed.
- A 30-minute demo soak processed 939 tasks, recovered from 89 worker kills
  and 59 PM restarts, and passed 180 replay comparisons plus backup/restore.
- A real Hermes DAG recovered after worker loss and propagated its upstream
  result correctly. Missing usage for the interrupted attempt remained explicit.

Evidence and reproduction details: [recovery](RECOVERY.md),
[lookup benchmarks](benchmarks/RESULTS.md),
[replay benchmarks](benchmarks/REPLAY_RESULTS.md), and
[Hermes trial notes](examples/hermes/TRIAL_NOTES.md).

### Upgrade and operating limits

Stop writers and artifact publishers and preserve a backup before upgrading.
The task identity index is derived and backfilled without rewriting events.
PM snapshots remain opt-in (`agent-bus pm --snapshot`); they are disposable
caches, not portable authoritative history. See [recovery operations](RECOVERY.md)
for backup verification and restoring into a new directory.

This is a trusted local deployment release, not distributed coordination or
production certification. Week-long genuine-agent operation and broader live
race/scale tests remain open. Retained reducer state still grows with history.
There is no automatic artifact deletion, archival segmentation, secure erasure,
or repair of corrupted authoritative events. Artifact publication is not atomic
with database backup: quiesce publishers for a complete bundle. External effects
still require their own idempotency safeguards. Hard worker loss can leave
model spans open and usage unknown; reported cost is then incomplete.
