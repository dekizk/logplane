# Claude Code: a Logplane worker

This optional example runs one non-interactive Claude Code turn (`claude -p`)
per assignment. Logplane owns registration, heartbeats, leases, retries and
completion. Claude Code owns the agent turn. Nothing here is imported by
Logplane's core.

Each assignment starts a fresh Claude Code process that exits when it's done.
It does not share context or memory with any interactive Claude session.

## Choose how Claude Code authenticates

You must pick one with `--auth`; there is no default, because the two are
billed differently.

| | `--auth login` | `--auth api-key` |
|---|---|---|
| Uses | your normal Claude Code login, for example a subscription | `ANTHROPIC_API_KEY`, billed through the Claude API |
| Runs | `claude --safe-mode -p` | `claude --bare -p` |
| Loads | your user-level permission settings only. `--safe-mode` keeps hooks, plugins, skills, `CLAUDE.md`, MCP servers and auto memory off; project and local settings from the working directory never load | nothing from your machine: no settings, hooks, plugins, skills, MCP servers, auto memory or `CLAUDE.md` |
| Best for | trying it with what you already pay for | the same behaviour on every machine, CI, sharing a setup |

**Both modes make sure the run uses the authentication you chose.**

1. **Before any work**, the worker removes every variable that would switch
   authentication or provider from Claude Code's environment: all
   `ANTHROPIC_*` (keys, tokens, gateways and base URLs, profiles, workload
   identity federation), the Bedrock, Google Cloud and Foundry switches
   (`CLAUDE_CODE_USE_*`) and Bedrock's own key. Login mode keeps the Claude
   login's own `CLAUDE_CODE_OAUTH_*` variables; api-key mode keeps only
   `ANTHROPIC_API_KEY`. The worker prints the names it removed, never the
   values.
2. **Login mode, before any work**: the worker runs `claude auth status` and
   refuses to start unless it reports a Claude login (`claude.ai` or
   `oauth_token`). The check sees the same settings a worker run does: it runs
   in an empty folder with the cleaned environment, so it reads your user and
   managed settings, like the worker, and no project settings from the folder
   you launched from. An `apiKeyHelper`, a credential, or a provider switch in
   your user settings is caught here.
3. **Every run**: Claude Code's own init message reports where its credential
   came from. It must be `none` (a Claude login) in login mode and
   `ANTHROPIC_API_KEY` in api-key mode, or the run's outcome is discarded as
   `claude_wrong_auth`. That message doesn't name the provider, which is why
   step 2 exists for login mode.

`--load-user-config` turns your customizations back on (no `--safe-mode`). Your
hooks then run, and **hooks can run commands**, whatever tools Claude itself
has. Use it only if you want that.

**Api-key mode** refuses to start without `ANTHROPIC_API_KEY`. Set it in your
own shell; it is never written to evidence or logs. Bare mode reads no settings
files, and with the overrides above removed, the key is what it uses. A gateway
set with `ANTHROPIC_BASE_URL` is removed too, so the key goes to Anthropic's API.

Organization-managed settings (managed policy) apply in every mode, including
policy-configured hooks; this adapter cannot switch those off.

## What Claude may do

By default, nothing but answer: built-in tools are off (`--tools ""`), MCP tools
and slash commands are disabled, anything that would need approval is denied
(`--permission-mode dontAsk`), and the session is not saved. Claude is given
tools to edit files or run commands only through `--gated-tools`, below. (In login mode with
`--load-user-config`, your own hooks can still run commands, as above.)

With `--read-only-tools`, Claude may also use Read, Grep and Glob, which suits
reviews. The boundary is Claude Code's permission system, not the adapter:
reads inside the working directory need no approval, and reads elsewhere would,
so `dontAsk` denies them. Two things could widen that, and the worker refuses
to start if it finds either:

- in login mode, user-level permission rules that grant more:
  `permissions.additionalDirectories`, or `Read`, `Grep` or `Glob` allow rules
  in your Claude Code `settings.json`;
- in either mode, symlinks inside the working directory that point outside it.

Managed policy can still grant more, and the check covers only your user
settings file. For material that must not leave a folder, use `--auth api-key`
on a copy of just that folder.

With `--gated-tools Bash,Edit` (any of Bash, Edit, MultiEdit, Write,
NotebookEdit, WebFetch, WebSearch), Claude gets those tools behind Logplane's
[tool-call approvals](../../docs/operations.md#tool-call-approvals). The worker
passes a `PreToolUse` hook with `--settings`; each call to a gated tool waits
for a standing rule or for `logplane approve` / `logplane deny`, and the run
continues with the answer. The gate is only in force when that hook loads, so
the worker refuses to start wherever it would not.

- **It needs `--auth login --load-user-config`.** Hooks do not run in safe
  mode, and loading your configuration also loads your other customizations.
  The worker refuses to start if your user settings already allow a gated tool.
- **It is refused with `--auth api-key`.** Bare mode runs no hooks, even one
  passed with `--settings`. In a live bare run the gate recorded nothing and
  Claude Code still ran `git status` (see the [trial notes](TRIAL_NOTES.md)),
  so the `dontAsk` permission mode is not a substitute for the gate.
- Time spent waiting for an answer does not count against `--timeout`. One
  call waits at most `--approval-wait` seconds (default 3600) and is then
  denied. Raise `--max-turns` and `--max-budget-usd` for multi-step work.
- **Tried live with `--auth login --load-user-config`** (see the
  [trial notes](TRIAL_NOTES.md)): the hook loaded, approvals were honoured
  under `dontAsk`, the same attempt continued after each answer, an
  unanswered call was denied, and a deny rule stopped `git push`.

Each call is bounded by a worker timeout, a turn limit (`--max-turns`, default
4), and Claude Code's own spending stop (`--max-budget-usd`, default $0.50).
Timeouts and cancellation terminate the whole process group. Charges already
incurred cannot be undone.

When Claude Code reports a plan usage limit ("You've hit your 5-hour limit ·
resets 2:50pm"), the attempt ends as the retryable `claude_usage_limit` with a
wait until the reset time plus a minute, or 30 minutes when no time can be
read. Logplane holds the task until then; the retry needs the task to have a
retry left.

Results come back through Claude Code's structured output (`--json-schema`), so
the outcome is validated rather than parsed out of free text. If a run finishes
without structured output, the adapter accepts a reply that is exactly the
outcome JSON, and records which path it used as `outcome_source`.

Each run's init message also lists the tools the session really had. A run
reporting any MCP tool, or a tool that runs commands, edits files or reaches
the network, is discarded as `claude_unexpected_tools`. The report keeps the
tool list, the credential source, the model and the Claude Code version.

## Try one task

From the repository root, with the development install from the root README:

```sh
.venv/bin/python -m examples.claude_code.live_smoke --yes --auth login
# or, with ANTHROPIC_API_KEY set in your shell:
.venv/bin/python -m examples.claude_code.live_smoke --yes --auth api-key
```

`--yes` approves one paid call. The script starts a separate bus and
coordinator, runs a Claude Code worker, submits one task returning
`{"value": 42}`, and checks four things: one attempt, the expected result, the
replayed state, and that the call's tokens and cost reached Logplane's
workflow accounting. It prints the evidence directory. Add `--model sonnet` (or
another alias or name) to choose a model, and `--claude-command PATH` if
`claude` is not on your PATH.

## Connect to your own bus

```sh
.venv/bin/python -m examples.claude_code.run_worker --auth login \
  --working-directory ~/src/my-project --read-only-tools
```

Then send it work:

```sh
logplane submit "Summarise how authentication works in this project" --capability claude
```

Useful options: `--name`, `--capability` (repeatable, default `claude`),
`--model`, `--effort`, `--timeout`, `--max-turns`, `--max-budget-usd`,
`--capacity`, and `--record FILE` to keep a JSONL record of each assignment and
outcome.

## Budgets

The worker reports each call's tokens and Claude Code's cost estimate to
Logplane, so a workflow cost cap covers Claude workers too:

```sh
logplane policy WORKFLOW_ID --max-cost 2.00 \
  --reserve-cost-per-assignment 0.50 --reason "Claude budget"
```

Reserving the same amount as `--max-budget-usd` means a single call can't take
the workflow far past its cap. The cost is Claude Code's client-side estimate
at API prices: it can differ from your bill, and under a subscription login it
is not what you are charged. Use `--no-telemetry` to stop reporting usage.

## Check the approval gate

```sh
.venv/bin/python -m examples.claude_code.gate_trial                       # stand-in agent, free
.venv/bin/python -m examples.claude_code.gate_trial --agent claude --yes  # real Claude Code, paid
```

The gate trial runs two tasks behind `--gated-tools Bash,Write,Edit` in a
scratch repository with isolated Git settings. It answers only the exact
scripted tool calls in order, denies unexpected requests, and prints PASS or
FAIL for eight checks: rule decisions, a slow answer, an unanswered call, an
expired request, and a denied `git push`. The stand-in replaces only the
model. See the [testing routine](../../docs/testing.md#the-gate-trial).

## Tests and status

`tests/test_claude_code_example.py` covers both auth modes, removal of every
authentication and provider switch in both modes, the `claude auth status` check
against the worker's own settings, the per-run credential and tool checks, safe mode
and its opt-out, the read boundary checks, the locked-down flags, prompt
delivery on stdin, every outcome and failure mapping, timeout, cancellation of
a running process, the output limit, usage reporting, and an end-to-end run
through a live bus, all with a stand-in `claude` and no credentials.
`tests/test_gate_trial.py` runs the gate trial with its stand-in agent.

See [TRIAL_NOTES.md](TRIAL_NOTES.md) for live runs.
