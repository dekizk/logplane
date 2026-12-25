# Agent examples

These examples come with the source checkout or source distribution. Run
them from its root, with the [editable install](../README.md#install) active.
If you installed only the wheel, start with the [standalone Python
walkthrough](../docs/integration.md#run-a-python-worker) instead. Nothing
under `examples/` is imported by the Logplane core.

Each example should:

- implement the public `Executor` protocol;
- let `WorkerRuntime` handle registration, heartbeats and outcomes, and the
  coordinator schedule retries;
- keep agent-specific prompts, configuration, and cancellation here;
- use fake-agent tests so the standard suite needs no credentials or paid API;
- document the authority granted to the external agent;
- avoid adding agent-specific topics to the coordination log.

Copyable examples:

- [`python_agent/`](python_agent/) wraps a Python object with `run()`;
- [`cli_agent/`](cli_agent/) uses the versioned stdin/stdout protocol;
- [`http_agent/`](http_agent/) demonstrates the guarded HTTP bridge, retry-safe
  effect identity, and cooperative cancellation;
- [`hermes/`](hermes/) is the realistic model-agent integration, including a
  one-command code review by a fleet of Hermes reviewers with a crash, a cost
  cap, and idempotent filing through a Python agent.
- [`audit_triage/`](audit_triage/) explains the `logplane demo audit-triage`
  pipeline and how to swap its stand-in stages for real agents.
- [`contest_hunt/`](contest_hunt/) runs a bug bounty contest hunt as a Logplane
  workflow: one model maps the changed code, several models (Codex, Claude Code,
  Hermes) hunt each area, one triages, and you get a ranked report. Includes the
  Templar Precept contest as a worked example, and a Codex worker
  ([`codex/`](codex/)) using your ChatGPT login in a read-only sandbox.
- [`claude_code/`](claude_code/) runs Claude Code (`claude -p`) as a worker, with
  your Claude Code login or an API key, tools off or read-only, and usage
  reported to workflow budgets.
- [`openclaw/`](openclaw/) runs OpenClaw as a tool-free worker: one task, a Hermes ->
  OpenClaw handoff, and a trial that crashes and freezes workers mid-task, each
  through a disposable live bus.
