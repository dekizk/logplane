"""Start a Claude Code worker against an existing bus.

Choose how Claude Code authenticates with --auth:
  login    your normal Claude Code login (for example a subscription), checked
           with `claude auth status` before any work; runs in --safe-mode
           unless you pass --load-user-config
  api-key  claude --bare, billed to ANTHROPIC_API_KEY
"""

import argparse
import os
import uuid
from pathlib import Path

from examples.claude_code.claude_code_executor import (
    AUTH_MODES, EFFORT_LEVELS, GATEABLE_TOOLS, ClaudeCodeExecutor,
)
from examples.openclaw.run_worker import RecordingExecutor
from logplane.client import BusClient
from logplane.runtime import WorkerRuntime
from logplane.telemetry import BusTelemetrySink, ProducerIdentity

ADAPTER_VERSION = "0.1.0"


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--auth", required=True, choices=AUTH_MODES,
                        help="login: your Claude Code login; api-key: --bare with ANTHROPIC_API_KEY")
    parser.add_argument("--bus-url", default=os.environ.get("LOGPLANE_URL", "http://127.0.0.1:8765"))
    parser.add_argument("--name", default="claude")
    parser.add_argument("--capability", action="append", dest="capabilities", default=[],
                        help="advertised capability; repeat for more (default: claude)")
    parser.add_argument("--claude-command", default="claude")
    parser.add_argument("--working-directory", required=True, type=Path,
                        help="where Claude Code runs; with --read-only-tools, what it may read")
    parser.add_argument("--model", help="model alias or name; defaults to Claude Code's own default")
    parser.add_argument("--effort", choices=EFFORT_LEVELS)
    parser.add_argument("--load-user-config", action="store_true",
                        help="login mode: load your hooks, plugins, skills, CLAUDE.md and auto "
                             "memory instead of --safe-mode (hooks can run commands)")
    parser.add_argument("--read-only-tools", action="store_true",
                        help="allow Read, Grep and Glob in the working directory (default: no tools)")
    parser.add_argument("--gated-tools", default="", metavar="TOOLS",
                        help="comma-separated tools to grant behind Logplane's approval gate "
                             f"({', '.join(GATEABLE_TOOLS)}); each call waits for a standing "
                             "rule or `logplane approve`. Needs --auth login with "
                             "--load-user-config; refused with --auth api-key, where "
                             "the gate cannot run")
    parser.add_argument("--approval-wait", type=float, default=3600.0,
                        help="seconds one gated tool call may wait for an answer before it is "
                             "denied; this time does not count against --timeout")
    parser.add_argument("--timeout", type=float, default=300.0,
                        help="seconds of the agent's own time per assignment")
    parser.add_argument("--max-turns", type=int, default=4)
    parser.add_argument("--max-budget-usd", type=float, default=0.50,
                        help="Claude Code's own spending stop for one assignment")
    parser.add_argument("--capacity", type=int, default=1)
    parser.add_argument("--heartbeat-seconds", type=float, default=2.0)
    parser.add_argument("--no-telemetry", action="store_true",
                        help="do not report usage to Logplane (workflow budgets will not see it)")
    parser.add_argument("--record", type=Path,
                        help="append received assignments and returned outcomes to this JSONL file")
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    instance_id = uuid.uuid4().hex
    bus = BusClient(args.bus_url, actor=args.name)
    telemetry = None if args.no_telemetry else BusTelemetrySink(
        bus, producer=ProducerIdentity("examples.claude_code", instance_id, ADAPTER_VERSION))
    executor = ClaudeCodeExecutor(
        auth=args.auth, working_directory=args.working_directory,
        command=(args.claude_command,), model=args.model, effort=args.effort,
        read_only_tools=args.read_only_tools, timeout=args.timeout, max_turns=args.max_turns,
        max_budget_usd=args.max_budget_usd, telemetry_sink=telemetry,
        load_user_config=args.load_user_config,
        gated_tools=tuple(tool.strip() for tool in args.gated_tools.split(",") if tool.strip()),
        gate_bus_url=args.bus_url, gate_actor=args.name, approval_wait=args.approval_wait,
    )
    worker_executor = (RecordingExecutor(executor, args.record, report_key="claude_report")
                       if args.record else executor)
    runtime = WorkerRuntime(bus, name=args.name, executor=worker_executor, instance_id=instance_id,
                            capacity=args.capacity, capabilities=args.capabilities or ["claude"],
                            heartbeat_seconds=args.heartbeat_seconds)
    details = [f"auth={args.auth}"]
    if executor.auth_method:
        details.append(f"verified login: {executor.auth_method}")
    if args.auth == "login":
        details.append("user customizations loaded" if args.load_user_config else "safe mode")
    if executor.gated_tools:
        details.append("approval gate on " + ", ".join(executor.gated_tools))
    if executor.removed_variables:
        details.append("ignoring " + ", ".join(executor.removed_variables))
    print(f"[{args.name}] Claude Code worker, " + "; ".join(details), flush=True)
    try:
        runtime.run()
    except KeyboardInterrupt:
        print(f"[{args.name}] stopped", flush=True)
    finally:
        executor.close()
    # Non-zero only when the disconnect timeout stopped the worker, so a
    # supervisor can restart it on failure.
    if runtime.exit_code:
        raise SystemExit(runtime.exit_code)


if __name__ == "__main__":
    main()
