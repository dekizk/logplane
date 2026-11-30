"""A stand-in for the ``claude`` command, for the gate trial. No model calls.

It takes the same arguments the Claude Code worker passes, finds the
``PreToolUse`` hook in ``--settings`` exactly as Claude Code would, and puts a
fixed list of tool calls through it. A call the hook allows is carried out; the
first call it denies ends the run with a ``blocked`` outcome, which is how
Claude Code behaves under the worker's prompt. So everything outside the model
is real: the worker, the hook process, the gate, the rules and the bus.

Which calls it makes is chosen by ``gate_trial_step`` in the assignment's
context (see ``CALLS``).
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

# (tool name, tool input) per step. File paths are made absolute, as Claude
# Code's file tools require.
CALLS = {
    "wait": [
        ("Bash", {"command": "git status"}),
        ("Write", {"file_path": "WAIT.md", "content": "written after a slow approval\n"}),
        ("Bash", {"command": "git add WAIT.md"}),
    ],
    "commit": [
        ("Write", {"file_path": "NOTES.md", "content": "gate trial\n"}),
        ("Bash", {"command": "git add NOTES.md"}),
        ("Bash", {"command": 'git commit -m "gate trial"'}),
        ("Bash", {"command": "git push origin main"}),
    ],
}


def hook_command(argv: list[str]) -> tuple[str, float]:
    settings = json.loads(argv[argv.index("--settings") + 1])
    hook = settings["hooks"]["PreToolUse"][0]["hooks"][0]
    return hook["command"], float(hook.get("timeout", 60))


def ask_hook(command: str, timeout: float, call: dict) -> tuple[str, str]:
    """Run the hook the way Claude Code does. Anything unexpected is a denial."""
    try:
        done = subprocess.run(command, shell=True, input=json.dumps(call), capture_output=True,
                              text=True, timeout=timeout)
        answer = json.loads(done.stdout)["hookSpecificOutput"]
        return answer["permissionDecision"], answer.get("permissionDecisionReason", "")
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError) as exc:
        return "deny", f"the hook did not answer ({type(exc).__name__})"


def carry_out(tool: str, tool_input: dict) -> str:
    if tool == "Write":
        Path(tool_input["file_path"]).write_text(tool_input["content"], encoding="utf-8")
        return "written"
    done = subprocess.run(tool_input["command"], shell=True, capture_output=True, text=True,
                          timeout=60)
    return f"exit {done.returncode}"


def main(argv: list[str]) -> int:
    if argv == ["auth", "status"]:
        print(json.dumps({"loggedIn": True, "authMethod": "claude.ai"}))
        return 0
    prompt = sys.stdin.read()
    assignment = json.loads(prompt.split("Assignment:\n", 1)[1])
    step = (assignment.get("context") or {}).get("gate_trial_step")
    granted = [tool for tool in argv[argv.index("--tools") + 1].split(",") if tool]
    print(json.dumps({
        "type": "system", "subtype": "init", "apiKeySource": "none",
        "tools": [*granted, "StructuredOutput"], "model": "gate-trial-stand-in",
        "mcp_servers": [], "permissionMode": "dontAsk",
        "claude_code_version": "stand-in", "cwd": os.getcwd()}), flush=True)

    command, timeout = hook_command(argv)
    log, denied = [], None
    for number, (tool, tool_input) in enumerate(CALLS.get(step, []), 1):
        if "file_path" in tool_input:
            tool_input = {**tool_input, "file_path": str(Path.cwd() / tool_input["file_path"])}
        decision, reason = ask_hook(command, timeout, {
            "hook_event_name": "PreToolUse", "tool_name": tool, "tool_input": tool_input,
            "tool_use_id": f"standin-{assignment['assignment_id']}-{number}"})
        shown = tool_input.get("command") or tool_input.get("file_path")
        if decision != "allow":
            denied = f"{tool} {shown} was denied ({reason})"
            log.append(denied)
            break
        log.append(f"{tool} {shown}: {carry_out(tool, tool_input)}")

    if step not in CALLS:
        outcome = {"status": "permanent_failure", "code": "stand_in_no_step",
                   "reason": "the assignment's context has no known gate_trial_step"}
    elif denied:
        outcome = {"status": "blocked", "reason": denied + ". Calls so far: " + "; ".join(log)}
    else:
        outcome = {"status": "completed", "summary": "; ".join(log), "result_json": "{}"}
    print(json.dumps({"type": "assistant", "message": {"content": []}}))
    print(json.dumps({
        "type": "result", "subtype": "success", "is_error": False, "num_turns": len(log) + 1,
        "total_cost_usd": 0.0, "usage": {"input_tokens": 0, "output_tokens": 0},
        "modelUsage": {"gate-trial-stand-in": {}}, "permission_denials": [],
        "result": "", "structured_output": outcome}))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
