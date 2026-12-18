# Minimal CLI agent

The agent reads one versioned JSON request from standard input and writes one
versioned JSON outcome to standard output. Configuration supplies the command,
worker identity, capabilities, timeout, and protocol version; no shell is used.

From the repository root with the [editable install](../../README.md#install)
active, run the side-effect-free check. It needs no bus:

```sh
logplane adapter check --config examples/cli_agent/adapter.json
```

Run `logplane init` once. Use three terminals from the same folder with the
virtual environment active so the config's `python` runs the installed package:

```sh
# Terminal 1
logplane up

# Terminal 2
logplane adapter run examples/cli_agent/adapter.json

# Terminal 3
logplane submit "Check the CLI adapter" --capability cli-example
logplane tasks
```

For the agent subprocess, exit code `75` means retryable failure; other
non-zero codes mean permanent failure.
