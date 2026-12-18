# Minimal Python agent

`ExistingAgent` contains ordinary `run(assignment)` logic. The wrapper owns
registration, heartbeats, event publishing and cancellation. The coordinator
schedules retries.

From the repository root with the [editable install](../../README.md#install)
active, check the agent without starting any services:

```sh
logplane adapter check --python-target examples.python_agent.agent:ExistingAgent
```

The probe must not produce external effects. To try a task, run `logplane init`
once, then use three terminals from the same folder with the environment active:

```sh
# Terminal 1
logplane up

# Terminal 2
python -m examples.python_agent.run_worker

# Terminal 3
logplane submit "Check the Python adapter" --capability python-example
logplane tasks
```

If the bus is not on the default port, set `LOGPLANE_URL` in terminal 2
to the URL printed by `logplane up`.
