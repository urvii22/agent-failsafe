# Agent Failsafe

A crash-safe action engine for AI agents, in Python. It sits between an agent and the tools it uses, so a timeout, crash or refusal does not lead to double payments or half-finished jobs.

An agent planning an event books a hall, pays a vendor and emails guests. The payment request times out. Did it go through? Retrying may pay twice; stopping leaves a hall booked for nothing. This engine records every action before it runs, checks what really happened before retrying, and undoes earlier steps if a later one fails.

## Results

400 tasks per approach (50 for each of 8 cases, 7 of them with injected failures), measured by counting what the tools actually did:

| | Naive retries | Idempotency keys only | Failsafe engine |
|---|---|---|---|
| Duplicate actions | 92 | 62 | **15** |
| Half-finished tasks | 152 | 36 | **0** |
| Median time, no faults | 14.1 ms | 13.4 ms | 22.4 ms |

The 15 remaining duplicates are a limit worth knowing: when the network delivers one email request twice and the email provider cannot dedupe, no caller can prevent it. Full table: [bench/RESULTS.md](bench/RESULTS.md).

These use a scripted agent, a local sandbox and one injected failure per task. They compare approaches; they are not production figures.

## How it works

```
AI agent --MCP--+
                +--> engine --> tools (hall, payment, email)
your code -HTTP-+      |
                   PostgreSQL: runs, actions, events <-- dashboard (approve, reject, undo)
```

- **Journal first.** An action is stored with a unique ID before anything is sent. The ID doubles as its idempotency key.
- **Look before retrying.** After an unclear result, the engine asks the tool whether the action happened. If the tool can neither answer nor dedupe, it stops and asks for a person.
- **Leases and fencing.** A crashed worker's action is taken over when its lease expires. Each takeover raises a fence number, so a slow old worker cannot overwrite the result.
- **Undo.** If a step is refused, finished steps are reversed, newest first.
- **People approve what cannot be undone.** The MCP server has no approve tool, so an agent cannot approve its own actions through it.
- **No overlapping bookings.** The sandbox uses a PostgreSQL exclusion constraint. In the tests, 200 simultaneous requests for one slot produce one booking.

## Run it

```bash
docker compose up --build      # dashboard: http://localhost:8000
pip install -r requirements.txt
python demo.py                 # makes two runs; approve the email in the dashboard
```

Without Docker, start PostgreSQL 16 with a `failsafe` database, then run each in its own terminal:

```bash
uvicorn sandbox.app:app --port 8001
uvicorn failsafe.api:app --port 8000
```

**Connect an AI agent.** With PostgreSQL and the sandbox running, add this to any MCP client:

```json
{"mcpServers": {"failsafe": {"command": "python", "args": ["-m", "failsafe.mcp_server"],
  "env": {"PYTHONPATH": "/path/to/agent-failsafe"}}}}
```

**Tests and benchmark.** Tests need a `failsafe_test` database. The benchmark wipes the database it uses.

```bash
pytest
python -m bench.run 50
```

## Limits

- The tools are a sandbox. No real money or email is involved.
- Exactly-once is not possible with a tool that offers neither deduplication nor lookup.
- The lease must be longer than one lookup plus one call, or two workers could act at once.
- Approvals are open unless `ADMIN_TOKEN` is set, and other endpoints have no login. Add authentication before exposing it.

## Layout

`failsafe/engine.py` core logic · `failsafe/tools.py` tool definitions · `failsafe/mcp_server.py` agent interface · `failsafe/api.py` HTTP API and dashboard · `sandbox/` fake tools · `bench/` failure benchmark · `tests/`
