"""MCP server: lets an AI agent act only through the engine.

There is deliberately no approve or undo tool here. The agent cannot approve its own actions.
"""
from contextlib import asynccontextmanager

from mcp.server import MCPServer

from .db import apply_schema, open_pool
from .engine import Engine, RunClosed, StepConflict
from .tools import HttpTools

state: dict = {}


@asynccontextmanager
async def lifespan(_server):
    pool, client = await open_pool(), HttpTools()
    await apply_schema(pool)
    state["engine"] = Engine(pool, client)
    yield {}
    await client.close()
    await pool.close()


server = MCPServer("agent-failsafe", lifespan=lifespan, instructions=(
    "Call start_run once, then give every action a short unique step name. If a call fails or you are "
    "unsure it worked, repeat it with the SAME step name and arguments: it will not run twice. "
    "'awaiting_approval' means a person must decide; check with run_status. Finish with complete_run."))


async def _submit(run_id, step, tool, args) -> dict:
    try:
        a = await state["engine"].submit(run_id, step, tool, args)
    except (StepConflict, RunClosed, ValueError) as e:
        return {"status": "rejected_by_engine", "error": str(e)}
    return {"step": step, "status": a["status"], "result": a["result"], "error": a["error"]}


@server.tool()
async def start_run(goal: str) -> dict:
    """Start a run for one goal. Returns the run_id the other tools need."""
    return {"run_id": str(await state["engine"].start_run(goal))}


@server.tool()
async def book_hall(run_id: str, step: str, hall: str, start: str, end: str) -> dict:
    """Book a hall. Times are ISO 8601 with a UTC offset."""
    return await _submit(run_id, step, "book_hall", {"hall": hall, "start": start, "end": end})


@server.tool()
async def pay_vendor(run_id: str, step: str, vendor: str, amount: int) -> dict:
    """Pay a vendor a whole amount in rupees (sandbox only)."""
    return await _submit(run_id, step, "pay_vendor", {"vendor": vendor, "amount": amount})


@server.tool()
async def send_email(run_id: str, step: str, recipient: str, subject: str) -> dict:
    """Queue an email (sandbox only). It waits for a person to approve it."""
    return await _submit(run_id, step, "send_email", {"recipient": recipient, "subject": subject})


@server.tool()
async def run_status(run_id: str) -> dict:
    """See the run's status and every step so far."""
    e = state["engine"]
    r = await e._one("SELECT status FROM runs WHERE id=%s", (run_id,))
    rows = await e._all("SELECT step, tool, status, error FROM actions WHERE run_id=%s ORDER BY seq", (run_id,))
    return {"status": r["status"] if r else "unknown run", "steps": rows}


@server.tool()
async def complete_run(run_id: str) -> dict:
    """Mark the run complete once every step is done."""
    return {"status": await state["engine"].complete(run_id)}


if __name__ == "__main__":
    server.run()
