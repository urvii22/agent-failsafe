import asyncio
import logging
import os
import secrets
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel

from .db import apply_schema, open_pool
from .engine import Engine, RunClosed, StepConflict
from .tools import HttpTools

log = logging.getLogger("failsafe")
ADMIN_TOKEN = os.getenv("ADMIN_TOKEN", "")


async def recovery_loop(engine: Engine, every_s: float = 2.0):
    while True:
        try:
            await engine.recover()
        except Exception:
            log.exception("recovery pass failed")
        await asyncio.sleep(every_s)


@asynccontextmanager
async def lifespan(app):
    pool, client = await open_pool(), HttpTools()
    await apply_schema(pool)
    app.state.engine = Engine(pool, client)
    task = asyncio.create_task(recovery_loop(app.state.engine))
    yield
    task.cancel()
    await client.close()
    await pool.close()


app = FastAPI(title="Agent Failsafe", lifespan=lifespan)


def admin(x_admin_token: str = Header("")):
    """Approvals and undo are for people, not agents. Set ADMIN_TOKEN to enforce it."""
    if ADMIN_TOKEN and not secrets.compare_digest(x_admin_token.encode(), ADMIN_TOKEN.encode()):
        raise HTTPException(401, "admin token required")


class NewRun(BaseModel):
    goal: str


class NewAction(BaseModel):
    step: str
    tool: str
    args: dict


@app.get("/")
async def home():
    return FileResponse(Path(__file__).with_name("static") / "index.html")


@app.post("/runs")
async def start(body: NewRun):
    return {"run_id": await app.state.engine.start_run(body.goal)}


@app.get("/runs")
async def runs():
    return await app.state.engine._all("SELECT * FROM runs ORDER BY created_at DESC LIMIT 50")


@app.get("/runs/{run_id}")
async def run(run_id: UUID):
    e = app.state.engine
    row = await e._one("SELECT * FROM runs WHERE id=%s", (run_id,))
    if not row:
        raise HTTPException(404, "unknown run")
    return {**row, "actions": await e._all("SELECT * FROM actions WHERE run_id=%s ORDER BY seq", (run_id,)),
            "events": await e._all("SELECT * FROM events WHERE run_id=%s ORDER BY id", (run_id,))}


@app.post("/runs/{run_id}/actions")
async def act(run_id: UUID, body: NewAction):
    try:
        return await app.state.engine.submit(run_id, body.step, body.tool, body.args)
    except (StepConflict, RunClosed) as e:
        raise HTTPException(409, str(e))
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.post("/runs/{run_id}/complete")
async def complete(run_id: UUID):
    await run(run_id)
    return {"status": await app.state.engine.complete(run_id)}


@app.post("/runs/{run_id}/undo", dependencies=[Depends(admin)])
async def undo(run_id: UUID):
    await run(run_id)
    return {"status": await app.state.engine.undo_run(run_id)}


@app.post("/actions/{action_id}/{decision}", dependencies=[Depends(admin)])
async def decide(action_id: UUID, decision: str):
    e = app.state.engine
    if decision not in ("approve", "reject") or not await e.action(action_id):
        raise HTTPException(404, "unknown action or decision")
    return await getattr(e, decision)(action_id)
