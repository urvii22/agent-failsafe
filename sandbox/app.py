"""Fake outside world: hall booking, payments and email. No real money or mail is involved.

The X-Fault header makes it misbehave on purpose:
  lose_request    stall without doing the work     lose_response  do the work, then stall
  error_after     do the work, then return 500     refuse         reject permanently
"""
import asyncio
from contextlib import asynccontextmanager
from pathlib import Path

import psycopg
from fastapi import FastAPI, Header, HTTPException
from pydantic import AwareDatetime, BaseModel

from failsafe.db import apply_schema, open_pool

STALL_S = 1.0


class Booking(BaseModel):
    hall: str
    start: AwareDatetime
    end: AwareDatetime
    task: str | None = None


class Payment(BaseModel):
    vendor: str
    amount: int
    task: str | None = None


class Email(BaseModel):
    recipient: str
    subject: str
    task: str | None = None


@asynccontextmanager
async def lifespan(app):
    app.state.pool = await open_pool(size=20)
    await apply_schema(app.state.pool, Path(__file__).with_name("schema.sql"), 7102)
    yield
    await app.state.pool.close()


app = FastAPI(title="Sandbox tools", lifespan=lifespan)
TABLES = {"book_hall", "pay_vendor", "send_email"}


async def perform(table: str, key: str | None, fault: str | None, columns: str, values: tuple) -> dict:
    if fault == "refuse":
        raise HTTPException(422, "refused by provider")
    if fault == "lose_request":
        await asyncio.sleep(STALL_S)
        raise HTTPException(503, "request lost")
    marks = ",".join(["%s"] * (len(values) + 1))
    conflict = "" if table == "send_email" else "ON CONFLICT (key) DO NOTHING"
    try:
        async with app.state.pool.connection() as c:
            row = await (await c.execute(
                f"INSERT INTO sandbox.{table} (key,{columns}) VALUES ({marks}) {conflict} RETURNING id",
                (key, *values))).fetchone()
            if not row:
                row = await (await c.execute(f"SELECT id FROM sandbox.{table} WHERE key=%s", (key,))).fetchone()
    except psycopg.errors.ExclusionViolation:
        raise HTTPException(409, "hall is already booked for that time")
    except psycopg.errors.DataError as e:
        raise HTTPException(422, str(e).splitlines()[0])
    except psycopg.errors.CheckViolation:
        raise HTTPException(422, "invalid amount")
    if fault == "lose_response":
        await asyncio.sleep(STALL_S)
    if fault == "error_after":
        raise HTTPException(500, "crashed after commit")
    return {"id": row["id"]}


@app.post("/book_hall")
async def book_hall(b: Booking, idempotency_key: str | None = Header(None), x_fault: str | None = Header(None)):
    if b.end <= b.start:
        raise HTTPException(422, "end must be after start")
    rng = psycopg.types.range.TimestamptzRange(b.start, b.end)
    return await perform("book_hall", idempotency_key, x_fault, "task,hall,during", (b.task, b.hall, rng))


@app.post("/pay_vendor")
async def pay_vendor(p: Payment, idempotency_key: str | None = Header(None), x_fault: str | None = Header(None)):
    return await perform("pay_vendor", idempotency_key, x_fault, "task,vendor,amount", (p.task, p.vendor, p.amount))


@app.post("/send_email")
async def send_email(e: Email, idempotency_key: str | None = Header(None), x_fault: str | None = Header(None)):
    return await perform("send_email", idempotency_key, x_fault, "task,recipient,subject",
                         (e.task, e.recipient, e.subject))


@app.get("/{tool}/{key}")
async def lookup(tool: str, key: str):
    if tool not in TABLES:
        raise HTTPException(400, "unknown tool")
    async with app.state.pool.connection() as c:
        row = await (await c.execute(f"SELECT id FROM sandbox.{tool} WHERE key=%s ORDER BY id LIMIT 1", (key,))).fetchone()
    if not row:
        raise HTTPException(404, "not found")
    return row


@app.delete("/{tool}/{key}")
async def undo(tool: str, key: str):
    if tool not in TABLES - {"send_email"}:
        raise HTTPException(400, "cannot be undone")
    async with app.state.pool.connection() as c:
        await c.execute(f"UPDATE sandbox.{tool} SET active=false WHERE key=%s", (key,))
    return {"ok": True}
