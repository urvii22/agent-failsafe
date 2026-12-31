import asyncio
import sys
from dataclasses import replace

import pytest

from bench.worker import FaultyTools
from failsafe.engine import Engine, RunClosed, StepConflict
from failsafe.tools import TOOLS, Refused

HALL = {"hall": "Audi", "start": "2027-03-01T10:00:00+05:30", "end": "2027-03-01T12:00:00+05:30"}
PAY = {"vendor": "Caterer", "amount": 5000}
MAIL = {"recipient": "a@example.com", "subject": "Hi"}


async def count(pool, table, where="active"):
    async with pool.connection() as c:
        return (await (await c.execute(f"SELECT count(*) AS n FROM sandbox.{table} WHERE {where}")).fetchone())["n"]


def faulty(monkeypatch, fault, target):
    monkeypatch.setattr("bench.worker.TOOLS_URL", "http://127.0.0.1:8012")
    return FaultyTools(fault, target)


async def test_200_simultaneous_bookings_one_wins(client, pool):
    client.http.timeout = 30
    out = await asyncio.gather(*(client.call("book_hall", f"k{i}", HALL) for i in range(200)), return_exceptions=True)
    assert sum(isinstance(r, dict) for r in out) == 1
    assert sum(isinstance(r, Refused) for r in out) == 199
    assert await count(pool, "book_hall") == 1


async def test_same_step_submitted_50_times_pays_once(engine, pool):
    run = await engine.start_run("x")
    await asyncio.gather(*(engine.submit(run, "pay", "pay_vendor", PAY) for _ in range(50)))
    assert await count(pool, "pay_vendor") == 1
    assert (await engine.submit(run, "pay", "pay_vendor", PAY))["status"] == "done"


async def test_reusing_a_step_name_for_something_else_is_refused(engine):
    run = await engine.start_run("x")
    await engine.submit(run, "pay", "pay_vendor", PAY)
    with pytest.raises(StepConflict):
        await engine.submit(run, "pay", "pay_vendor", {**PAY, "amount": 1})


@pytest.mark.parametrize("fault", ["lose_request", "lose_response", "error_after"])
@pytest.mark.parametrize("tool,args", [("pay_vendor", PAY), ("send_email", MAIL)])
async def test_unclear_outcomes_happen_exactly_once(engine, pool, monkeypatch, fault, tool, args):
    engine.client = faulty(monkeypatch, fault, tool)
    run = await engine.start_run("x")
    a = await engine.submit(run, "s", tool, args)
    if a["status"] == "awaiting_approval":
        a = await engine.approve(a["id"])
    assert a["status"] == "done"
    assert await count(pool, tool) == 1


async def test_refusal_undoes_earlier_steps(engine, pool, monkeypatch):
    engine.client = faulty(monkeypatch, "refuse", "pay_vendor")
    run = await engine.start_run("x")
    await engine.submit(run, "hall", "book_hall", HALL)
    assert (await engine.submit(run, "pay", "pay_vendor", PAY))["status"] == "failed"
    assert await count(pool, "book_hall") == 0
    assert await engine.complete(run) == "undone"
    with pytest.raises(RunClosed):
        await engine.submit(run, "more", "pay_vendor", PAY)


async def test_email_waits_for_a_person_and_can_be_rejected(engine, pool):
    run = await engine.start_run("x")
    await engine.submit(run, "hall", "book_hall", HALL)
    a = await engine.submit(run, "mail", "send_email", MAIL)
    assert a["status"] == "awaiting_approval" and await count(pool, "send_email") == 0
    assert await engine.complete(run) == "running"
    await engine.reject(a["id"])
    assert await count(pool, "send_email") == 0 and await count(pool, "book_hall") == 0


async def test_undo_reports_what_cannot_be_undone(engine, pool):
    run = await engine.start_run("x")
    await engine.submit(run, "hall", "book_hall", HALL)
    await engine.approve((await engine.submit(run, "mail", "send_email", MAIL))["id"])
    assert await engine.complete(run) == "completed"
    assert await engine.undo_run(run) == "needs_attention"
    assert await count(pool, "book_hall") == 0


async def test_never_retries_blind_when_the_tool_cannot_help(engine, pool, monkeypatch):
    engine.tools = {**TOOLS, "pay_vendor": replace(TOOLS["pay_vendor"], dedupes=False, can_lookup=False)}
    engine.client = faulty(monkeypatch, "lose_response", "pay_vendor")
    run = await engine.start_run("x")
    assert (await engine.submit(run, "pay", "pay_vendor", PAY))["status"] == "unknown"
    assert await count(pool, "pay_vendor") == 1
    assert await engine.complete(run) == "needs_attention"


async def test_a_stale_worker_cannot_overwrite_the_new_owner(engine, pool, client):
    run = await engine.start_run("x")
    gate, entered = asyncio.Event(), asyncio.Event()

    async def freeze(point, _a):
        if point == "after_call":
            entered.set()
            await gate.wait()

    slow = Engine(pool, client, lease_s=0.1, hook=freeze)
    old = asyncio.create_task(slow.submit(run, "pay", "pay_vendor", PAY))
    await entered.wait()
    await asyncio.sleep(0.2)
    assert await engine.recover() == 1
    before = await engine._one("SELECT * FROM actions WHERE run_id=%s", (run,))
    gate.set()
    await old
    assert await engine.action(before["id"]) == before
    assert before["status"] == "done" and await count(pool, "pay_vendor") == 1


@pytest.mark.parametrize("point", ["crash_before_call", "crash_after_call"])
async def test_killed_process_recovers(pool, point):
    async def life(n):
        p = await asyncio.create_subprocess_exec(sys.executable, "-m", "bench.worker", "engine", point, "pay_vendor", "t", n)
        return await p.wait()

    assert await life("1") == 137
    assert await life("2") == 0
    for t in ("book_hall", "pay_vendor", "send_email"):
        assert await count(pool, t) == 1
