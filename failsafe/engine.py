"""The engine: journal first, act second, and never guess about an unclear outcome."""
import asyncio
from uuid import UUID

from psycopg.types.json import Jsonb

from .tools import TOOLS, Ambiguous, NotDelivered, Refused


class StepConflict(Exception):
    """The same step name was reused for a different action."""


class RunClosed(Exception):
    """The run no longer accepts actions."""


async def _no_hook(point: str, action: dict) -> None:
    return None


class Engine:
    def __init__(self, pool, client, tools=TOOLS, lease_s=30.0, max_attempts=4, backoff_s=0.1,
                 hook=_no_hook):
        self.pool, self.client, self.tools = pool, client, tools
        self.lease_s, self.max_attempts, self.backoff_s = lease_s, max_attempts, backoff_s
        self.hook = hook  # lets the failure tester kill the process at exact points

    # ---------------------------------------------------------------- helpers
    async def _one(self, sql, args=()):
        async with self.pool.connection() as c:
            return await (await c.execute(sql, args)).fetchone()

    async def _all(self, sql, args=()):
        async with self.pool.connection() as c:
            return await (await c.execute(sql, args)).fetchall()

    async def _event(self, run_id, step, kind, detail=None):
        async with self.pool.connection() as c:
            await c.execute("INSERT INTO events (run_id, step, kind, detail) VALUES (%s,%s,%s,%s)",
                            (run_id, step, kind, detail))

    async def action(self, action_id):
        return await self._one("SELECT * FROM actions WHERE id=%s", (action_id,))

    async def _settle(self, a, status, result=None, error=None) -> bool:
        """Record an outcome, but only if we still own the action."""
        async with self.pool.connection() as c:
            cur = await c.execute(
                "UPDATE actions SET status=%s, result=%s, error=%s, lease_until=NULL "
                "WHERE id=%s AND fence=%s AND status='executing'",
                (status, Jsonb(result) if result is not None else None, error, a["id"], a["fence"]))
            if cur.rowcount:
                await c.execute("INSERT INTO events (run_id, step, kind, detail) VALUES (%s,%s,%s,%s)",
                                (a["run_id"], a["step"], status, error))
                if status == "unknown":
                    await c.execute("UPDATE runs SET status='needs_attention' "
                                    "WHERE id=%s AND status='running'", (a["run_id"],))
            return bool(cur.rowcount)

    async def _claim(self, action_id):
        """Take the action if it is free, or if the worker holding it has died."""
        async with self.pool.connection() as c:
            run = await (await c.execute(
                "SELECT r.status FROM runs r JOIN actions a ON a.run_id=r.id WHERE a.id=%s "
                "FOR SHARE OF r", (action_id,))).fetchone()
            if not run or run["status"] != "running":
                return None
            return await (await c.execute(
                "UPDATE actions SET status='executing', attempts=attempts+1, fence=fence+1, "
                "lease_until=now()+make_interval(secs=>%s) WHERE id=%s AND (status IN "
                "('pending','approved') OR (status='executing' AND lease_until<now())) RETURNING *",
                (self.lease_s, action_id))).fetchone()

    async def _renew(self, a) -> bool:
        return bool(await self._one(
            "UPDATE actions SET lease_until=now()+make_interval(secs=>%s) "
            "WHERE id=%s AND fence=%s AND status='executing' RETURNING id",
            (self.lease_s, a["id"], a["fence"])))

    # ---------------------------------------------------------------- public API
    async def start_run(self, goal: str) -> UUID:
        return (await self._one("INSERT INTO runs (goal) VALUES (%s) RETURNING id", (goal,)))["id"]

    async def submit(self, run_id, step: str, tool: str, args: dict) -> dict:
        """Run one step at most once. Calling again with the same step returns the saved outcome."""
        if tool not in self.tools:
            raise ValueError(f"unknown tool {tool}")
        first = "awaiting_approval" if self.tools[tool].needs_approval else "pending"
        async with self.pool.connection() as c:
            run = await (await c.execute("SELECT status FROM runs WHERE id=%s FOR SHARE",
                                         (run_id,))).fetchone()
            if not run:
                raise ValueError("unknown run")
            if run["status"] == "running":
                new = await (await c.execute(
                    "INSERT INTO actions (run_id, step, tool, args, status) VALUES (%s,%s,%s,%s,%s) "
                    "ON CONFLICT (run_id, step) DO NOTHING RETURNING id",
                    (run_id, step, tool, Jsonb(args), first))).fetchone()
                if new:
                    await c.execute("INSERT INTO events (run_id, step, kind, detail) VALUES (%s,%s,%s,%s)",
                                    (run_id, step, first, tool))
            a = await (await c.execute("SELECT * FROM actions WHERE run_id=%s AND step=%s",
                                       (run_id, step))).fetchone()
        if not a:
            raise RunClosed(f"run is {run['status']}")
        if a["tool"] != tool or a["args"] != args:
            raise StepConflict(f"step '{step}' was already used for a different action")
        return await self._drive(a["id"])

    async def approve(self, action_id) -> dict:
        a = await self._one("UPDATE actions SET status='approved' WHERE id=%s AND "
                            "status='awaiting_approval' RETURNING *", (action_id,))
        if a:
            await self._event(a["run_id"], a["step"], "approved")
        return await self._drive(action_id)

    async def reject(self, action_id) -> dict:
        a = await self._one("UPDATE actions SET status='rejected' WHERE id=%s AND "
                            "status='awaiting_approval' RETURNING *", (action_id,))
        if a:
            await self._event(a["run_id"], a["step"], "rejected")
            await self.undo_run(a["run_id"])
        return await self.action(action_id)

    async def complete(self, run_id) -> str:
        async with self.pool.connection() as c:
            await c.execute("SELECT 1 FROM runs WHERE id=%s FOR UPDATE", (run_id,))
            await c.execute(
                "UPDATE runs SET status='completed' WHERE id=%s AND status='running' AND NOT EXISTS "
                "(SELECT 1 FROM actions WHERE run_id=%s AND status<>'done')", (run_id, run_id))
        return (await self._one("SELECT status FROM runs WHERE id=%s", (run_id,)))["status"]

    async def undo_run(self, run_id) -> str:
        await self._one("UPDATE runs SET status='undoing' WHERE id=%s AND status IN "
                        "('running','completed','needs_attention') RETURNING id", (run_id,))
        return await self._drive_undo(run_id)

    async def recover(self) -> int:
        """Pick up work left behind by crashed workers. Safe to run from many processes."""
        stuck = await self._all("SELECT a.id FROM actions a JOIN runs r ON r.id=a.run_id WHERE "
                                "r.status='running' AND (a.status='approved' OR "
                                "(a.status='executing' AND a.lease_until<now()))")
        failed = await self._all("SELECT DISTINCT r.id FROM runs r LEFT JOIN actions a ON a.run_id=r.id "
                                 "WHERE r.status='undoing' OR (r.status='running' AND "
                                 "a.status IN ('failed','rejected'))")
        for row in stuck:
            await self._drive(row["id"])
        for row in failed:
            await self.undo_run(row["id"])
        return len(stuck) + len(failed)

    # ---------------------------------------------------------------- execution
    async def _drive(self, action_id) -> dict:
        a = await self._claim(action_id)
        if not a:
            return await self.action(action_id)  # finished, waiting, or someone else has it
        tool, key = self.tools[a["tool"]], str(a["id"])
        maybe_happened = a["attempts"] > 1  # an earlier worker died part-way through
        if maybe_happened:
            await self._event(a["run_id"], a["step"], "recovering")
        error = None
        for attempt in range(self.max_attempts):
            if attempt:
                await asyncio.sleep(self.backoff_s * 2 ** (attempt - 1))
                if not await self._renew(a):
                    return await self.action(action_id)
            try:
                if maybe_happened:
                    if tool.can_lookup:
                        found = await self.client.lookup(tool.name, key)
                        if found is not None:
                            await self._event(a["run_id"], a["step"], "found_already_done")
                            await self._settle(a, "done", found)
                            return await self.action(action_id)
                    elif not tool.dedupes:
                        error = "outcome unknown and the tool cannot tell us; not retrying"
                        break
                await self.hook("before_call", a)
                result = await self.client.call(tool.name, key, a["args"])
                await self.hook("after_call", a)
                await self._settle(a, "done", result)
                return await self.action(action_id)
            except Refused as e:
                if await self._settle(a, "failed", error=str(e)):
                    await self.undo_run(a["run_id"])
                return await self.action(action_id)
            except NotDelivered as e:
                error = str(e)
            except Ambiguous as e:
                error, maybe_happened = str(e), True
            await self._event(a["run_id"], a["step"], "retrying", error)
        await self._settle(a, "unknown", error=error)
        return await self.action(action_id)

    async def _drive_undo(self, run_id) -> str:
        """Reverse finished steps, newest first. Undo calls are idempotent, so repeats are safe."""
        clean = True
        rows = await self._all("SELECT *, lease_until<now() AS expired FROM actions WHERE run_id=%s "
                               "ORDER BY seq DESC", (run_id,))
        for a in rows:
            tool, key, status = self.tools[a["tool"]], str(a["id"]), a["status"]
            if status == "executing" and not a["expired"]:
                return "undoing"  # a live worker is mid-call; recover() finishes this later
            if status in ("pending", "awaiting_approval", "approved"):
                await self._mark(a, "skipped")
                continue
            if status in ("executing", "unknown"):
                happened = await self._happened(tool, key)
                if happened is None:
                    clean = False
                    continue
                if not happened:
                    await self._mark(a, "skipped")
                    continue
                status = "done"
            if status == "done":
                if not tool.undoable:
                    await self._event(run_id, a["step"], "cannot_undo")
                    clean = False
                elif await self._undo_call(tool, key):
                    await self._mark(a, "undone")
                else:
                    clean = False
        final = "undone" if clean else "needs_attention"
        await self._one("UPDATE runs SET status=%s WHERE id=%s AND status='undoing' RETURNING id",
                        (final, run_id))
        return (await self._one("SELECT status FROM runs WHERE id=%s", (run_id,)))["status"]

    async def _mark(self, a, status):
        await self._one("UPDATE actions SET status=%s, fence=fence+1, lease_until=NULL WHERE id=%s "
                        "RETURNING id", (status, a["id"]))
        await self._event(a["run_id"], a["step"], status)

    async def _happened(self, tool, key) -> bool | None:
        if tool.can_lookup:
            for n in range(self.max_attempts):
                try:
                    return await self.client.lookup(tool.name, key) is not None
                except (Ambiguous, NotDelivered):
                    await asyncio.sleep(self.backoff_s * 2 ** n)
        return None

    async def _undo_call(self, tool, key) -> bool:
        for n in range(self.max_attempts):
            try:
                await self.client.undo(tool.name, key)
                return True
            except Refused:
                return False
            except (Ambiguous, NotDelivered):
                await asyncio.sleep(self.backoff_s * 2 ** n)
        return False
