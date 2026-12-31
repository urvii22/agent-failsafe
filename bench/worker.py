"""One planning task (book hall -> pay vendor -> email guests), run in one of three modes.

  naive   retry on any unclear failure, no idempotency keys, restart from the top after a crash
  keys    same, but every request carries a stable idempotency key
  engine  every action goes through the Failsafe engine
"""
import asyncio
import os
import sys

from failsafe.db import open_pool
from failsafe.engine import Engine
from failsafe.tools import Ambiguous, HttpTools, NotDelivered, Refused

TOOLS_URL = os.getenv("TOOLS_URL", "http://127.0.0.1:8011")
HEADER_FAULTS = {"lose_request", "lose_response", "error_after", "refuse"}


def plan(task: str) -> list[tuple[str, dict]]:
    return [
        ("book_hall", {"hall": f"hall-{task}", "start": "2027-03-01T10:00:00+05:30",
                       "end": "2027-03-01T12:00:00+05:30", "task": task}),
        ("pay_vendor", {"vendor": "Caterer", "amount": 5000, "task": task}),
        ("send_email", {"recipient": "guests@example.com", "subject": "You are invited", "task": task}),
    ]


class FaultyTools(HttpTools):
    """Breaks one step once ('refuse' keeps refusing, as a real rejection would)."""

    def __init__(self, fault: str | None, target: str):
        super().__init__(TOOLS_URL, timeout=0.3)
        self.fault, self.target = fault, target

    async def call(self, tool, key, args, headers=None):
        fault = self.fault if tool == self.target else None
        if fault == "duplicate_delivery":
            self.fault = None
            first = await super().call(tool, key, args)
            try:
                await super().call(tool, key, args)
            except Refused:
                pass
            return first
        if fault in HEADER_FAULTS:
            if fault != "refuse":
                self.fault = None
            return await super().call(tool, key, args, {"X-Fault": fault})
        return await super().call(tool, key, args)


async def simple(client, task, with_keys, die):
    for tool, args in plan(task):
        for attempt in range(4):
            if attempt:
                await asyncio.sleep(0.05 * 2 ** (attempt - 1))
            try:
                await die("before_call", tool)
                await client.call(tool, f"{task}:{tool}" if with_keys else None, args)
                await die("after_call", tool)
                break
            except Refused:
                return
            except (Ambiguous, NotDelivered):
                continue
        else:
            return


async def engine_task(pool, client, task, die):
    async def hook(point, action):
        await die(point, action["tool"])

    e = Engine(pool, client, lease_s=1.5, backoff_s=0.05, hook=hook)
    row = await e._one("SELECT id FROM runs WHERE goal=%s", (task,))
    run_id = row["id"] if row else await e.start_run(task)
    for tool, args in plan(task):
        while True:
            a = await e.submit(run_id, tool, tool, args)
            if a["status"] == "awaiting_approval":
                a = await e.approve(a["id"])  # stands in for the person
            if a["status"] != "executing":
                break
            await asyncio.sleep(0.05)
        if a["status"] != "done":
            return
    await e.complete(run_id)


async def run_task(mode, scenario, target, task, pool=None, first_life=True):
    crash = scenario.removeprefix("crash_") if scenario.startswith("crash_") else None

    async def die(point, tool):
        if crash == point and first_life and tool == target:
            os._exit(137)  # like kill -9: no cleanup, no goodbye

    client = FaultyTools(None if crash or scenario == "none" else scenario, target)
    try:
        if mode == "engine":
            await engine_task(pool, client, task, die)
        else:
            await simple(client, task, mode == "keys", die)
    finally:
        await client.close()


async def main():
    mode, scenario, target, task, life = sys.argv[1:]
    pool = await open_pool(size=3) if mode == "engine" else None
    await run_task(mode, scenario, target, task, pool, life == "1")
    if pool:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
