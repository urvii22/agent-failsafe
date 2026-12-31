"""Failure benchmark: python -m bench.run [tasks]   (uses, and wipes, the database in DATABASE_URL)"""
import asyncio
import json
import random
import statistics
import subprocess
import sys
import time
from pathlib import Path

import httpx

from failsafe.db import apply_schema, open_pool

from .worker import TOOLS_URL, plan, run_task

MODES = ["naive", "keys", "engine"]
SCENARIOS = ["none", "lose_request", "lose_response", "error_after", "crash_before_call",
             "crash_after_call", "refuse", "duplicate_delivery"]
TOOLS = [t for t, _ in plan("x")]


async def in_process(*args) -> int:
    p = await asyncio.create_subprocess_exec(sys.executable, "-m", "bench.worker", *args)
    return await p.wait()


async def one(pool, mode, scenario, i, limit):
    # The same task index breaks the same step in every mode, so modes are compared like for like.
    target = random.Random(f"{scenario}-{i}").choice(TOOLS)
    task = f"{mode}-{scenario}-{i}"
    async with limit:
        t = time.perf_counter()
        if not scenario.startswith("crash_"):
            await run_task(mode, scenario, target, task, pool)
            return time.perf_counter() - t
        code = await in_process(mode, scenario, target, task, "1")
        assert code == 137, f"worker was meant to die, exit code {code}"
        t = time.perf_counter()
        assert await in_process(mode, scenario, target, task, "2") == 0
        return time.perf_counter() - t


async def score(pool, mode, scenario, n):
    counts = {f"{mode}-{scenario}-{i}": dict.fromkeys(TOOLS, 0) for i in range(n)}
    async with pool.connection() as c:
        for tool in TOOLS:
            cur = await c.execute(f"SELECT task, count(*) AS n FROM sandbox.{tool} WHERE active "
                                  "AND task = ANY(%s) GROUP BY task", (list(counts),))
            for row in await cur.fetchall():
                counts[row["task"]][tool] = row["n"]
    out = dict(complete=0, clean=0, half_finished=0, duplicates=0)
    for c in counts.values():
        present = [v > 0 for v in c.values()]
        out["complete" if all(present) else "half_finished" if any(present) else "clean"] += 1
        out["duplicates"] += sum(max(0, v - 1) for v in c.values())
    return out


async def main():
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 50
    server = subprocess.Popen([sys.executable, "-m", "uvicorn", "sandbox.app:app", "--port",
                               TOOLS_URL.rsplit(":", 1)[1], "--log-level", "error"])
    pool = await open_pool(size=20)
    try:
        await apply_schema(pool)
        async with httpx.AsyncClient() as h:
            for _ in range(100):
                try:
                    await h.get(TOOLS_URL + "/docs")
                    break
                except httpx.HTTPError:
                    await asyncio.sleep(0.1)
        async with pool.connection() as c:
            await c.execute("TRUNCATE runs, actions, events, sandbox.book_hall, sandbox.pay_vendor, sandbox.send_email")
        results = []
        for scenario in SCENARIOS:
            for mode in MODES:
                limit = asyncio.Semaphore(1 if scenario == "none" else 6)  # clean timing for the no-fault case
                times = await asyncio.gather(*(one(pool, mode, scenario, i, limit) for i in range(n)))
                row = dict(scenario=scenario, mode=mode, tasks=n, **await score(pool, mode, scenario, n),
                           median_ms=round(statistics.median(times) * 1000, 1))
                results.append(row)
                print(row, flush=True)
    finally:
        await pool.close()
        server.terminate()

    lines = [f"{n} tasks per cell. Each cell: duplicate actions / half-finished tasks.", "",
             "| Failure injected | Naive retries | Idempotency keys only | Failsafe engine |", "|---|---|---|---|"]
    by = {(r["scenario"], r["mode"]): r for r in results}
    for s in SCENARIOS:
        lines.append(f"| {s} | " + " | ".join(
            f"{by[s, m]['duplicates']} / {by[s, m]['half_finished']}" for m in MODES) + " |")
    total = {m: [sum(by[s, m][k] for s in SCENARIOS) for k in ("duplicates", "half_finished")] for m in MODES}
    lines.append("| **Total** | " + " | ".join(f"**{a} / {b}**" for a, b in total.values()) + " |")
    lines += ["", "Median time per task with no faults: " + ", ".join(
        f"{m} {by['none', m]['median_ms']} ms" for m in MODES) + ".",
        "Median time to finish after a crash, including process start and the 1.5 s lease wait: " + ", ".join(
        f"{by[s, 'engine']['median_ms'] / 1000:.1f} s ({s})" for s in SCENARIOS if s.startswith("crash_")) + "."]
    here = Path(__file__).parent
    (here / "results.json").write_text(json.dumps(results, indent=1))
    (here / "RESULTS.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    asyncio.run(main())
