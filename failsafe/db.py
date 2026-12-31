import os
from pathlib import Path

from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/failsafe")


async def open_pool(url: str = DATABASE_URL, size: int = 10) -> AsyncConnectionPool:
    pool = AsyncConnectionPool(url, min_size=1, max_size=size, open=False,
                               kwargs={"row_factory": dict_row})
    await pool.open(wait=True)
    return pool


async def apply_schema(pool, path=Path(__file__).with_name("schema.sql"), lock: int = 7101) -> None:
    async with pool.connection() as c:
        await c.execute("SELECT pg_advisory_xact_lock(%s)", (lock,))  # several processes may start at once
        await c.execute(Path(path).read_text())
