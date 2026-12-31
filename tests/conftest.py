import os
import subprocess
import sys
import time

os.environ["DATABASE_URL"] = os.getenv("TEST_DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/failsafe_test")
os.environ["TOOLS_URL"] = "http://127.0.0.1:8012"

import httpx
import pytest
import pytest_asyncio

from failsafe.db import apply_schema, open_pool
from failsafe.engine import Engine
from failsafe.tools import HttpTools


@pytest.fixture(scope="session", autouse=True)
def tools_server():
    p = subprocess.Popen([sys.executable, "-m", "uvicorn", "sandbox.app:app", "--port", "8012", "--log-level", "error"])
    for _ in range(100):
        try:
            httpx.get(os.environ["TOOLS_URL"] + "/docs")
            break
        except httpx.HTTPError:
            time.sleep(0.1)
    yield
    p.terminate()
    p.wait()


@pytest_asyncio.fixture
async def pool():
    pool = await open_pool(size=20)
    await apply_schema(pool)
    async with pool.connection() as c:
        await c.execute("TRUNCATE runs, actions, events, sandbox.book_hall, sandbox.pay_vendor, sandbox.send_email")
    yield pool
    await pool.close()


@pytest_asyncio.fixture
async def client():
    c = HttpTools(timeout=0.3)
    yield c
    await c.close()


@pytest.fixture
def engine(pool, client):
    return Engine(pool, client, lease_s=1.0, backoff_s=0.02)
