"""What the engine knows about each outside tool, and how it talks to it."""
import os
from dataclasses import dataclass

import httpx


@dataclass(frozen=True)
class Tool:
    name: str
    dedupes: bool         # the tool ignores a repeated idempotency key
    can_lookup: bool      # we can ask "did the action with this key happen?"
    undoable: bool
    needs_approval: bool = False


TOOLS = {t.name: t for t in (
    Tool("book_hall", dedupes=True, can_lookup=True, undoable=True),
    Tool("pay_vendor", dedupes=True, can_lookup=True, undoable=True),
    # Email APIs often cannot dedupe and a sent email cannot be unsent.
    Tool("send_email", dedupes=False, can_lookup=True, undoable=False, needs_approval=True),
)}


class Refused(Exception):
    """The tool said no. The action definitely did not happen."""


class NotDelivered(Exception):
    """The request never reached the tool."""


class Ambiguous(Exception):
    """The request may or may not have taken effect."""


class HttpTools:
    def __init__(self, base_url: str | None = None, timeout: float = 5.0):
        self.http = httpx.AsyncClient(
            base_url=base_url or os.getenv("TOOLS_URL", "http://localhost:8001"), timeout=timeout)

    async def _send(self, method: str, path: str, **kw) -> httpx.Response:
        try:
            r = await self.http.request(method, path, **kw)
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as e:
            raise NotDelivered(repr(e)) from e
        except httpx.HTTPError as e:
            raise Ambiguous(repr(e)) from e
        if r.status_code >= 500:
            raise Ambiguous(f"HTTP {r.status_code}")
        return r

    async def call(self, tool: str, key: str | None, args: dict, headers: dict | None = None) -> dict:
        h = dict(headers or {})
        if key:
            h["Idempotency-Key"] = key
        r = await self._send("POST", f"/{tool}", json=args, headers=h)
        if r.status_code >= 400:
            raise Refused(r.text)
        return r.json()

    async def lookup(self, tool: str, key: str) -> dict | None:
        r = await self._send("GET", f"/{tool}/{key}")
        if r.status_code == 404:
            return None
        if r.status_code >= 400:
            raise Ambiguous(f"lookup failed: HTTP {r.status_code}")
        return r.json()

    async def undo(self, tool: str, key: str) -> None:
        r = await self._send("DELETE", f"/{tool}/{key}")
        if r.status_code >= 400:
            raise Refused(r.text)

    async def close(self) -> None:
        await self.http.aclose()
