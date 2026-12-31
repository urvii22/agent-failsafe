import json

from fastapi.testclient import TestClient
from mcp import Client

from failsafe import api
from failsafe.mcp_server import server

PAY = {"vendor": "Caterer", "amount": 100}


async def test_http_approvals_need_the_admin_token(pool, monkeypatch):
    monkeypatch.setattr(api, "ADMIN_TOKEN", "test-only")
    with TestClient(api.app) as c:
        run = c.post("/runs", json={"goal": "g"}).json()["run_id"]
        mail = {"step": "m", "tool": "send_email", "args": {"recipient": "a@example.com", "subject": "s"}}
        a = c.post(f"/runs/{run}/actions", json=mail).json()
        assert a["status"] == "awaiting_approval"
        assert c.post(f"/actions/{a['id']}/approve").status_code == 401
        ok = c.post(f"/actions/{a['id']}/approve", headers={"X-Admin-Token": "test-only"})
        assert ok.json()["status"] == "done"
        assert c.post(f"/runs/{run}/complete").json() == {"status": "completed"}
        assert c.get("/").status_code == 200


async def test_an_mcp_agent_can_act_but_not_approve(pool):
    async with Client(server) as agent:
        names = {t.name for t in (await agent.list_tools()).tools}
        assert "book_hall" in names and not any("approve" in n or "undo" in n for n in names)

        async def call(name, **args):
            return json.loads((await agent.call_tool(name, args)).content[0].text)

        run = (await call("start_run", goal="g"))["run_id"]
        first = await call("pay_vendor", run_id=run, step="pay", **PAY)
        again = await call("pay_vendor", run_id=run, step="pay", **PAY)
        assert first == again and first["status"] == "done"
        assert (await call("complete_run", run_id=run))["status"] == "completed"
