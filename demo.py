"""Plays an agent over HTTP: one run waits for your approval, one is refused and undone."""
import sys

import httpx

api = httpx.Client(base_url=sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000", timeout=30)


def run(goal, steps):
    run_id = api.post("/runs", json={"goal": goal}).raise_for_status().json()["run_id"]
    for step, tool, args in steps:
        r = api.post(f"/runs/{run_id}/actions", json={"step": step, "tool": tool, "args": args}).raise_for_status().json()
        print(f"{goal}: {step} -> {r['status']}")


day = {"start": "2027-03-01T10:00:00+05:30", "end": "2027-03-01T12:00:00+05:30"}
run("Workshop with a failed payment", [
    ("reserve hall", "book_hall", {"hall": "Rotunda", **day}),
    ("pay caterer", "pay_vendor", {"vendor": "Caterer", "amount": -1})])
run("Tech talk", [
    ("reserve hall", "book_hall", {"hall": "Auditorium", **day}),
    ("pay caterer", "pay_vendor", {"vendor": "Caterer", "amount": 5000}),
    ("invite guests", "send_email", {"recipient": "guests@example.com", "subject": "You are invited"})])
print("Open the dashboard to approve the email.")
