import base64
from datetime import UTC, datetime

import pytest

from jobscheduler.models import Run

BODY = {"name": "nightly", "cron": "0 2 * * *", "timezone": "UTC", "command": "echo hi"}


async def make(client, **over):
    r = await client.post("/schedules", json={**BODY, **over})
    assert r.status_code == 201, r.text
    return r.json()


async def test_create_read_list_delete(client):
    s = await make(client, env={"A": "1"}, cwd="/tmp", timeout_seconds=5)
    assert s["state"] == "active"
    assert s["next_due_at"].startswith("2026-01-02T02:00:00")
    assert (await client.get(f"/schedules/{s['id']}")).json() == s
    page = (await client.get("/schedules")).json()
    assert [i["id"] for i in page["items"]] == [s["id"]] and page["next_cursor"] is None
    assert (await client.delete(f"/schedules/{s['id']}")).status_code == 204
    assert (await client.get(f"/schedules/{s['id']}")).status_code == 404


async def test_validation_and_conflict(client):
    for bad in (
        {"cron": "garbage"},
        {"cron": "0 0 31 2 *"},  # valid syntax, never fires
        {"timezone": "Mars/Base"},
        {"interval_seconds": 10},  # both triggers
        {"cwd": "relative/path"},
        {"command": "  "},
    ):
        r = await client.post("/schedules", json={**BODY, **bad})
        assert r.status_code == 422, bad
        assert r.json()["error"]["code"] == "validation_error"
    neither = {k: v for k, v in BODY.items() if k != "cron"}
    assert (await client.post("/schedules", json=neither)).status_code == 422
    await make(client)
    r = await client.post("/schedules", json=BODY)
    assert r.status_code == 409 and r.json()["error"]["code"] == "conflict"


async def test_pause_resume_no_backfill(client, clock):
    s = await make(client, cron=None, interval_seconds=60)
    paused = (await client.post(f"/schedules/{s['id']}/pause")).json()
    assert paused["state"] == "paused" and paused["next_due_at"] is None
    assert (await client.post(f"/schedules/{s['id']}/pause")).status_code == 200  # idempotent
    clock.advance(hours=5)
    resumed = (await client.post(f"/schedules/{s['id']}/resume")).json()
    assert resumed["state"] == "active"
    assert resumed["next_due_at"].startswith("2026-01-01T17:01:00")  # now+60s, not back-filled
    assert (await client.post("/schedules/nope/pause")).status_code == 404


async def test_schedule_pagination(client):
    for n in "abc":
        await make(client, name=n)
    p1 = (await client.get("/schedules", params={"limit": 2})).json()
    assert [i["name"] for i in p1["items"]] == ["a", "b"] and p1["next_cursor"]
    p2 = (await client.get("/schedules", params={"limit": 2, "cursor": p1["next_cursor"]})).json()
    assert [i["name"] for i in p2["items"]] == ["c"] and p2["next_cursor"] is None


async def test_runs_newest_first_with_stable_cursor(client, app):
    s = await make(client)
    async with app.state.sessions() as session:
        for i in range(5):
            session.add(
                Run(
                    schedule_id=s["id"],
                    due_at=datetime(2026, 1, 1, i, tzinfo=UTC),
                    status="succeeded",
                    success=True,
                    exit_code=0,
                    stdout=f"out{i}",
                )
            )
        await session.commit()
    url = f"/schedules/{s['id']}/runs"
    p1 = (await client.get(url, params={"limit": 2})).json()
    assert [r["stdout"] for r in p1["items"]] == ["out4", "out3"]
    # a new run arriving between pages must not shift page 2
    async with app.state.sessions() as session:
        session.add(
            Run(schedule_id=s["id"], due_at=datetime(2026, 1, 2, tzinfo=UTC), status="failed")
        )
        await session.commit()
    p2 = (await client.get(url, params={"limit": 2, "cursor": p1["next_cursor"]})).json()
    assert [r["stdout"] for r in p2["items"]] == ["out2", "out1"]
    newest = (await client.get(url, params={"limit": 1})).json()["items"][0]
    assert newest["status"] == "failed"
    assert (await client.get(url, params={"status": "failed"})).json()["items"][0]["id"] == newest[
        "id"
    ]
    one = await client.get(f"{url}/{p1['items'][0]['id']}")
    assert one.json()["stdout"] == "out4"
    assert (await client.get(f"{url}/9999")).status_code == 404
    assert (await client.get("/schedules/nope/runs")).status_code == 404


async def test_export_import_roundtrip(client, app):
    await make(client, name="b", cron=None, interval_seconds=30, env={"K": "V"})
    await make(client, name="a")
    paused = await make(client, name="c")
    await client.post(f"/schedules/{paused['id']}/pause")
    doc = (await client.get("/schedules/export")).json()
    assert doc["version"] == 1 and [s["name"] for s in doc["schedules"]] == ["a", "b", "c"]
    assert "id" not in doc["schedules"][0]

    # wipe and re-import into the same service
    for s in (await client.get("/schedules")).json()["items"]:
        await client.delete(f"/schedules/{s['id']}")
    r = await client.post("/schedules/import", json=doc)
    assert r.json() == {"created": 3, "skipped": 0, "replaced": 0}
    assert (await client.get("/schedules/export")).json() == doc


async def test_import_conflict_modes_and_atomicity(client):
    await make(client, name="a")
    doc = {
        "version": 1,
        "schedules": [{**BODY, "name": "a", "command": "new"}, {**BODY, "name": "z"}],
    }
    r = await client.post("/schedules/import", json=doc)
    assert r.status_code == 409
    assert [s["name"] for s in (await client.get("/schedules")).json()["items"]] == [
        "a"
    ]  # nothing written

    r = await client.post("/schedules/import", params={"on_conflict": "skip"}, json=doc)
    assert r.json() == {"created": 1, "skipped": 1, "replaced": 0}
    r = await client.post("/schedules/import", params={"on_conflict": "replace"}, json=doc)
    assert r.json() == {"created": 0, "skipped": 0, "replaced": 2}
    exported = {s["name"]: s for s in (await client.get("/schedules/export")).json()["schedules"]}
    assert exported["a"]["command"] == "new"

    bad = {"version": 1, "schedules": [{**BODY, "name": "q"}, {**BODY, "name": "r", "cron": "bad"}]}
    assert (await client.post("/schedules/import", json=bad)).status_code == 422
    assert "q" not in exported and "q" not in [
        s["name"] for s in (await client.get("/schedules")).json()["items"]
    ]
    assert (
        await client.post("/schedules/import", json={"version": 2, "schedules": []})
    ).status_code == 422


async def test_healthz(app):
    import httpx

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        assert (await c.get("/healthz")).json() == {"status": "ok"}


@pytest.mark.parametrize("value", ["abc", "1 OR 1=1", "0", "-1", str(2**63), "9" * 30, "9" * 5000])
async def test_runs_invalid_cursor_is_422(client, value):
    s = await make(client)
    cursor = base64.urlsafe_b64encode(value.encode()).decode()
    r = await client.get(f"/schedules/{s['id']}/runs", params={"cursor": cursor})
    assert r.status_code == 422, r.text
    assert r.json()["error"]["message"] == "invalid cursor"


async def test_runs_cursor_at_upper_bound_is_accepted(client):
    s = await make(client)
    cursor = base64.urlsafe_b64encode(str(2**63 - 1).encode()).decode()
    r = await client.get(f"/schedules/{s['id']}/runs", params={"cursor": cursor})
    assert r.status_code == 200 and r.json()["items"] == []
