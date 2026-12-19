import uuid
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from sqlalchemy import text

from app.api.stream import _fetch_after
from app.config import settings
from app.notifications import dispatch_pending_notifications
from app.worker import process_one_job


@pytest.mark.asyncio
async def test_notifier_down_retry_then_dead_letter(client, db, monkeypatch):
    monkeypatch.setattr(settings, "webhook_url", "http://127.0.0.1:1/dead-webhook")
    monkeypatch.setattr(settings, "notif_max_attempts", 3)
    monkeypatch.setattr(settings, "notif_base_backoff_seconds", 0.01)

    await client.post(
        "/api/v1/devices",
        json={"id": "dev-1", "name": "D1", "location": "us-west", "api_key": "secret-1234"},
    )
    await client.post(
        "/api/v1/rules",
        json={
            "name": "Crit",
            "rule_type": "event_type",
            "severity": "critical",
            "scope_type": "all",
            "config": {"event_type": "panic"},
        },
    )
    await client.post(
        "/api/v1/events",
        json={
            "event_id": str(uuid.uuid4()),
            "device_id": "dev-1",
            "seq": 1,
            "occurred_at": datetime.now(timezone.utc).isoformat(),
            "type": "panic",
            "payload": {},
        },
        headers={"X-Device-Key": "secret-1234"},
    )
    assert await process_one_job(db) is True

    transport = httpx.MockTransport(lambda _req: httpx.Response(503, text="down"))
    async with httpx.AsyncClient(transport=transport) as hc:
        for _ in range(3):
            await db.execute(text("UPDATE notifications SET next_attempt_at = now() - interval '1 second' WHERE status = 'pending'"))
            await db.commit()
            await dispatch_pending_notifications(db, hc)

    failures = (await client.get("/api/v1/admin/failures")).json()
    dlq = [n for n in failures["notifications"] if n["status"] == "dead_letter"]
    assert len(dlq) == 1
    assert dlq[0]["attempts"] == 3
    assert "503" in dlq[0]["last_error"]

    stats = (await client.get("/api/v1/stats")).json()
    assert stats["notification_failures"] == 1


@pytest.mark.asyncio
async def test_sse_replay_from_last_event_id_and_bulk_replay(client, db):
    await client.post(
        "/api/v1/devices",
        json={"id": "dev-bulk", "name": "Bulk", "location": "eu-1", "api_key": "bulk-key-123"},
    )
    await client.post(
        "/api/v1/rules",
        json={
            "name": "Spike",
            "rule_type": "threshold",
            "severity": "warning",
            "scope_type": "all",
            "config": {"field": "temp", "op": ">", "value": 90},
        },
    )

    t0 = datetime.now(timezone.utc) - timedelta(minutes=5)
    # 250 buffered events sent in 2 batches (max_batch_size=200).
    all_events = [
        {
            "event_id": str(uuid.uuid4()),
            "device_id": "dev-bulk",
            "seq": i,
            "occurred_at": (t0 + timedelta(seconds=i)).isoformat(),
            "type": "telemetry",
            "payload": {"temp": 95 if i % 50 == 0 else 45},
        }
        for i in range(250)
    ]
    r1 = await client.post("/api/v1/events", json=all_events[:200], headers={"X-Device-Key": "bulk-key-123"})
    r2 = await client.post("/api/v1/events", json=all_events[200:], headers={"X-Device-Key": "bulk-key-123"})
    assert r1.status_code == 202 and r1.json()["accepted"] == 200
    assert r2.status_code == 202 and r2.json()["accepted"] == 50

    processed = 0
    while await process_one_job(db):
        processed += 1
    assert processed == 250

    # Verify Last-Event-ID replay returns only events after the cursor.
    first_page = await _fetch_after(0)
    assert len(first_page) == 50
    cursor = first_page[0]["id"]
    after = await _fetch_after(cursor)
    assert all(row["id"] > cursor for row in after)
    assert len(after) >= 49


@pytest.mark.asyncio
async def test_sse_http_stream_replays_from_last_event_id(db):
    import json
    from starlette.requests import Request
    from app.api.stream import sse_stream

    for i in range(3):
        await db.execute(
            text("INSERT INTO stream_events (event_type, payload) VALUES ('test.ev', CAST(:p AS jsonb))"),
            {"p": json.dumps({"n": i})},
        )
    await db.commit()
    rows = (await db.execute(text("SELECT id FROM stream_events ORDER BY id ASC"))).scalars().all()

    async def _receive():
        return {"type": "http.disconnect"}

    scope = {"type": "http", "method": "GET", "path": "/api/v1/stream", "headers": []}
    req = Request(scope, _receive)
    resp = await sse_stream(req, last_event_id=str(rows[0]), last_id_q=None)
    gen = resp.body_iterator
    chunk1 = await gen.__anext__()
    chunk2 = await gen.__anext__()
    await gen.aclose()

    assert f"id: {rows[1]}" in chunk1
    assert f"id: {rows[2]}" in chunk2
