import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from app.config import settings


async def _register(client, device_id="dev-1", location="dc-east", api_key="secret-key-123"):
    r = await client.post(
        "/api/v1/devices",
        json={"id": device_id, "name": f"Sensor {device_id}", "location": location, "api_key": api_key},
    )
    assert r.status_code == 201
    return r.json()["api_key"]


@pytest.mark.asyncio
async def test_ingest_single_and_duplicate(client, db):
    key = await _register(client)
    eid = str(uuid.uuid4())
    ev = {
        "event_id": eid,
        "device_id": "dev-1",
        "seq": 1,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "type": "telemetry",
        "payload": {"temp": 42.5},
    }

    r1 = await client.post("/api/v1/events", json=ev, headers={"X-Device-Key": key})
    assert r1.status_code == 202
    assert r1.json()["accepted"] == 1
    assert r1.json()["duplicate"] == 0

    r2 = await client.post("/api/v1/events", json=ev, headers={"X-Device-Key": key})
    assert r2.status_code == 202
    assert r2.json()["accepted"] == 0
    assert r2.json()["duplicate"] == 1

    ev_count = (await db.execute(text("SELECT count(*) FROM events"))).scalar_one()
    job_count = (await db.execute(text("SELECT count(*) FROM event_jobs"))).scalar_one()
    assert ev_count == 1
    assert job_count == 1


@pytest.mark.asyncio
async def test_batch_partial_malformed_and_auth(client):
    key = await _register(client)
    now = datetime.now(timezone.utc).isoformat()
    batch = [
        {"event_id": str(uuid.uuid4()), "device_id": "dev-1", "seq": 1, "occurred_at": now, "type": "telemetry", "payload": {"temp": 20}},
        {"event_id": "not-a-uuid", "device_id": "dev-1", "seq": 2, "occurred_at": now, "type": "telemetry", "payload": {}},
        {"event_id": str(uuid.uuid4()), "device_id": "dev-1", "seq": 3, "occurred_at": now, "type": "telemetry", "payload": {"temp": 21}},
    ]
    r = await client.post("/api/v1/events", json=batch, headers={"X-Device-Key": key})
    assert r.status_code == 202
    body = r.json()
    assert body["accepted"] == 2
    assert body["rejected"] == 1
    assert body["results"][1]["status"] == "rejected"

    bad_auth = await client.post("/api/v1/events", json=batch[0], headers={"X-Device-Key": "wrong"})
    assert bad_auth.status_code == 403


@pytest.mark.asyncio
async def test_out_of_order_last_seen_monotonic(client, db):
    key = await _register(client)
    t_new = datetime.now(timezone.utc)
    t_old = t_new - timedelta(minutes=10)

    await client.post(
        "/api/v1/events",
        json={"event_id": str(uuid.uuid4()), "device_id": "dev-1", "seq": 10, "occurred_at": t_new.isoformat(), "type": "t", "payload": {}},
        headers={"X-Device-Key": key},
    )
    first_seen = (await db.execute(text("SELECT last_seen_at FROM devices WHERE id = 'dev-1'"))).scalar_one()
    await client.post(
        "/api/v1/events",
        json={"event_id": str(uuid.uuid4()), "device_id": "dev-1", "seq": 5, "occurred_at": t_old.isoformat(), "type": "t", "payload": {}},
        headers={"X-Device-Key": key},
    )
    row = (await db.execute(text("SELECT last_seen_at, last_seq FROM devices WHERE id = 'dev-1'"))).mappings().one()
    assert row["last_seen_at"] >= first_seen
    assert row["last_seq"] == 10


@pytest.mark.asyncio
async def test_backpressure_returns_429_with_retry_after(client, monkeypatch):
    key = await _register(client)
    monkeypatch.setattr(settings, "queue_backpressure_depth", 2)
    now = datetime.now(timezone.utc).isoformat()
    for i in range(2):
        r = await client.post(
            "/api/v1/events",
            json={"event_id": str(uuid.uuid4()), "device_id": "dev-1", "seq": i, "occurred_at": now, "type": "t", "payload": {}},
            headers={"X-Device-Key": key},
        )
        assert r.status_code == 202

    r_over = await client.post(
        "/api/v1/events",
        json={"event_id": str(uuid.uuid4()), "device_id": "dev-1", "seq": 3, "occurred_at": now, "type": "t", "payload": {}},
        headers={"X-Device-Key": key},
    )
    assert r_over.status_code == 429
    assert r_over.headers["Retry-After"] == str(settings.retry_after_seconds)


@pytest.mark.asyncio
async def test_health_ready_metrics(client):
    assert (await client.get("/healthz")).status_code == 200
    assert (await client.get("/readyz")).status_code == 200
    m = await client.get("/metrics")
    assert m.status_code == 200
    assert "ops_queue_depth" in m.text


@pytest.mark.asyncio
async def test_ingest_auth_limits_and_per_item_malformed_device_id(client, monkeypatch):
    key = await _register(client)
    now = datetime.now(timezone.utc).isoformat()

    assert (await client.post("/api/v1/events", json={})).status_code == 401
    assert (await client.post("/api/v1/events", json=123, headers={"X-Device-Key": key})).status_code == 400
    assert (await client.post("/api/v1/events", json=[], headers={"X-Device-Key": key})).status_code == 400
    assert (
        await client.post(
            "/api/v1/events",
            content=b"{}",
            headers={"X-Device-Key": key, "Content-Length": "abc"},
        )
    ).status_code == 400

    monkeypatch.setattr(settings, "max_batch_size", 2)
    ev = {"event_id": str(uuid.uuid4()), "device_id": "dev-1", "seq": 1, "occurred_at": now, "type": "t", "payload": {}}
    assert (await client.post("/api/v1/events", json=[ev, ev, ev], headers={"X-Device-Key": key})).status_code == 413

    # Unknown device in a mixed batch rejects only that event
    ev_unknown = {**ev, "event_id": str(uuid.uuid4()), "device_id": "no-such-dev"}
    r_mixed = await client.post("/api/v1/events", json=[ev, ev_unknown], headers={"X-Device-Key": key})
    assert r_mixed.status_code == 202
    assert r_mixed.json()["accepted"] == 1
    assert r_mixed.json()["rejected"] == 1
    assert r_mixed.json()["results"][1]["reason"] == "unknown device"

    r = await client.post(
        "/api/v1/events",
        json=[{**ev, "event_id": str(uuid.uuid4())}, {**ev, "device_id": ""}],
        headers={"X-Device-Key": key},
    )
    assert r.status_code == 202
    assert r.json()["accepted"] == 1
    assert r.json()["rejected"] == 1


@pytest.mark.asyncio
async def test_future_occurred_at_rejected_and_duplicate_device_409(client, db):
    key = await _register(client, device_id="dev-dup", api_key="orig-key-123")
    r_dup = await client.post(
        "/api/v1/devices",
        json={"id": "dev-dup", "name": "Hijack", "location": "dc-east", "api_key": "new-key-999"},
    )
    assert r_dup.status_code == 409

    # Original key still works, new key is rejected.
    t_past = datetime.now(timezone.utc) - timedelta(hours=2)
    t_future = datetime.now(timezone.utc) + timedelta(seconds=settings.max_future_skew_seconds + 60)
    r_bad_key = await client.post(
        "/api/v1/events",
        json={"event_id": str(uuid.uuid4()), "device_id": "dev-dup", "seq": 1, "occurred_at": t_past.isoformat(), "type": "t", "payload": {}},
        headers={"X-Device-Key": "new-key-999"},
    )
    assert r_bad_key.status_code == 403

    r_events = await client.post(
        "/api/v1/events",
        json=[
            {"event_id": str(uuid.uuid4()), "device_id": "dev-dup", "seq": 1, "occurred_at": t_past.isoformat(), "type": "t", "payload": {}},
            {"event_id": str(uuid.uuid4()), "device_id": "dev-dup", "seq": 2, "occurred_at": t_future.isoformat(), "type": "t", "payload": {}},
        ],
        headers={"X-Device-Key": key},
    )
    assert r_events.status_code == 202
    assert r_events.json()["accepted"] == 1
    assert r_events.json()["rejected"] == 1
    assert "future" in r_events.json()["results"][1]["reason"]

    # last_seen_at is server received_at (~now), not t_past.
    last_seen = (await db.execute(text("SELECT last_seen_at FROM devices WHERE id = 'dev-dup'"))).scalar_one()
    assert (datetime.now(timezone.utc) - last_seen).total_seconds() < 10
