import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from app import db as db_mod
from app.rules_engine import evaluate_silence_rules
from app.worker import process_one_job


async def _setup_device_and_rule(client, rule_body):
    r_dev = await client.post(
        "/api/v1/devices",
        json={"id": "dev-1", "name": "Temp Sensor 1", "location": "dc-east", "api_key": "secret-1234"},
    )
    assert r_dev.status_code == 201
    r_rule = await client.post("/api/v1/rules", json=rule_body)
    assert r_rule.status_code == 201
    return "secret-1234", r_rule.json()["id"]


@pytest.mark.asyncio
async def test_ingest_to_incident_and_explainability(client, db):
    key, rule_id = await _setup_device_and_rule(
        client,
        {
            "name": "High Temp",
            "rule_type": "threshold",
            "severity": "critical",
            "scope_type": "all",
            "config": {"field": "temp", "op": ">", "value": 80},
        },
    )
    await client.post(
        "/api/v1/events",
        json={
            "event_id": str(uuid.uuid4()),
            "device_id": "dev-1",
            "seq": 1,
            "occurred_at": datetime.now(timezone.utc).isoformat(),
            "type": "telemetry",
            "payload": {"temp": 95.2},
        },
        headers={"X-Device-Key": key},
    )

    assert await process_one_job(db) is True
    assert await process_one_job(db) is False

    incs = (await client.get("/api/v1/incidents")).json()
    assert len(incs) == 1
    inc = incs[0]
    assert inc["rule_id"] == rule_id
    assert inc["state"] == "open"
    assert inc["occurrence_count"] == 1

    detail = (await client.get(f"/api/v1/incidents/{inc['id']}")).json()
    assert len(detail["events"]) == 1
    assert len(detail["evaluations"]) == 1
    assert detail["evaluations"][0]["outcome"] == "incident_created"

    ev_row_id = detail["events"][0]["id"]
    evals = (await client.get(f"/api/v1/events/{ev_row_id}/evaluations")).json()
    assert len(evals) == 1
    assert evals[0]["matched"] is True

    ack = await client.post(f"/api/v1/incidents/{inc['id']}/acknowledge", json={"actor": "alice"})
    assert ack.status_code == 200
    assert ack.json()["state"] == "acknowledged"

    res = await client.post(f"/api/v1/incidents/{inc['id']}/resolve", json={"actor": "alice"})
    assert res.status_code == 200
    assert res.json()["state"] == "resolved"


@pytest.mark.asyncio
async def test_concurrent_incident_dedup(client, db):
    key, _ = await _setup_device_and_rule(
        client,
        {
            "name": "Error Event",
            "rule_type": "event_type",
            "severity": "warning",
            "scope_type": "location",
            "scope_value": "dc-east",
            "config": {"event_type": "fault"},
        },
    )
    now = datetime.now(timezone.utc)
    batch = [
        {
            "event_id": str(uuid.uuid4()),
            "device_id": "dev-1",
            "seq": i,
            "occurred_at": (now + timedelta(seconds=i)).isoformat(),
            "type": "fault",
            "payload": {"code": i},
        }
        for i in range(5)
    ]
    r = await client.post("/api/v1/events", json=batch, headers={"X-Device-Key": key})
    assert r.status_code == 202

    async def _worker_step():
        async with db_mod.SessionLocal() as s:
            return await process_one_job(s)

    results = await asyncio.gather(*[_worker_step() for _ in range(5)])
    assert all(results)

    incs = (await client.get("/api/v1/incidents")).json()
    assert len(incs) == 1
    assert incs[0]["occurrence_count"] == 5

    detail = (await client.get(f"/api/v1/incidents/{incs[0]['id']}")).json()
    assert len(detail["events"]) == 5


@pytest.mark.asyncio
async def test_consecutive_threshold_and_out_of_order(client, db):
    key, _ = await _setup_device_and_rule(
        client,
        {
            "name": "Sustained High Temp",
            "rule_type": "threshold",
            "severity": "warning",
            "scope_type": "device",
            "scope_value": "dev-1",
            "config": {"field": "temp", "op": ">", "value": 80, "consecutive": 3},
        },
    )
    t0 = datetime(2026, 12, 18, 10, 0, 0, tzinfo=timezone.utc)
    # Send t0+20s and t0 first (out of order), then t0+10s to complete the 3-event streak.
    events = [
        {"event_id": str(uuid.uuid4()), "device_id": "dev-1", "seq": 3, "occurred_at": (t0 + timedelta(seconds=20)).isoformat(), "type": "t", "payload": {"temp": 85}},
        {"event_id": str(uuid.uuid4()), "device_id": "dev-1", "seq": 1, "occurred_at": t0.isoformat(), "type": "t", "payload": {"temp": 82}},
        {"event_id": str(uuid.uuid4()), "device_id": "dev-1", "seq": 2, "occurred_at": (t0 + timedelta(seconds=10)).isoformat(), "type": "t", "payload": {"temp": 83}},
    ]
    await client.post("/api/v1/events", json=events, headers={"X-Device-Key": key})
    while await process_one_job(db):
        pass

    incs = (await client.get("/api/v1/incidents")).json()
    assert len(incs) == 1


@pytest.mark.asyncio
async def test_silence_rule_fires_and_auto_resolves(client, db):
    key, _ = await _setup_device_and_rule(
        client,
        {
            "name": "Device Silent",
            "rule_type": "silence",
            "severity": "critical",
            "scope_type": "all",
            "config": {"silence_seconds": 30, "auto_resolve": True},
        },
    )
    await db.execute(text("UPDATE devices SET last_seen_at = now() - interval '120 seconds' WHERE id = 'dev-1'"))
    await db.commit()

    async with db.begin():
        triggered = await evaluate_silence_rules(db)
    assert triggered == 1

    incs = (await client.get("/api/v1/incidents?state=open")).json()
    assert len(incs) == 1

    # Device reports again -> worker auto-resolves the silence incident.
    await client.post(
        "/api/v1/events",
        json={
            "event_id": str(uuid.uuid4()),
            "device_id": "dev-1",
            "seq": 1,
            "occurred_at": datetime.now(timezone.utc).isoformat(),
            "type": "heartbeat",
            "payload": {},
        },
        headers={"X-Device-Key": key},
    )
    assert await process_one_job(db) is True

    resolved = (await client.get("/api/v1/incidents?state=resolved")).json()
    assert len(resolved) == 1
    assert resolved[0]["resolved_by"] == "auto:device_recovered"


@pytest.mark.asyncio
async def test_worker_crash_lease_recovery_and_poison_job(client, db, monkeypatch):
    key, _ = await _setup_device_and_rule(
        client,
        {
            "name": "Fault",
            "rule_type": "event_type",
            "severity": "info",
            "scope_type": "all",
            "config": {"event_type": "fault"},
        },
    )
    await client.post(
        "/api/v1/events",
        json={
            "event_id": str(uuid.uuid4()),
            "device_id": "dev-1",
            "seq": 1,
            "occurred_at": datetime.now(timezone.utc).isoformat(),
            "type": "fault",
            "payload": {},
        },
        headers={"X-Device-Key": key},
    )

    # Simulate worker crash mid-job: status='processing' with expired locked_until.
    await db.execute(
        text(
            """
            UPDATE event_jobs
            SET status = 'processing', attempts = 1, locked_until = now() - interval '5 seconds'
            """
        )
    )
    await db.commit()

    assert await process_one_job(db) is True
    job = (await db.execute(text("SELECT status, attempts FROM event_jobs LIMIT 1"))).mappings().one()
    assert job["status"] == "done"
    assert job["attempts"] == 2

    # Poison event: force evaluate_event to raise until max_attempts exhausted.
    await client.post(
        "/api/v1/events",
        json={
            "event_id": str(uuid.uuid4()),
            "device_id": "dev-1",
            "seq": 2,
            "occurred_at": datetime.now(timezone.utc).isoformat(),
            "type": "fault",
            "payload": {},
        },
        headers={"X-Device-Key": key},
    )
    await db.execute(text("UPDATE event_jobs SET max_attempts = 2 WHERE status = 'pending'"))
    await db.commit()

    async def _boom(*_a, **_kw):
        raise RuntimeError("simulated poison failure")

    monkeypatch.setattr("app.worker.evaluate_event", _boom)
    assert await process_one_job(db) is False  # attempt 1 -> pending
    assert await process_one_job(db) is False  # attempt 2 -> failed

    poison = (await db.execute(text("SELECT status, last_error FROM event_jobs ORDER BY id DESC LIMIT 1"))).mappings().one()
    assert poison["status"] == "failed"
    assert "simulated poison failure" in poison["last_error"]


@pytest.mark.asyncio
async def test_consecutive_out_of_order_across_separate_requests(client, db):
    key, _ = await _setup_device_and_rule(
        client,
        {
            "name": "Consecutive OOO",
            "rule_type": "threshold",
            "severity": "warning",
            "scope_type": "all",
            "config": {"field": "temp", "op": ">", "value": 80, "consecutive": 3},
        },
    )
    t0 = datetime(2026, 12, 18, 10, 0, 0, tzinfo=timezone.utc)
    # Process T1 and T3 first; T2 arrives later and bridges the 3-event streak.
    for seq, dt in [(1, t0), (3, t0 + timedelta(seconds=20))]:
        await client.post(
            "/api/v1/events",
            json={"event_id": str(uuid.uuid4()), "device_id": "dev-1", "seq": seq, "occurred_at": dt.isoformat(), "type": "t", "payload": {"temp": 85}},
            headers={"X-Device-Key": key},
        )
        assert await process_one_job(db) is True

    assert (await client.get("/api/v1/incidents")).json() == []

    await client.post(
        "/api/v1/events",
        json={"event_id": str(uuid.uuid4()), "device_id": "dev-1", "seq": 2, "occurred_at": (t0 + timedelta(seconds=10)).isoformat(), "type": "t", "payload": {"temp": 85}},
        headers={"X-Device-Key": key},
    )
    assert await process_one_job(db) is True
    assert len((await client.get("/api/v1/incidents")).json()) == 1


@pytest.mark.asyncio
async def test_rules_crud_and_incident_conflict_guards(client, db):
    # Invalid rule configs / missing scope_value
    assert (
        await client.post(
            "/api/v1/rules",
            json={"name": "Bad", "rule_type": "threshold", "scope_type": "device", "config": {"field": "temp", "op": ">", "value": 10}},
        )
    ).status_code == 400
    assert (
        await client.post(
            "/api/v1/rules",
            json={"name": "BadOp", "rule_type": "threshold", "scope_type": "all", "config": {"field": "temp", "op": "??", "value": 10}},
        )
    ).status_code == 400

    key, rid = await _setup_device_and_rule(
        client,
        {"name": "R1", "rule_type": "event_type", "scope_type": "all", "config": {"event_type": "fault"}},
    )
    assert (await client.patch(f"/api/v1/rules/{rid}", json={"scope_type": "location"})).status_code == 400
    assert (await client.patch(f"/api/v1/rules/{rid}", json={"enabled": False})).status_code == 200
    assert (await client.patch("/api/v1/rules/9999", json={"enabled": True})).status_code == 404

    # Re-enable, trigger incident, test 404 vs 409 state transitions
    await client.patch(f"/api/v1/rules/{rid}", json={"enabled": True})
    await client.post(
        "/api/v1/events",
        json={"event_id": str(uuid.uuid4()), "device_id": "dev-1", "seq": 1, "occurred_at": datetime.now(timezone.utc).isoformat(), "type": "fault", "payload": {}},
        headers={"X-Device-Key": key},
    )
    assert await process_one_job(db) is True
    inc_id = (await client.get("/api/v1/incidents")).json()[0]["id"]

    assert (await client.post("/api/v1/incidents/9999/acknowledge", json={"actor": "op"})).status_code == 404
    assert (await client.post(f"/api/v1/incidents/{inc_id}/acknowledge", json={"actor": "op"})).status_code == 200
    assert (await client.post(f"/api/v1/incidents/{inc_id}/acknowledge", json={"actor": "op"})).status_code == 409
    assert (await client.post(f"/api/v1/incidents/{inc_id}/resolve", json={"actor": "op"})).status_code == 200
    assert (await client.post(f"/api/v1/incidents/{inc_id}/resolve", json={"actor": "op"})).status_code == 409

    assert (await client.get("/api/v1/events/999999/evaluations")).status_code == 404
    assert (await client.delete(f"/api/v1/rules/{rid}")).status_code == 204
    assert (await client.delete(f"/api/v1/rules/{rid}")).status_code == 404
    # Soft-deleted rule preserves incident history.
    assert len((await client.get("/api/v1/incidents")).json()) == 1


@pytest.mark.asyncio
async def test_silence_fires_and_auto_resolves_with_skewed_device_clock(client, db):
    key, _ = await _setup_device_and_rule(
        client,
        {
            "name": "Silence Skew",
            "rule_type": "silence",
            "severity": "critical",
            "scope_type": "all",
            "config": {"silence_seconds": 30, "auto_resolve": True},
        },
    )
    # Device clock is 240s ahead (within skew), but last_seen_at uses server received_at.
    skewed_future = datetime.now(timezone.utc) + timedelta(seconds=240)
    await client.post(
        "/api/v1/events",
        json={"event_id": str(uuid.uuid4()), "device_id": "dev-1", "seq": 1, "occurred_at": skewed_future.isoformat(), "type": "hb", "payload": {}},
        headers={"X-Device-Key": key},
    )
    assert await process_one_job(db) is True

    # Age server last_seen_at past silence_seconds.
    await db.execute(text("UPDATE devices SET last_seen_at = now() - interval '60 seconds' WHERE id = 'dev-1'"))
    await db.commit()
    async with db.begin():
        assert await evaluate_silence_rules(db) == 1

    # Device reports again -> auto-resolves; /metrics includes worker counters.
    await client.post(
        "/api/v1/events",
        json={"event_id": str(uuid.uuid4()), "device_id": "dev-1", "seq": 2, "occurred_at": (datetime.now(timezone.utc) + timedelta(seconds=10)).isoformat(), "type": "hb", "payload": {}},
        headers={"X-Device-Key": key},
    )
    assert await process_one_job(db) is True
    resolved = (await client.get("/api/v1/incidents?state=resolved")).json()
    assert len(resolved) == 1

    metrics_text = (await client.get("/metrics")).text
    assert 'ops_jobs_processed_total{status="done"}' in metrics_text
    assert 'ops_incidents_created_total{severity="critical"}' in metrics_text
    assert 'ops_notifications_total{channel="log",status="pending"}' in metrics_text
