from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.ingest import get_db
from app.rules_engine import _emit_stream

router = APIRouter(prefix="/api/v1", tags=["incidents"])


class IncidentActor(BaseModel):
    actor: str = "operator"


@router.get("/incidents")
async def list_incidents(
    state: str | None = Query(default=None),
    device_id: str | None = Query(default=None),
    db: AsyncSession = Depends(get_db),
) -> list[dict[str, Any]]:
    clauses = []
    params: dict[str, Any] = {}
    if state:
        clauses.append("i.state = :state")
        params["state"] = state
    if device_id:
        clauses.append("i.device_id = :device_id")
        params["device_id"] = device_id
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    rows = (
        await db.execute(
            text(
                f"""
                SELECT i.*, r.name AS rule_name, r.rule_type, d.location AS device_location
                FROM incidents i
                JOIN rules r ON r.id = i.rule_id
                JOIN devices d ON d.id = i.device_id
                {where}
                ORDER BY i.opened_at DESC
                LIMIT 200
                """
            ),
            params,
        )
    ).mappings().all()
    return [dict(r) for r in rows]


@router.get("/incidents/{incident_id}")
async def get_incident_detail(incident_id: int, db: AsyncSession = Depends(get_db)) -> dict[str, Any]:
    inc = (
        await db.execute(
            text(
                """
                SELECT i.*, r.name AS rule_name, r.rule_type, r.config AS rule_config, d.location AS device_location
                FROM incidents i
                JOIN rules r ON r.id = i.rule_id
                JOIN devices d ON d.id = i.device_id
                WHERE i.id = :id
                """
            ),
            {"id": incident_id},
        )
    ).mappings().first()
    if not inc:
        raise HTTPException(status_code=404, detail="Incident not found")

    events = (
        await db.execute(
            text(
                """
                SELECT e.id, e.event_id, e.device_id, e.seq, e.occurred_at, e.received_at, e.type, e.payload
                FROM incident_events ie
                JOIN events e ON e.id = ie.event_id
                WHERE ie.incident_id = :id
                ORDER BY e.occurred_at DESC
                LIMIT 50
                """
            ),
            {"id": incident_id},
        )
    ).mappings().all()

    evals = (
        await db.execute(
            text(
                """
                SELECT re.*, r.name AS rule_name, r.rule_type
                FROM rule_evaluations re
                JOIN rules r ON r.id = re.rule_id
                WHERE re.incident_id = :id
                ORDER BY re.evaluated_at DESC
                LIMIT 50
                """
            ),
            {"id": incident_id},
        )
    ).mappings().all()

    return {
        "incident": dict(inc),
        "events": [dict(e) for e in events],
        "evaluations": [dict(ev) for ev in evals],
    }


@router.post("/incidents/{incident_id}/acknowledge")
async def acknowledge_incident(
    incident_id: int,
    body: IncidentActor = IncidentActor(),
    db: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    existing = (await db.execute(text("SELECT state FROM incidents WHERE id = :id"), {"id": incident_id})).scalar_one_or_none()
    if existing is None:
        raise HTTPException(status_code=404, detail="Incident not found")
    if existing != "open":
        raise HTTPException(status_code=409, detail=f"Cannot acknowledge incident in state '{existing}'")
    row = (
        await db.execute(
            text(
                """
                UPDATE incidents
                SET state = 'acknowledged',
                    acknowledged_at = now(),
                    acknowledged_by = :actor
                WHERE id = :id AND state = 'open'
                RETURNING *
                """
            ),
            {"id": incident_id, "actor": body.actor},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=409, detail="Incident state changed concurrently")
    await _emit_stream(db, "incident.acknowledged", {"id": row["id"], "device_id": row["device_id"], "actor": body.actor})
    await db.commit()
    return dict(row)


@router.post("/incidents/{incident_id}/resolve")
async def resolve_incident(
    incident_id: int,
    body: IncidentActor = IncidentActor(),
    db: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    existing = (await db.execute(text("SELECT state FROM incidents WHERE id = :id"), {"id": incident_id})).scalar_one_or_none()
    if existing is None:
        raise HTTPException(status_code=404, detail="Incident not found")
    if existing == "resolved":
        raise HTTPException(status_code=409, detail="Incident already resolved")
    row = (
        await db.execute(
            text(
                """
                UPDATE incidents
                SET state = 'resolved',
                    resolved_at = now(),
                    resolved_by = :actor
                WHERE id = :id AND state != 'resolved'
                RETURNING *
                """
            ),
            {"id": incident_id, "actor": body.actor},
        )
    ).mappings().first()
    if not row:
        raise HTTPException(status_code=409, detail="Incident state changed concurrently")
    await _emit_stream(db, "incident.resolved", {"id": row["id"], "device_id": row["device_id"], "resolved_by": body.actor})
    await db.commit()
    return dict(row)


@router.get("/events")
async def list_recent_events(
    limit: int = Query(default=50, ge=1, le=200),
    device_id: str | None = Query(default=None),
    db: AsyncSession = Depends(get_db),
) -> list[dict[str, Any]]:
    where = "WHERE device_id = :device_id" if device_id else ""
    params: dict[str, Any] = {"limit": limit}
    if device_id:
        params["device_id"] = device_id
    rows = (
        await db.execute(
            text(
                f"""
                SELECT id, event_id, device_id, seq, occurred_at, received_at, type, payload
                FROM events
                {where}
                ORDER BY received_at DESC, id DESC
                LIMIT :limit
                """
            ),
            params,
        )
    ).mappings().all()
    return [dict(r) for r in rows]


@router.get("/events/{event_row_id}/evaluations")
async def get_event_evaluations(event_row_id: int, db: AsyncSession = Depends(get_db)) -> list[dict[str, Any]]:
    exists = (await db.execute(text("SELECT 1 FROM events WHERE id = :eid"), {"eid": event_row_id})).scalar_one_or_none()
    if exists is None:
        raise HTTPException(status_code=404, detail="Event not found")
    rows = (
        await db.execute(
            text(
                """
                SELECT re.*, r.name AS rule_name, r.rule_type
                FROM rule_evaluations re
                JOIN rules r ON r.id = re.rule_id
                WHERE re.event_id = :eid
                ORDER BY re.id
                """
            ),
            {"eid": event_row_id},
        )
    ).mappings().all()
    return [dict(r) for r in rows]
