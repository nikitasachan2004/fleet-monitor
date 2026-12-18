import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from fastapi import APIRouter, Depends, Header, HTTPException, Request, status
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import generate_api_key, hash_api_key, verify_api_key
from app.config import settings
from app.db import SessionLocal
from app.logging_setup import device_id_ctx, event_id_ctx
from app.metrics import metrics
from app.schemas import DeviceCreate, DeviceOut, EventIn, EventIngestResult, IngestResponse

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/v1", tags=["ingest"])


async def get_db() -> AsyncSession:
    async with SessionLocal() as session:
        yield session


def derive_device_status(last_seen_at: datetime | None, now: datetime) -> str:
    if last_seen_at is None:
        return "offline"
    age = (now - last_seen_at).total_seconds()
    if age <= settings.device_stale_seconds:
        return "online"
    if age <= settings.device_offline_seconds:
        return "stale"
    return "offline"


@router.post("/devices", status_code=status.HTTP_201_CREATED)
async def register_device(body: DeviceCreate, db: AsyncSession = Depends(get_db)) -> dict[str, Any]:
    raw_key = body.api_key or generate_api_key()
    key_hash = hash_api_key(raw_key)
    row = (
        await db.execute(
            text(
                """
                INSERT INTO devices (id, name, location, api_key_hash)
                VALUES (:id, :name, :location, :api_key_hash)
                ON CONFLICT (id) DO NOTHING
                RETURNING id, name, location, last_seen_at, last_seq, created_at
                """
            ),
            {"id": body.id, "name": body.name, "location": body.location, "api_key_hash": key_hash},
        )
    ).mappings().first()
    if row is None:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Device already registered")
    await db.commit()
    return {
        "id": row["id"],
        "name": row["name"],
        "location": row["location"],
        "api_key": raw_key,
        "created_at": row["created_at"],
    }


@router.get("/devices", response_model=list[DeviceOut])
async def list_devices(db: AsyncSession = Depends(get_db)) -> list[DeviceOut]:
    rows = (
        await db.execute(
            text("SELECT id, name, location, last_seen_at, last_seq, created_at FROM devices ORDER BY id")
        )
    ).mappings().all()
    now = datetime.now(timezone.utc)
    return [
        DeviceOut(
            id=r["id"],
            name=r["name"],
            location=r["location"],
            status=derive_device_status(r["last_seen_at"], now),
            last_seen_at=r["last_seen_at"],
            last_seq=r["last_seq"],
            created_at=r["created_at"],
        )
        for r in rows
    ]


@router.post("/events", status_code=status.HTTP_202_ACCEPTED, response_model=IngestResponse)
async def ingest_events(
    request: Request,
    x_device_key: str | None = Header(default=None, alias="X-Device-Key"),
    db: AsyncSession = Depends(get_db),
) -> IngestResponse:
    if not x_device_key:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Missing X-Device-Key header")

    raw_bytes = bytearray()
    async for chunk in request.stream():
        raw_bytes.extend(chunk)
        if len(raw_bytes) > settings.max_request_bytes:
            raise HTTPException(status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE, detail="Request body too large")

    try:
        raw_body = json.loads(raw_bytes)
    except Exception:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid JSON body")

    if not isinstance(raw_body, (dict, list)):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Body must be a JSON object or array")

    items: list[Any] = raw_body if isinstance(raw_body, list) else [raw_body]
    if not items:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Empty event batch")
    if len(items) > settings.max_batch_size:
        raise HTTPException(
            status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
            detail=f"Batch size {len(items)} exceeds limit {settings.max_batch_size}",
        )

    # Validate items individually first so one malformed item never fails the whole batch.
    parsed: list[tuple[int, EventIn | None, EventIngestResult | None]] = []
    valid_device_ids: set[str] = set()
    max_allowed_occurred = datetime.now(timezone.utc) + timedelta(seconds=settings.max_future_skew_seconds)
    for idx, raw in enumerate(items):
        raw_eid = str(raw.get("event_id")) if isinstance(raw, dict) and raw.get("event_id") is not None else None
        try:
            ev = EventIn.model_validate(raw)
        except ValidationError as exc:
            metrics.inc("ops_events_ingested_total", status="rejected")
            parsed.append(
                (idx, None, EventIngestResult(index=idx, event_id=raw_eid, status="rejected", reason=exc.errors()[0]["msg"]))
            )
            continue
        if ev.occurred_at > max_allowed_occurred:
            metrics.inc("ops_events_ingested_total", status="rejected")
            parsed.append(
                (idx, None, EventIngestResult(index=idx, event_id=str(ev.event_id), status="rejected", reason="occurred_at too far in the future"))
            )
            continue
        parsed.append((idx, ev, None))
        valid_device_ids.add(ev.device_id)

    dev_hashes: dict[str, str] = {}
    if valid_device_ids:
        dev_rows = (
            await db.execute(
                text("SELECT id, api_key_hash FROM devices WHERE id = ANY(:ids)"),
                {"ids": list(valid_device_ids)},
            )
        ).mappings().all()
        dev_hashes = {r["id"]: r["api_key_hash"] for r in dev_rows}
        if any(not verify_api_key(x_device_key, h) for h in dev_hashes.values()):
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Invalid device credentials")

        if dev_hashes:
            # Check queue backpressure after auth so unauthenticated callers cannot probe queue depth.
            queue_depth = (
                await db.execute(text("SELECT count(*) FROM event_jobs WHERE status IN ('pending', 'processing')"))
            ).scalar_one()
            metrics.set_gauge("ops_queue_depth", float(queue_depth))
            if queue_depth >= settings.queue_backpressure_depth:
                metrics.inc("ops_ingest_backpressure_total")
                raise HTTPException(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    detail="Ingestion queue overloaded",
                    headers={"Retry-After": str(settings.retry_after_seconds)},
                )

    results: list[EventIngestResult] = []
    accepted = 0
    duplicate = 0
    rejected = 0

    for idx, ev, rej in parsed:
        if rej is not None or ev is None:
            rejected += 1
            results.append(rej)  # type: ignore[arg-type]
            continue
        if ev.device_id not in dev_hashes:
            rejected += 1
            metrics.inc("ops_events_ingested_total", status="rejected")
            results.append(
                EventIngestResult(index=idx, event_id=str(ev.event_id), status="rejected", reason="unknown device")
            )
            continue

        device_id_ctx.set(ev.device_id)
        event_id_ctx.set(str(ev.event_id))

        inserted = (
            await db.execute(
                text(
                    """
                    INSERT INTO events (event_id, device_id, seq, occurred_at, type, payload)
                    VALUES (:event_id, :device_id, :seq, :occurred_at, :type, CAST(:payload AS jsonb))
                    ON CONFLICT (device_id, event_id) DO NOTHING
                    RETURNING id, received_at
                    """
                ),
                {
                    "event_id": str(ev.event_id),
                    "device_id": ev.device_id,
                    "seq": ev.seq,
                    "occurred_at": ev.occurred_at,
                    "type": ev.type,
                    "payload": json.dumps(ev.payload),
                },
            )
        ).mappings().first()

        if inserted is None:
            duplicate += 1
            metrics.inc("ops_events_ingested_total", status="duplicate")
            results.append(EventIngestResult(index=idx, event_id=str(ev.event_id), status="duplicate"))
            continue

        inserted_id = inserted["id"]
        received_at = inserted["received_at"]

        # Enqueue job and advance device last_seen_at using server received_at (not device clock).
        await db.execute(
            text("INSERT INTO event_jobs (event_id, max_attempts) VALUES (:eid, :max_attempts)"),
            {"eid": inserted_id, "max_attempts": settings.job_max_attempts},
        )
        await db.execute(
            text(
                """
                UPDATE devices
                SET last_seen_at = GREATEST(last_seen_at, :received_at),
                    last_seq = GREATEST(last_seq, :seq)
                WHERE id = :device_id
                """
            ),
            {"device_id": ev.device_id, "received_at": received_at, "seq": ev.seq},
        )
        accepted += 1
        metrics.inc("ops_events_ingested_total", status="accepted")
        results.append(EventIngestResult(index=idx, event_id=str(ev.event_id), status="accepted"))

    await db.commit()
    logger.info("Ingested batch accepted=%d duplicate=%d rejected=%d", accepted, duplicate, rejected)
    return IngestResponse(accepted=accepted, duplicate=duplicate, rejected=rejected, results=results)
