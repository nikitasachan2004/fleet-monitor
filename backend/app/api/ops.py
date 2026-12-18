from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Response, status
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.ingest import get_db
from app.metrics import metrics

router = APIRouter(tags=["ops"])


@router.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/readyz")
async def readyz(db: AsyncSession = Depends(get_db)) -> dict[str, Any]:
    try:
        await db.execute(text("SELECT 1"))
        queue_depth = (
            await db.execute(text("SELECT count(*) FROM event_jobs WHERE status IN ('pending', 'processing')"))
        ).scalar_one()
        hb = (
            await db.execute(
                text("SELECT worker_id, last_seen_at FROM worker_heartbeats ORDER BY last_seen_at DESC LIMIT 1")
            )
        ).mappings().first()
    except Exception as exc:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=f"DB unavailable: {exc}")

    worker_alive = False
    last_hb = None
    if hb is not None:
        last_hb = hb["last_seen_at"].isoformat()
        worker_alive = (datetime.now(timezone.utc) - hb["last_seen_at"]).total_seconds() < 30

    metrics.set_gauge("ops_queue_depth", float(queue_depth))
    return {
        "status": "ready",
        "db": "ok",
        "queue_depth": queue_depth,
        "worker_alive": worker_alive,
        "worker_last_heartbeat": last_hb,
    }


@router.get("/metrics")
async def prometheus_metrics(db: AsyncSession = Depends(get_db)) -> Response:
    queue_depth = (
        await db.execute(text("SELECT count(*) FROM event_jobs WHERE status IN ('pending', 'processing')"))
    ).scalar_one()
    open_incidents = (
        await db.execute(text("SELECT count(*) FROM incidents WHERE state IN ('open', 'acknowledged')"))
    ).scalar_one()
    dlq_count = (
        await db.execute(text("SELECT count(*) FROM notifications WHERE status = 'dead_letter'"))
    ).scalar_one()
    metrics.set_gauge("ops_queue_depth", float(queue_depth))
    metrics.set_gauge("ops_open_incidents", float(open_incidents))
    metrics.set_gauge("ops_notifications_dead_letter", float(dlq_count))

    # Derive worker-side counters from Postgres so /metrics reflects worker activity across processes.
    lines = [metrics.render().rstrip()]
    job_rows = (
        await db.execute(text("SELECT status, count(*) AS cnt FROM event_jobs GROUP BY status ORDER BY status"))
    ).mappings().all()
    for r in job_rows:
        lines.append(f'ops_jobs_processed_total{{status="{r["status"]}"}} {r["cnt"]}')

    inc_rows = (
        await db.execute(
            text("SELECT severity, count(*) AS cnt, COALESCE(sum(occurrence_count - 1), 0) AS deduped FROM incidents GROUP BY severity ORDER BY severity")
        )
    ).mappings().all()
    total_deduped = 0
    for r in inc_rows:
        lines.append(f'ops_incidents_created_total{{severity="{r["severity"]}"}} {r["cnt"]}')
        total_deduped += int(r["deduped"])
    lines.append(f"ops_incidents_deduped_total {total_deduped}")

    notif_rows = (
        await db.execute(
            text("SELECT channel, status, count(*) AS cnt FROM notifications GROUP BY channel, status ORDER BY channel, status")
        )
    ).mappings().all()
    for r in notif_rows:
        lines.append(f'ops_notifications_total{{channel="{r["channel"]}",status="{r["status"]}"}} {r["cnt"]}')

    body = "\n".join(line for line in lines if line) + "\n"
    return Response(content=body, media_type="text/plain; version=0.0.4")


@router.get("/api/v1/stats")
async def operational_stats(db: AsyncSession = Depends(get_db)) -> dict[str, Any]:
    row = (
        await db.execute(
            text(
                """
                SELECT
                    (SELECT count(*) FROM events WHERE received_at >= now() - interval '1 minute') AS events_per_min,
                    (SELECT count(*) FROM incidents WHERE state IN ('open', 'acknowledged')) AS open_incidents,
                    (SELECT count(*) FROM event_jobs WHERE status IN ('pending', 'processing')) AS queue_depth,
                    (SELECT count(*) FROM event_jobs WHERE status = 'failed') AS failed_jobs,
                    (SELECT count(*) FROM notifications WHERE status = 'dead_letter') AS notification_failures
                """
            )
        )
    ).mappings().one()
    return dict(row)


@router.get("/api/v1/admin/failures")
async def admin_failures(db: AsyncSession = Depends(get_db)) -> dict[str, Any]:
    failed_jobs = (
        await db.execute(
            text(
                """
                SELECT j.id, j.event_id AS event_row_id, e.event_id, e.device_id, e.type,
                       j.attempts, j.max_attempts, j.last_error, j.updated_at
                FROM event_jobs j
                JOIN events e ON e.id = j.event_id
                WHERE j.status = 'failed'
                ORDER BY j.updated_at DESC
                LIMIT 100
                """
            )
        )
    ).mappings().all()

    notifications = (
        await db.execute(
            text(
                """
                SELECT id, incident_id, channel, target, status, attempts, max_attempts,
                       next_attempt_at, last_error, created_at, sent_at
                FROM notifications
                WHERE status != 'sent'
                ORDER BY id DESC
                LIMIT 100
                """
            )
        )
    ).mappings().all()

    return {
        "failed_jobs": [dict(r) for r in failed_jobs],
        "notifications": [dict(r) for r in notifications],
    }
