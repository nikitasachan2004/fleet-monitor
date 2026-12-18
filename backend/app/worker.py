import asyncio
import logging
import os
import socket

import httpx
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db import SessionLocal, apply_migrations
from app.logging_setup import configure_logging, device_id_ctx, event_id_ctx
from app.metrics import metrics
from app.notifications import dispatch_pending_notifications
from app.rules_engine import evaluate_event, evaluate_silence_rules

logger = logging.getLogger(__name__)


async def process_one_job(db: AsyncSession) -> bool:
    """Claim and process a single job with FOR UPDATE SKIP LOCKED + visibility lease."""
    # First fail any expired jobs that have already exhausted max_attempts.
    await db.execute(
        text(
            """
            UPDATE event_jobs
            SET status = 'failed',
                locked_until = NULL,
                last_error = COALESCE(last_error, 'Lease expired at max_attempts'),
                updated_at = now()
            WHERE status = 'processing' AND locked_until < now() AND attempts >= max_attempts
            """
        )
    )

    job = (
        await db.execute(
            text(
                """
                WITH next_job AS (
                    SELECT id
                    FROM event_jobs
                    WHERE attempts < max_attempts
                      AND (status = 'pending' OR (status = 'processing' AND locked_until < now()))
                    ORDER BY id
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                UPDATE event_jobs j
                SET status = 'processing',
                    attempts = j.attempts + 1,
                    locked_until = now() + make_interval(secs => :lease),
                    updated_at = now()
                FROM next_job
                WHERE j.id = next_job.id
                RETURNING j.id, j.event_id, j.attempts, j.max_attempts
                """
            ),
            {"lease": settings.job_lease_seconds},
        )
    ).mappings().first()

    if not job:
        await db.commit()
        return False

    job_id = job["id"]
    event_row_id = job["event_id"]
    attempts = job["attempts"]
    max_attempts = job["max_attempts"]
    await db.commit()

    try:
        async with db.begin():
            ev = (
                await db.execute(text("SELECT * FROM events WHERE id = :eid"), {"eid": event_row_id})
            ).mappings().one()
            dev = (
                await db.execute(text("SELECT * FROM devices WHERE id = :did"), {"did": ev["device_id"]})
            ).mappings().one()

            device_id_ctx.set(ev["device_id"])
            event_id_ctx.set(str(ev["event_id"]))

            await evaluate_event(db, dict(ev), dict(dev))
            res = await db.execute(
                text(
                    """
                    UPDATE event_jobs
                    SET status = 'done', locked_until = NULL, updated_at = now()
                    WHERE id = :jid AND status = 'processing' AND attempts = :attempts
                    """
                ),
                {"jid": job_id, "attempts": attempts},
            )
            if res.rowcount != 1:
                raise RuntimeError(f"Lost lease for job {job_id} (attempt {attempts}); rolling back")
            metrics.inc("ops_jobs_processed_total", status="done")
    except Exception as exc:
        logger.exception("Job %d failed (attempt %d/%d)", job_id, attempts, max_attempts)
        new_status = "failed" if attempts >= max_attempts else "pending"
        async with db.begin():
            await db.execute(
                text(
                    """
                    UPDATE event_jobs
                    SET status = :status,
                        locked_until = NULL,
                        last_error = :err,
                        updated_at = now()
                    WHERE id = :jid AND status = 'processing' AND attempts = :attempts
                    """
                ),
                {"jid": job_id, "attempts": attempts, "status": new_status, "err": str(exc)[:1000]},
            )
        metrics.inc("ops_jobs_processed_total", status=new_status)
        return False
    finally:
        device_id_ctx.set(None)
        event_id_ctx.set(None)

    return True


async def _heartbeat(worker_id: str) -> None:
    async with SessionLocal() as db:
        await db.execute(
            text(
                """
                INSERT INTO worker_heartbeats (worker_id, last_seen_at)
                VALUES (:wid, now())
                ON CONFLICT (worker_id) DO UPDATE SET last_seen_at = now()
                """
            ),
            {"wid": worker_id},
        )
        await db.commit()


async def run_worker() -> None:
    configure_logging()
    await apply_migrations()
    worker_id = f"{socket.gethostname()}-{os.getpid()}"
    logger.info("Worker %s started", worker_id)

    last_silence_check = 0.0
    last_hb = 0.0
    loop = asyncio.get_running_loop()

    async with httpx.AsyncClient(timeout=settings.webhook_timeout_seconds) as http_client:
        while True:
            try:
                now = loop.time()
                if now - last_hb >= 5.0:
                    await _heartbeat(worker_id)
                    last_hb = now

                if now - last_silence_check >= settings.silence_check_interval:
                    async with SessionLocal() as db:
                        async with db.begin():
                            await evaluate_silence_rules(db)
                    last_silence_check = now

                async with SessionLocal() as db:
                    did_work = await process_one_job(db)

                async with SessionLocal() as db:
                    did_notif = await dispatch_pending_notifications(db, http_client)

                if not did_work and not did_notif:
                    await asyncio.sleep(settings.worker_poll_interval)
            except Exception:
                logger.exception("Worker loop error; continuing after backoff")
                await asyncio.sleep(settings.worker_poll_interval)


if __name__ == "__main__":
    asyncio.run(run_worker())
