import logging
import random

import httpx
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.metrics import metrics

logger = logging.getLogger(__name__)


async def dispatch_pending_notifications(
    db: AsyncSession,
    http_client: httpx.AsyncClient | None = None,
) -> int:
    """Claim one due notification with FOR UPDATE SKIP LOCKED (row lock held during HTTP call; at-least-once)."""
    own_client = http_client is None
    client = http_client or httpx.AsyncClient(timeout=settings.webhook_timeout_seconds)
    processed = 0

    try:
        while processed < 10:
            row = (
                await db.execute(
                    text(
                        """
                        SELECT id, incident_id, channel, target, payload, attempts, max_attempts
                        FROM notifications
                        WHERE status = 'pending' AND next_attempt_at <= now()
                        ORDER BY next_attempt_at ASC, id ASC
                        FOR UPDATE SKIP LOCKED
                        LIMIT 1
                        """
                    )
                )
            ).mappings().first()
            if not row:
                await db.rollback()
                break

            nid = row["id"]
            attempt = row["attempts"] + 1
            max_attempts = row["max_attempts"]
            try:
                if row["channel"] == "log":
                    logger.info("NOTIFICATION target=%s payload=%s", row["target"], row["payload"])
                elif row["channel"] == "webhook":
                    resp = await client.post(row["target"], json=row["payload"])
                    if resp.status_code >= 400:
                        raise RuntimeError(f"Webhook HTTP {resp.status_code}: {resp.text[:200]}")

                await db.execute(
                    text(
                        """
                        UPDATE notifications
                        SET status = 'sent', attempts = :att, sent_at = now(), last_error = NULL
                        WHERE id = :nid
                        """
                    ),
                    {"nid": nid, "att": attempt},
                )
                metrics.inc("ops_notifications_total", status="sent", channel=row["channel"])
            except Exception as exc:
                err_msg = str(exc)[:500]
                if attempt >= max_attempts:
                    await db.execute(
                        text(
                            """
                            UPDATE notifications
                            SET status = 'dead_letter', attempts = :att, last_error = :err
                            WHERE id = :nid
                            """
                        ),
                        {"nid": nid, "att": attempt, "err": err_msg},
                    )
                    metrics.inc("ops_notifications_total", status="dead_letter", channel=row["channel"])
                    logger.warning("Notification %d dead-lettered after %d attempts: %s", nid, attempt, err_msg)
                else:
                    delay = min(300.0, settings.notif_base_backoff_seconds * (2 ** (attempt - 1)) * random.uniform(0.8, 1.2))
                    await db.execute(
                        text(
                            """
                            UPDATE notifications
                            SET attempts = :att,
                                next_attempt_at = now() + make_interval(secs => :delay),
                                last_error = :err
                            WHERE id = :nid
                            """
                        ),
                        {"nid": nid, "att": attempt, "delay": delay, "err": err_msg},
                    )
                    metrics.inc("ops_notifications_total", status="retry", channel=row["channel"])
            await db.commit()
            processed += 1
    finally:
        if own_client:
            await client.aclose()

    return processed
