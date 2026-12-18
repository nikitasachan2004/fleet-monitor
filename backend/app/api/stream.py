import asyncio
import json
import logging
from typing import AsyncGenerator

import asyncpg
from fastapi import APIRouter, Header, Query, Request
from fastapi.responses import StreamingResponse
from sqlalchemy import text

from app.config import settings
from app.db import SessionLocal

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/v1", tags=["stream"])


def _asyncpg_dsn() -> str:
    return settings.database_url.replace("postgresql+asyncpg://", "postgresql://", 1)


async def _fetch_after(cursor: int) -> list[dict]:
    async with SessionLocal() as db:
        if cursor == 0:
            rows = (
                await db.execute(
                    text("SELECT id, event_type, payload, created_at FROM stream_events ORDER BY id DESC LIMIT 50")
                )
            ).mappings().all()
            return [dict(r) for r in reversed(rows)]
        rows = (
            await db.execute(
                text(
                    "SELECT id, event_type, payload, created_at FROM stream_events WHERE id > :cur ORDER BY id ASC LIMIT 200"
                ),
                {"cur": cursor},
            )
        ).mappings().all()
        return [dict(r) for r in rows]


@router.get("/stream")
async def sse_stream(
    request: Request,
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
    last_id_q: int | None = Query(default=None, alias="last_event_id"),
) -> StreamingResponse:
    cursor = 0
    raw_id = last_event_id or (str(last_id_q) if last_id_q is not None else None)
    if raw_id and raw_id.isdigit():
        cursor = int(raw_id)

    async def event_generator() -> AsyncGenerator[str, None]:
        nonlocal cursor
        notify_queue: asyncio.Queue[None] = asyncio.Queue(maxsize=1)
        conn: asyncpg.Connection | None = None

        def _on_notify(_conn, _pid, _channel, _payload) -> None:
            if not notify_queue.full():
                notify_queue.put_nowait(None)

        try:
            conn = await asyncpg.connect(_asyncpg_dsn())
            await conn.add_listener("ops_stream", _on_notify)

            # Initial replay / catch-up from Last-Event-ID (drain in batches of 200).
            while True:
                batch = await _fetch_after(cursor)
                for row in batch:
                    cursor = row["id"]
                    yield f"id: {cursor}\nevent: {row['event_type']}\ndata: {json.dumps(row['payload'], default=str)}\n\n"
                if len(batch) < 200:
                    break

            while True:
                if await request.is_disconnected() or conn.is_closed():
                    break
                try:
                    await asyncio.wait_for(notify_queue.get(), timeout=15.0)
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
                    continue

                while True:
                    batch = await _fetch_after(cursor)
                    for row in batch:
                        cursor = row["id"]
                        yield f"id: {cursor}\nevent: {row['event_type']}\ndata: {json.dumps(row['payload'], default=str)}\n\n"
                    if len(batch) < 200:
                        break
        except asyncio.CancelledError:
            pass
        finally:
            if conn is not None:
                try:
                    await conn.remove_listener("ops_stream", _on_notify)
                    await conn.close()
                except Exception:
                    logger.debug("Error closing SSE listener connection", exc_info=True)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
