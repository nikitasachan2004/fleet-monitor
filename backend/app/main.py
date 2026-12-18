import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response, status
from fastapi.middleware.cors import CORSMiddleware

from app.api.incidents import router as incidents_router
from app.api.ingest import router as ingest_router
from app.api.ops import router as ops_router
from app.api.rules import router as rules_router
from app.api.stream import router as stream_router
from app.config import settings
from app.db import apply_migrations
from app.logging_setup import configure_logging, device_id_ctx, event_id_ctx, request_id_ctx


@asynccontextmanager
async def lifespan(_app: FastAPI):
    configure_logging()
    await apply_migrations()
    yield


app = FastAPI(title="Device Operations Platform", version="0.1.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[o.strip() for o in settings.cors_origins.split(",") if o.strip()],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def request_context_and_size_limit(request: Request, call_next):
    req_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    request_id_ctx.set(req_id)
    device_id_ctx.set(None)
    event_id_ctx.set(None)

    cl = request.headers.get("content-length")
    if cl:
        try:
            if int(cl) > settings.max_request_bytes:
                return Response(content="Request body too large", status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE)
        except ValueError:
            return Response(content="Invalid Content-Length header", status_code=status.HTTP_400_BAD_REQUEST)

    response = await call_next(request)
    response.headers["X-Request-ID"] = req_id
    return response


app.include_router(ops_router)
app.include_router(ingest_router)
app.include_router(rules_router)
app.include_router(incidents_router)
app.include_router(stream_router)
