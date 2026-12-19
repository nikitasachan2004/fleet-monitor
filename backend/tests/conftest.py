import os
import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

os.environ["DATABASE_URL"] = os.environ.get(
    "TEST_DATABASE_URL", "postgresql+asyncpg://ops:ops@localhost:5432/ops_platform_test"
)

from app import db as db_mod
from app.main import app


@pytest_asyncio.fixture(scope="session", autouse=True)
async def _init_test_db():
    await db_mod.apply_migrations(db_mod.engine)
    yield
    await db_mod.engine.dispose()


@pytest_asyncio.fixture(autouse=True)
async def _clean_tables():
    async with db_mod.engine.begin() as conn:
        await conn.execute(
            text(
                """
                TRUNCATE TABLE
                    rule_evaluations,
                    incident_events,
                    notifications,
                    incidents,
                    rules,
                    event_jobs,
                    events,
                    devices,
                    stream_events,
                    worker_heartbeats
                RESTART IDENTITY CASCADE
                """
            )
        )
    yield


@pytest_asyncio.fixture
async def db() -> AsyncSession:
    async with db_mod.SessionLocal() as session:
        yield session


@pytest_asyncio.fixture
async def client():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c
