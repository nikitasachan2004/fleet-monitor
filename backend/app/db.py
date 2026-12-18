from pathlib import Path
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from app.config import settings

MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "migrations"


def make_engine(url: str | None = None) -> AsyncEngine:
    return create_async_engine(url or settings.database_url, pool_size=20, max_overflow=10)


engine = make_engine()
SessionLocal = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)


async def apply_migrations(target_engine: AsyncEngine | None = None) -> None:
    eng = target_engine or engine
    sql_files = sorted(MIGRATIONS_DIR.glob("*.sql"))
    async with eng.begin() as conn:
        await conn.execute(text("SELECT pg_advisory_xact_lock(734001)"))
        for sql_file in sql_files:
            raw = sql_file.read_text(encoding="utf-8")
            # asyncpg executes one statement per prepared call, so split on ';' outside quotes.
            for stmt in _split_sql(raw):
                await conn.execute(text(stmt))


def _split_sql(sql: str) -> list[str]:
    stmts: list[str] = []
    buf: list[str] = []
    in_single = False
    for line in sql.splitlines():
        stripped = line.strip()
        if not in_single and stripped.startswith("--"):
            continue
        for ch in line:
            if ch == "'":
                in_single = not in_single
            buf.append(ch)
            if ch == ";" and not in_single:
                s = "".join(buf).strip()
                if s and s != ";":
                    stmts.append(s[:-1].strip())
                buf.clear()
        buf.append("\n")
    tail = "".join(buf).strip()
    if tail:
        stmts.append(tail)
    return stmts
