# Device Operations Platform

**Author:** Nikita Sachan

Real-time device telemetry ingestion, rule evaluation, incident deduplication, transactional notifications, and live operator dashboard backed by PostgreSQL.

## Quick Start (Docker Compose)

```bash
cp .env.example .env
docker compose up --build
```

- Dashboard: `http://localhost:3000`
- API & OpenAPI docs: `http://localhost:8000/docs`
- Health / Readiness / Metrics: `/healthz`, `/readyz`, `/metrics`

## Non-Docker Local Start

Requires PostgreSQL 15+, Python 3.12+ (`uv`), and Node 20+.

```bash
# 1. Create database (adjust user/port as needed)
createdb ops_platform
createdb ops_platform_test

# 2. Start API
cd backend && uv sync --dev
uv run uvicorn app.main:app --host 0.0.0.0 --port 8000

# 3. Start Worker (separate terminal)
cd backend && uv run python -m app.worker

# 4. Start Frontend (separate terminal)
cd frontend && npm install && npm run dev
```

Frontend runs at `http://localhost:5173` and proxies `/api/*` to `http://localhost:8000`.

## Run the Simulator

```bash
cd simulator && uv run simulate.py
```

Defaults: `4` devices at `1.0` events/sec for `75s`, with `35s` offline windows every `20s`. CLI flags: `--url`, `--devices`, `--rate`, `--duration` (`0` = infinite), `--offline-every`, `--offline-duration`, `--dup-rate`, `--ooo-rate`, `--malformed-rate`.

## Run Tests

```bash
# Backend integration tests (runs against real PostgreSQL)
cd backend && uv run pytest -v

# Frontend unit tests
cd frontend && npm test
```

## 5-Minute Evaluation Walkthrough

1. Start the API, worker, and frontend (via Docker Compose or local commands).
2. Run the simulator (`cd simulator && uv run simulate.py`). It registers 4 devices and seeds 3 default rules (High Temperature > 80C, Fault Event, 25s Silence).
3. Open the dashboard (`http://localhost:3000` or `http://localhost:5173`):
   - In **Overview**, watch live events stream via SSE without refreshing and check device statuses (`online` / `stale` / `offline`).
   - Around 20s in, a device goes offline for 35s: watch its status move from `online` to `stale` to `offline`, a **Device Silence (25s)** incident open, and then auto-resolve (`auto:device_recovered`) when it reconnects and replays its buffered events.
   - In **Incidents**, click an open incident to inspect **Incident Detail & Why** (`rule_evaluations` + linked trigger events), then click **Ack** and **Resolve**.
   - In **Rules**, create a threshold rule (for example, `temp > 60` for `2` consecutive events) or toggle/delete an existing rule.
   - Watch the simulator logs during replay: `duplicate` counts are reported and no duplicate incidents appear in the UI.
   - Temporarily stop the API process to test disconnect recovery: the simulator keeps its buffer and retries with backoff, while the dashboard keeps displaying last-known data with a reconnect banner and resumes from `Last-Event-ID` when the API returns.
