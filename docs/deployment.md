# Deployment, Monitoring, and Scaling

## Production Deployment

1. **Compute**: Run `api` (stateless, 2+ replicas behind a load balancer with HTTP/1.1+ and `proxy_buffering off` for SSE) and `worker` (2+ replicas; `SKIP LOCKED` coordinates work safely without leader election).
2. **Database**: Managed PostgreSQL 15+ (RDS / Cloud SQL) with automated backups, connection pooling (PgBouncer in transaction mode for API/worker; direct connection for SSE `LISTEN/NOTIFY` listener), and `work_mem` tuned for index scans.
3. **Secrets**: Inject `DATABASE_URL`, `WEBHOOK_URL`, and TLS certs via a secret manager (AWS Secrets Manager / Vault). Never bake credentials into images or `.env` files in git.
4. **Security**: Terminate TLS at the load balancer, restrict `/api/v1/admin/*`, `/api/v1/rules`, and `/metrics` to internal/VPN or OIDC-authenticated operator traffic, while exposing `/api/v1/events` to devices.

## Monitoring & Alerting

Scrape `/metrics` (Prometheus) and probe `/healthz` (liveness) and `/readyz` (readiness, includes DB check and worker heartbeat age):

- **Queue depth growing**: Alert if `ops_queue_depth > 1000` for 5m (scale worker replicas or raise `QUEUE_BACKPRESSURE_DEPTH`).
- **Backpressure active**: Alert on `rate(ops_ingest_backpressure_total[5m]) > 0`.
- **Dead-letter notifications**: Alert if `ops_notifications_dead_letter > 0`.
- **Worker down**: Alert if `/readyz` reports `worker_alive: false` for > 60s.

## Scaling Path

1. **Measured single-node baseline** (Apple M4, local PostgreSQL 15, 20 devices x 50-event batches): **~1,800 events/sec** HTTP batch ingest and **~253 events/sec** single-worker end-to-end rule evaluation drain. Scale `api` and `worker` horizontally as needed; switch `ingest.py` to `UNNEST` / `executemany` if single-row inserts become CPU-bound.
2. **Higher throughput (2,000 - 10,000 events/sec)**:
   - Partition `events` and `rule_evaluations` monthly/weekly by `received_at` (or hash-partition by `device_id`) and archive old partitions to S3/Parquet.
   - Add a PostgreSQL **read replica** for dashboard queries (`/api/v1/events`, `/api/v1/incidents`, `/api/v1/stats`) so heavy UI reads do not contend with ingestion writes.
3. **10,000+ events/sec (When to move to a broker)**:
   - Introduce **Kafka / NATS JetStream** partitioned by `device_id` in front of the worker tier when `event_jobs` vacuum/index overhead on PostgreSQL saturates IOPS, or when per-device strict ordering across multiple consumer groups is required.
   - Keep PostgreSQL as the system of record for `devices`, `incidents`, and `rules`.
