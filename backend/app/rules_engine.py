import json
import operator
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.metrics import metrics

OPS = {
    ">": operator.gt,
    ">=": operator.ge,
    "<": operator.lt,
    "<=": operator.le,
    "==": operator.eq,
    "!=": operator.ne,
}


def rule_applies(rule: dict[str, Any], device: dict[str, Any]) -> bool:
    st = rule["scope_type"]
    if st == "all":
        return True
    if st == "location":
        return device["location"] == rule["scope_value"]
    if st == "device":
        return device["id"] == rule["scope_value"]
    return False


def _eval_threshold(payload: dict[str, Any], cfg: dict[str, Any]) -> tuple[bool, str]:
    field = cfg.get("field", "")
    op_str = cfg.get("op", ">")
    target = cfg.get("value")
    op_fn = OPS.get(op_str)
    if op_fn is None:
        return False, f"Unsupported operator {op_str}"
    if field not in payload:
        return False, f"Field '{field}' missing in payload"
    val = payload[field]
    if isinstance(val, bool) or isinstance(target, bool):
        return False, f"Boolean value not numeric for '{field}': {val!r}"
    try:
        num_val = float(val)
        num_target = float(target)
    except (TypeError, ValueError):
        return False, f"Non-numeric value for '{field}': {val!r}"
    matched = op_fn(num_val, num_target)
    return matched, f"{field}={num_val} {op_str} {num_target} -> {matched}"


async def _emit_stream(db: AsyncSession, event_type: str, payload: dict[str, Any]) -> None:
    row = (
        await db.execute(
            text(
                """
                INSERT INTO stream_events (event_type, payload)
                VALUES (:etype, CAST(:payload AS jsonb))
                RETURNING id
                """
            ),
            {"etype": event_type, "payload": json.dumps(payload, default=str)},
        )
    ).scalar_one()
    await db.execute(text("SELECT pg_notify('ops_stream', :sid)"), {"sid": str(row)})


def _route_notification_target(location: str, severity: str) -> str:
    if severity == "critical":
        return f"oncall-critical@{location}"
    if severity == "warning":
        return f"ops-{location}"
    return "ops-digest"


async def _enqueue_notifications(
    db: AsyncSession,
    incident_id: int,
    rule: dict[str, Any],
    device: dict[str, Any],
    summary: str,
) -> None:
    target = _route_notification_target(device["location"], rule["severity"])
    payload = {
        "incident_id": incident_id,
        "rule_id": rule["id"],
        "rule_name": rule["name"],
        "device_id": device["id"],
        "location": device["location"],
        "severity": rule["severity"],
        "target": target,
        "summary": summary,
    }
    channels = ["log"]
    if settings.webhook_url:
        channels.append("webhook")
    for ch in channels:
        ch_target = settings.webhook_url if ch == "webhook" else target
        await db.execute(
            text(
                """
                INSERT INTO notifications (incident_id, channel, target, payload, max_attempts)
                VALUES (:iid, :ch, :target, CAST(:payload AS jsonb), :max_attempts)
                """
            ),
            {
                "iid": incident_id,
                "ch": ch,
                "target": ch_target,
                "payload": json.dumps(payload, default=str),
                "max_attempts": settings.notif_max_attempts,
            },
        )


async def _upsert_incident(
    db: AsyncSession,
    rule: dict[str, Any],
    device: dict[str, Any],
    occurred_at: datetime,
    summary: str,
    event_row_id: int | None,
) -> tuple[int, bool]:
    # Partial unique index uq_active_incident guarantees at most one open/acknowledged incident per (rule_id, device_id).
    row = (
        await db.execute(
            text(
                """
                INSERT INTO incidents (rule_id, device_id, state, severity, summary, occurrence_count, opened_at, last_occurred_at)
                VALUES (:rule_id, :device_id, 'open', :severity, :summary, 1, :occurred_at, :occurred_at)
                ON CONFLICT (rule_id, device_id) WHERE state IN ('open', 'acknowledged')
                DO UPDATE SET
                    occurrence_count = incidents.occurrence_count + 1,
                    last_occurred_at = GREATEST(incidents.last_occurred_at, EXCLUDED.last_occurred_at),
                    summary = CASE
                        WHEN EXCLUDED.last_occurred_at >= incidents.last_occurred_at THEN EXCLUDED.summary
                        ELSE incidents.summary
                    END
                RETURNING id, (xmax = 0) AS created
                """
            ),
            {
                "rule_id": rule["id"],
                "device_id": device["id"],
                "severity": rule["severity"],
                "summary": summary,
                "occurred_at": occurred_at,
            },
        )
    ).mappings().one()
    incident_id = int(row["id"])
    created = bool(row["created"])

    if event_row_id is not None:
        await db.execute(
            text(
                """
                INSERT INTO incident_events (incident_id, event_id)
                VALUES (:iid, :eid)
                ON CONFLICT DO NOTHING
                """
            ),
            {"iid": incident_id, "eid": event_row_id},
        )

    if created:
        metrics.inc("ops_incidents_created_total", severity=rule["severity"])
        await _enqueue_notifications(db, incident_id, rule, device, summary)
        await _emit_stream(
            db,
            "incident.opened",
            {"id": incident_id, "rule_id": rule["id"], "device_id": device["id"], "severity": rule["severity"], "summary": summary},
        )
    else:
        metrics.inc("ops_incidents_deduped_total")
        await _emit_stream(
            db,
            "incident.updated",
            {"id": incident_id, "rule_id": rule["id"], "device_id": device["id"], "summary": summary},
        )
    return incident_id, created


async def _record_eval(
    db: AsyncSession,
    rule_id: int,
    event_row_id: int | None,
    device_id: str,
    matched: bool,
    reason: str,
    outcome: str,
    incident_id: int | None = None,
) -> None:
    await db.execute(
        text(
            """
            INSERT INTO rule_evaluations (rule_id, event_id, device_id, matched, reason, outcome, incident_id)
            VALUES (:rid, :eid, :did, :matched, :reason, :outcome, :iid)
            """
        ),
        {
            "rid": rule_id,
            "eid": event_row_id,
            "did": device_id,
            "matched": matched,
            "reason": reason,
            "outcome": outcome,
            "iid": incident_id,
        },
    )


async def evaluate_event(db: AsyncSession, event: dict[str, Any], device: dict[str, Any]) -> None:
    # Auto-resolve active silence incidents if device is reporting again.
    active_silence = (
        await db.execute(
            text(
                """
                SELECT i.id AS incident_id, r.id AS rule_id, r.config
                FROM incidents i
                JOIN rules r ON r.id = i.rule_id
                WHERE i.device_id = :did
                  AND i.state IN ('open', 'acknowledged')
                  AND i.opened_at <= :occ
                  AND r.rule_type = 'silence'
                """
            ),
            {"did": device["id"], "occ": event["occurred_at"]},
        )
    ).mappings().all()

    for s_inc in active_silence:
        if s_inc["config"].get("auto_resolve", True):
            resolved_id = (
                await db.execute(
                    text(
                        """
                        UPDATE incidents
                        SET state = 'resolved', resolved_at = now(), resolved_by = 'auto:device_recovered'
                        WHERE id = :iid AND state != 'resolved'
                        RETURNING id
                        """
                    ),
                    {"iid": s_inc["incident_id"]},
                )
            ).scalar_one_or_none()
            if resolved_id is not None:
                await _record_eval(
                    db,
                    s_inc["rule_id"],
                    event["id"],
                    device["id"],
                    False,
                    "Device reported again; silence incident auto-resolved",
                    "incident_resolved",
                    s_inc["incident_id"],
                )
                await _emit_stream(
                    db,
                    "incident.resolved",
                    {"id": s_inc["incident_id"], "device_id": device["id"], "resolved_by": "auto:device_recovered"},
                )

    rules = (
        await db.execute(
            text("SELECT * FROM rules WHERE enabled = true AND deleted_at IS NULL AND rule_type IN ('threshold', 'event_type') ORDER BY id")
        )
    ).mappings().all()

    for rule in rules:
        r_dict = dict(rule)
        if not rule_applies(r_dict, device):
            continue

        cfg = r_dict["config"]
        if r_dict["rule_type"] == "event_type":
            expected = cfg.get("event_type")
            matched = event["type"] == expected
            reason = f"event.type={event['type']!r} == {expected!r} -> {matched}"
            if matched:
                iid, created = await _upsert_incident(
                    db, r_dict, device, event["occurred_at"], f"{r_dict['name']} on {device['id']}", event["id"]
                )
                await _record_eval(
                    db, r_dict["id"], event["id"], device["id"], True, reason,
                    "incident_created" if created else "incident_deduped", iid
                )
            else:
                await _record_eval(db, r_dict["id"], event["id"], device["id"], False, reason, "no_match")
            continue

        # Threshold rule (supports optional consecutive >= 1 evaluated in occurred_at order).
        matched_now, reason = _eval_threshold(event["payload"], cfg)
        if not matched_now:
            await _record_eval(db, r_dict["id"], event["id"], device["id"], False, reason, "no_match")
            continue

        consecutive = max(1, int(cfg.get("consecutive", 1)))
        if consecutive > 1:
            before = (
                await db.execute(
                    text(
                        """
                        SELECT payload FROM events
                        WHERE device_id = :did AND (occurred_at, seq) <= (:occ, :seq)
                        ORDER BY occurred_at DESC, seq DESC
                        LIMIT :lim
                        """
                    ),
                    {"did": device["id"], "occ": event["occurred_at"], "seq": event["seq"], "lim": consecutive},
                )
            ).mappings().all()
            after = (
                await db.execute(
                    text(
                        """
                        SELECT payload FROM events
                        WHERE device_id = :did AND (occurred_at, seq) > (:occ, :seq)
                        ORDER BY occurred_at ASC, seq ASC
                        LIMIT :lim
                        """
                    ),
                    {"did": device["id"], "occ": event["occurred_at"], "seq": event["seq"], "lim": consecutive - 1},
                )
            ).mappings().all()
            window = list(reversed(before)) + list(after)
            # Check for any contiguous run of `consecutive` matching events in occurred_at order.
            streak = 0
            max_streak = 0
            for row in window:
                if _eval_threshold(row["payload"], cfg)[0]:
                    streak += 1
                    max_streak = max(max_streak, streak)
                else:
                    streak = 0
            if max_streak < consecutive:
                await _record_eval(
                    db, r_dict["id"], event["id"], device["id"], False,
                    f"{reason}; consecutive={max_streak}/{consecutive}", "pending_consecutive"
                )
                continue
            reason = f"{reason} (consecutive={consecutive}/{consecutive})"

        iid, created = await _upsert_incident(
            db, r_dict, device, event["occurred_at"], f"{r_dict['name']} on {device['id']}: {reason}", event["id"]
        )
        await _record_eval(
            db, r_dict["id"], event["id"], device["id"], True, reason,
            "incident_created" if created else "incident_deduped", iid
        )

    await _emit_stream(
        db,
        "event.ingested",
        {
            "id": event["id"],
            "event_id": str(event["event_id"]),
            "device_id": device["id"],
            "seq": event["seq"],
            "type": event["type"],
            "occurred_at": event["occurred_at"].isoformat(),
            "payload": event["payload"],
        },
    )


async def evaluate_silence_rules(db: AsyncSession) -> int:
    rules = (
        await db.execute(text("SELECT * FROM rules WHERE enabled = true AND deleted_at IS NULL AND rule_type = 'silence' ORDER BY id"))
    ).mappings().all()
    if not rules:
        return 0

    devices = (await db.execute(text("SELECT * FROM devices ORDER BY id"))).mappings().all()
    now = datetime.now(timezone.utc)
    triggered = 0

    for rule in rules:
        r_dict = dict(rule)
        silence_secs = float(r_dict["config"].get("silence_seconds", 60))
        for dev in devices:
            d_dict = dict(dev)
            if not rule_applies(r_dict, d_dict):
                continue
            # Lock device row briefly & skip if already active or recovered since snapshot.
            fresh_dev = (
                await db.execute(
                    text(
                        """
                        SELECT * FROM devices d
                        WHERE d.id = :did
                          AND COALESCE(d.last_seen_at, d.created_at) <= now() - make_interval(secs => :secs)
                          AND NOT EXISTS (
                              SELECT 1 FROM incidents i
                              WHERE i.rule_id = :rid AND i.device_id = d.id AND i.state IN ('open', 'acknowledged')
                          )
                        FOR SHARE OF d
                        """
                    ),
                    {"did": d_dict["id"], "secs": silence_secs, "rid": r_dict["id"]},
                )
            ).mappings().first()
            if not fresh_dev:
                continue
            ref_time = fresh_dev["last_seen_at"] or fresh_dev["created_at"]
            age = (now - ref_time).total_seconds()
            summary = f"No events from {d_dict['id']} for {int(age)}s (threshold {int(silence_secs)}s)"
            iid, created = await _upsert_incident(db, r_dict, dict(fresh_dev), now, summary, None)
            if created:
                triggered += 1
                await _record_eval(
                    db, r_dict["id"], None, d_dict["id"], True, summary, "incident_created", iid
                )
    return triggered
