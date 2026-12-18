import json
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.ingest import get_db
from app.rules_engine import OPS

router = APIRouter(prefix="/api/v1/rules", tags=["rules"])


def _validate_rule_config(rule_type: str, cfg: dict[str, Any]) -> None:
    if rule_type == "threshold":
        field = cfg.get("field")
        op = cfg.get("op")
        val = cfg.get("value")
        cons = cfg.get("consecutive", 1)
        if not isinstance(field, str) or not field.strip():
            raise HTTPException(status_code=400, detail="threshold rule requires non-empty string 'field'")
        if op not in OPS:
            raise HTTPException(status_code=400, detail=f"threshold rule 'op' must be one of {list(OPS)}")
        if isinstance(val, bool) or not isinstance(val, (int, float)):
            raise HTTPException(status_code=400, detail="threshold rule 'value' must be numeric")
        if isinstance(cons, bool) or not isinstance(cons, int) or cons < 1:
            raise HTTPException(status_code=400, detail="threshold rule 'consecutive' must be integer >= 1")
    elif rule_type == "event_type":
        et = cfg.get("event_type")
        if not isinstance(et, str) or not et.strip():
            raise HTTPException(status_code=400, detail="event_type rule requires non-empty string 'event_type'")
    elif rule_type == "silence":
        sec = cfg.get("silence_seconds")
        if isinstance(sec, bool) or not isinstance(sec, (int, float)) or sec <= 0:
            raise HTTPException(status_code=400, detail="silence rule requires numeric 'silence_seconds' > 0")


class RuleCreate(BaseModel):
    name: str = Field(min_length=1, max_length=256)
    rule_type: Literal["threshold", "silence", "event_type"]
    enabled: bool = True
    severity: Literal["info", "warning", "critical"] = "warning"
    scope_type: Literal["all", "location", "device"] = "all"
    scope_value: str | None = None
    config: dict[str, Any]


class RuleUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=256)
    enabled: bool | None = None
    severity: Literal["info", "warning", "critical"] | None = None
    scope_type: Literal["all", "location", "device"] | None = None
    scope_value: str | None = None
    config: dict[str, Any] | None = None


@router.get("")
async def list_rules(db: AsyncSession = Depends(get_db)) -> list[dict[str, Any]]:
    rows = (await db.execute(text("SELECT * FROM rules WHERE deleted_at IS NULL ORDER BY id"))).mappings().all()
    return [dict(r) for r in rows]


@router.post("", status_code=status.HTTP_201_CREATED)
async def create_rule(body: RuleCreate, db: AsyncSession = Depends(get_db)) -> dict[str, Any]:
    if body.scope_type != "all" and not body.scope_value:
        raise HTTPException(status_code=400, detail="scope_value required when scope_type is not 'all'")
    _validate_rule_config(body.rule_type, body.config)
    scope_val = None if body.scope_type == "all" else body.scope_value
    row = (
        await db.execute(
            text(
                """
                INSERT INTO rules (name, rule_type, enabled, severity, scope_type, scope_value, config)
                VALUES (:name, :rule_type, :enabled, :severity, :scope_type, :scope_value, CAST(:config AS jsonb))
                RETURNING *
                """
            ),
            {
                "name": body.name,
                "rule_type": body.rule_type,
                "enabled": body.enabled,
                "severity": body.severity,
                "scope_type": body.scope_type,
                "scope_value": scope_val,
                "config": json.dumps(body.config),
            },
        )
    ).mappings().one()
    await db.commit()
    return dict(row)


@router.patch("/{rule_id}")
async def update_rule(rule_id: int, body: RuleUpdate, db: AsyncSession = Depends(get_db)) -> dict[str, Any]:
    existing = (
        await db.execute(text("SELECT * FROM rules WHERE id = :id AND deleted_at IS NULL"), {"id": rule_id})
    ).mappings().first()
    if not existing:
        raise HTTPException(status_code=404, detail="Rule not found")

    scope_type = body.scope_type if body.scope_type is not None else existing["scope_type"]
    scope_value = None if scope_type == "all" else (body.scope_value if body.scope_value is not None else existing["scope_value"])
    if scope_type != "all" and not scope_value:
        raise HTTPException(status_code=400, detail="scope_value required when scope_type is not 'all'")
    cfg = body.config if body.config is not None else existing["config"]
    _validate_rule_config(existing["rule_type"], cfg)

    merged = {
        "id": rule_id,
        "name": body.name if body.name is not None else existing["name"],
        "enabled": body.enabled if body.enabled is not None else existing["enabled"],
        "severity": body.severity if body.severity is not None else existing["severity"],
        "scope_type": scope_type,
        "scope_value": scope_value,
        "config": json.dumps(cfg),
    }
    row = (
        await db.execute(
            text(
                """
                UPDATE rules
                SET name = :name, enabled = :enabled, severity = :severity,
                    scope_type = :scope_type, scope_value = :scope_value, config = CAST(:config AS jsonb)
                WHERE id = :id
                RETURNING *
                """
            ),
            merged,
        )
    ).mappings().one()
    await db.commit()
    return dict(row)


@router.delete("/{rule_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_rule(rule_id: int, db: AsyncSession = Depends(get_db)) -> None:
    res = await db.execute(
        text("UPDATE rules SET deleted_at = now(), enabled = false WHERE id = :id AND deleted_at IS NULL"),
        {"id": rule_id},
    )
    if res.rowcount == 0:
        raise HTTPException(status_code=404, detail="Rule not found")
    await db.commit()
