from datetime import datetime, timezone
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field, field_validator


class EventIn(BaseModel):
    event_id: UUID
    device_id: str = Field(min_length=1, max_length=128)
    seq: int = Field(ge=0)
    occurred_at: datetime
    type: str = Field(min_length=1, max_length=128)
    payload: dict[str, Any]

    @field_validator("occurred_at")
    @classmethod
    def ensure_utc_aware(cls, v: datetime) -> datetime:
        return v.replace(tzinfo=timezone.utc) if v.tzinfo is None else v


class EventIngestResult(BaseModel):
    index: int
    event_id: str | None = None
    status: Literal["accepted", "duplicate", "rejected"]
    reason: str | None = None


class IngestResponse(BaseModel):
    accepted: int
    duplicate: int
    rejected: int
    results: list[EventIngestResult]


class DeviceCreate(BaseModel):
    id: str = Field(min_length=1, max_length=128)
    name: str = Field(min_length=1, max_length=256)
    location: str = Field(min_length=1, max_length=128)
    api_key: str | None = Field(default=None, min_length=8, max_length=256)


class DeviceOut(BaseModel):
    id: str
    name: str
    location: str
    status: Literal["online", "stale", "offline"]
    last_seen_at: datetime | None
    last_seq: int
    created_at: datetime
