"""Strict schemas; do not send request bodies, raw URLs, IPs or user identifiers."""
from datetime import datetime, timezone
from enum import Enum
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

# Route keys must be stable, developer-defined labels (e.g. product_detail).
Label = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,63}$")]
Policy = Annotated[str, Field(pattern=r"^[a-z0-9][a-z0-9_-]{0,63}$")]


def stamp(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


class Actor(str, Enum):
    human = "human"
    ai_referral = "ai_referral"
    crawler = "crawler"
    personal_agent = "personal_agent"
    unknown = "unknown"


class Event(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event_id: UUID
    journey_id: UUID
    occurred_at: datetime
    route: Label
    actor: Actor
    evidence: Literal["publisher_verified", "declared", "referrer", "heuristic", "unknown"]
    intent: Literal["discover", "compare", "purchase", "support", "unknown"] = "unknown"
    stage: Literal["discover", "detail", "compare", "cart", "checkout", "complete", "support", "other"]
    status: Annotated[int, Field(strict=True, ge=100, le=599)]
    latency_ms: Annotated[int, Field(strict=True, ge=0, le=300000)]
    experiment_id: UUID | None = None
    variant: Literal["control", "candidate"] | None = None
    consent: Literal["permitted"]
    @field_validator("occurred_at")
    @classmethod
    def aware(cls, value: datetime) -> datetime:
        if value.utcoffset() is None:
            raise ValueError("UTC offset required")
        return value.astimezone(timezone.utc)


class Batch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    events: Annotated[list[Event], Field(min_length=1, max_length=200)]


class Review(BaseModel):
    model_config = ConfigDict(extra="forbid")
    decision: Literal["approve", "reject"]


class Window(BaseModel):
    start: datetime
    end: datetime
    @field_validator("start", "end")
    @classmethod
    def aware(cls, value: datetime) -> datetime:
        if value.utcoffset() is None:
            raise ValueError("UTC offset required")
        return value.astimezone(timezone.utc)
