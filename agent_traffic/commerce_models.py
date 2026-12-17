"""Commerce safety schemas: no payment credentials, customer identifiers or raw carts."""
from datetime import datetime,timezone
from typing import Annotated,Literal
from uuid import UUID
from pydantic import BaseModel,ConfigDict,Field,field_validator,model_validator

MinorUnits=Annotated[int,Field(strict=True,ge=1,le=10**11)]
Currency=Annotated[str,Field(pattern=r"^[A-Z]{3}$")]
Digest=Annotated[str,Field(pattern=r"^[a-f0-9]{64}$")]

class StrictModel(BaseModel):
    model_config=ConfigDict(extra="forbid")

class CommercePolicy(StrictModel):
    currency:Currency
    max_order_minor:MinorUnits
    allowed_categories:Annotated[list[Literal["goods","services","digital"]],Field(min_length=1,max_length=3)]
    @field_validator("allowed_categories")
    @classmethod
    def unique_categories(cls,v):
        if len(v)!=len(set(v)):raise ValueError("duplicate categories")
        return sorted(v)

class Assessment(StrictModel):
    assessment_id:UUID
    observed_at:datetime
    expires_at:datetime
    quote_digest:Digest
    amount_minor:MinorUnits
    currency:Currency
    category:Literal["goods","services","digital","unknown"]
    purchase_kind:Literal["one_time","recurring","regulated","unknown"]
    agent_identity:Literal["verified","unverified","unknown"]
    merchant_identity:Literal["verified","unverified","unknown"]
    customer_consent:Literal["verified","absent","withdrawn","unknown"]
    exact_quote_approval:Literal["verified","absent","withdrawn","unknown"]
    intent_match:Literal["matched","mismatch","unknown"]
    content_review:Literal["clear","flagged","unknown"]
    @field_validator("observed_at","expires_at")
    @classmethod
    def aware(cls,v):
        if v.utcoffset() is None:raise ValueError("timezone required")
        return v.astimezone(timezone.utc)
    @model_validator(mode="after")
    def validity(self):
        seconds=(self.expires_at-self.observed_at).total_seconds()
        if not 0<seconds<=900:raise ValueError("validity must be within 15 minutes")
        return self

class CommerceReview(StrictModel):
    assessment_digest:Digest
    decision:Literal["approve","reject"]

class Outcome(StrictModel):
    observation_id:UUID
    observed_at:datetime
    kind:Literal["payment_completed","payment_declined","payment_error","refunded","cancelled"]
    @field_validator("observed_at")
    @classmethod
    def aware(cls,v):
        if v.utcoffset() is None:raise ValueError("timezone required")
        return v.astimezone(timezone.utc)
