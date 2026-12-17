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

Rail=Literal["ap2","visa"]
MerchantID=Annotated[str,Field(pattern=r"^[a-zA-Z0-9_-]{1,64}$")]

class MerchantNode(StrictModel):
    merchant_id:MerchantID
    categories:Annotated[list[Literal["goods","services","digital"]],Field(min_length=1,max_length=3)]
    rails:Annotated[list[Rail],Field(min_length=1,max_length=2)]
    active:bool=True

class ProviderEvidence(StrictModel):
    """Normalized gateway evidence, NOT the wire format of AP2 or Visa."""
    rail:Rail
    merchant_id:MerchantID
    expires_at:datetime
    verification_digest:Digest
    signature:Digest
    @field_validator("expires_at")
    @classmethod
    def aware(cls,v):
        if v.utcoffset() is None:raise ValueError("timezone required")
        return v.astimezone(timezone.utc)

class CommercePolicy(StrictModel):
    currency:Currency
    max_order_minor:MinorUnits
    allowed_categories:Annotated[list[Literal["goods","services","digital"]],Field(min_length=1,max_length=3)]
    required_rail:Rail|None=None
    merchants:Annotated[list[MerchantNode],Field(max_length=1000)]=Field(default_factory=list)
    opa_revision:Annotated[str,Field(pattern=r"^[a-zA-Z0-9_.-]{1,64}$")]|None=None
    @model_validator(mode="after")
    def registry(self):
        if len({m.merchant_id for m in self.merchants})!=len(self.merchants):
            raise ValueError("duplicate merchant")
        if bool(self.required_rail)!=bool(self.merchants):
            raise ValueError("required rail and merchant registry must be configured together")
        return self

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
    provider_evidence:ProviderEvidence|None=None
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
