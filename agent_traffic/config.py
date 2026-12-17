"""Environment-only configuration; tokens belong in a secret manager."""
import hashlib
import json
import os
import re
from dataclasses import dataclass, field
from .commerce_models import CommercePolicy


@dataclass(frozen=True)
class Principal:
    tenant: str
    site: str
    name: str
    role: str


@dataclass(frozen=True)
class Settings:
    database_url: str
    keys: dict[str, Principal]
    stream: bool = False
    workflow: str = "builtin"
    commerce_policies: dict[tuple[str, str], CommercePolicy] = field(default_factory=dict)

    @classmethod
    def load(cls):
        raw = json.loads(os.environ["ATI_KEYS_JSON"])
        keys = {}
        if not isinstance(raw, dict) or not raw:
            raise ValueError("ATI_KEYS_JSON must contain at least one scoped credential")
        for token, entry in raw.items():
            if len(token) < 32:
                raise ValueError("Each token must be at least 32 characters")
            principal = Principal(**entry)
            if principal.role not in {"ingest", "analyst", "reviewer"}:
                raise ValueError("Invalid role")
            for label in (principal.tenant, principal.site, principal.name):
                if not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", label):
                    raise ValueError("Invalid scope or principal")
            keys[hashlib.sha256(token.encode()).hexdigest()] = principal
        workflow = os.getenv("ATI_WORKFLOW", "builtin")
        if workflow not in {"builtin", "langgraph"}:
            raise ValueError("Invalid workflow")
        policies={}
        raw_policies=json.loads(os.getenv("ATI_COMMERCE_POLICIES_JSON","{}"))
        if not isinstance(raw_policies,dict):raise ValueError("invalid commerce policy mapping")
        for key,value in raw_policies.items():
            parts=key.split("/")
            if len(parts)!=2 or not all(re.fullmatch(r"[a-zA-Z0-9_-]{1,64}",p) for p in parts):
                raise ValueError("invalid commerce policy scope")
            policies[tuple(parts)]=CommercePolicy.model_validate(value)
        return cls(os.environ["ATI_DATABASE_URL"], keys,
                   os.getenv("ATI_STREAM", "false").lower() == "true", workflow, policies)
