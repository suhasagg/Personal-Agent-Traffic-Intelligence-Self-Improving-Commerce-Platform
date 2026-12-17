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

    provider_keys: dict[tuple[str,str,str], bytes] = field(default_factory=dict, repr=False)
    opa_url: str | None = None
    otel: bool = False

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
        provider_keys={}
        for scope,key in json.loads(os.getenv("ATI_PROVIDER_KEYS_JSON","{}")).items():
            parts=scope.split("/")
            if len(parts)!=3 or parts[2] not in {"ap2","visa"} or tuple(parts[:2]) not in policies:
                raise ValueError("invalid provider key scope")
            if not isinstance(key,str) or not re.fullmatch(r"[0-9a-fA-F]{64}",key):
                raise ValueError("provider key must be 32 bytes in hex")
            material=bytes.fromhex(key)
            if material in provider_keys.values():raise ValueError("provider keys must be unique by scope and rail")
            provider_keys[tuple(parts)]=material
        return cls(os.environ["ATI_DATABASE_URL"], keys,
                   os.getenv("ATI_STREAM", "false").lower() == "true", workflow, policies, provider_keys, os.getenv("ATI_OPA_URL"),
                   os.getenv("ATI_OTEL","false").lower()=="true")
