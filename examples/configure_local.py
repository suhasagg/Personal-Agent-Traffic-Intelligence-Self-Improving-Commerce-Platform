"""Print shell exports for a local-only demo. Do not share the output."""
import json
import secrets
import shlex

tokens = {role:secrets.token_urlsafe(32) for role in ("ingest","analyst","reviewer")}
mapping = {token:{"tenant":"demo","site":"store","name":role,"role":role}
           for role,token in tokens.items()}
for role, token in tokens.items():
    print("export ATI_"+role.upper()+"_TOKEN="+shlex.quote(token))
print("export ATI_KEYS_JSON="+shlex.quote(json.dumps(mapping)))
print("export ATI_DATABASE_URL="+shlex.quote("sqlite:///ati.db"))
print("export ATI_WORKFLOW=builtin")
