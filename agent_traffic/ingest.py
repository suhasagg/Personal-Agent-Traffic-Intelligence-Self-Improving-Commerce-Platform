import hashlib
import json
from datetime import datetime, timedelta, timezone

from .models import stamp


class InvalidEvent(ValueError):
    pass


class Conflict(ValueError):
    pass


def ingest(db, scope, events, stream=False, now=None):
    now = now or datetime.now(timezone.utc)
    for event in events:
        if not now - timedelta(days=30) <= event.occurred_at <= now + timedelta(minutes=5):
            raise InvalidEvent("Event timestamp is outside the accepted range")
        if (event.experiment_id is None) != (event.variant is None):
            raise InvalidEvent("Experiment ID and variant must be supplied together")
        if event.evidence == "referrer" and event.actor.value != "ai_referral":
            raise InvalidEvent("Referrer evidence identifies referral traffic only")
        if event.evidence == "unknown" and event.actor.value != "unknown":
            raise InvalidEvent("Unknown evidence must have unknown actor")
    inserted = duplicates = 0
    with db.transaction(write=True) as tx:
        for event in events:
            e = event.model_dump(mode="json")
            e["occurred_at"] = stamp(event.occurred_at)
            payload = json.dumps(e, sort_keys=True, separators=(",", ":"))
            digest = hashlib.sha256(payload.encode()).hexdigest()
            event_id = str(event.event_id)
            args = (scope.tenant, scope.site, event_id, str(event.journey_id),
                    e["occurred_at"], e["actor"], e["evidence"], e["route"],
                    e["stage"], e["intent"], e["status"], e["latency_ms"],
                    e["experiment_id"], e["variant"], digest)
            row = tx.execute("""INSERT INTO events(tenant,site,event_id,journey_id,
              occurred_at,actor,evidence,route,stage,intent,status,latency_ms,
              experiment_id,variant,digest) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
              ON CONFLICT(tenant,site,event_id) DO NOTHING""", args)
            if row.rowcount == 0:
                existing = tx.one("SELECT digest FROM events WHERE tenant=? AND site=? AND event_id=?",
                                  args[:3])
                if not existing or existing["digest"] != digest:
                    raise Conflict("Event ID already exists with a different payload")
                duplicates += 1
                continue
            inserted += 1
            if stream:
                envelope = dict(e, tenant=scope.tenant, site=scope.site, schema_version=1)
                tx.execute("INSERT INTO outbox(tenant,site,event_id,payload,created_at) VALUES(?,?,?,?,?)",
                           (*args[:3], json.dumps(envelope, sort_keys=True), stamp(now)))
    return {"accepted": inserted, "duplicates": duplicates}
