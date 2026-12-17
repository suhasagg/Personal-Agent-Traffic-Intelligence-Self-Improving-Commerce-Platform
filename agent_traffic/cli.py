import argparse
import os
from datetime import datetime, timedelta, timezone

from .db import Database
from .models import stamp

def purge(db, days, now=None):
    if not 1 <= days <= 30:
        raise ValueError("Retention must be between 1 and 30 days")
    cutoff = stamp((now or datetime.now(timezone.utc))-timedelta(days=days))
    with db.transaction(write=True) as tx:
        # Undelivered outbox payloads are deleted at expiration too.
        # Retention takes precedence over delivery; monitor backlog.
        outbox = tx.execute("DELETE FROM outbox WHERE created_at<? OR EXISTS(SELECT 1 FROM events e WHERE e.tenant=outbox.tenant AND e.site=outbox.site AND e.event_id=outbox.event_id AND e.occurred_at<?)",(cutoff,cutoff)).rowcount
        events = tx.execute("DELETE FROM events WHERE occurred_at<?",(cutoff,)).rowcount
        return {"events":events,"outbox":outbox}

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command",choices=["migrate","relay","consumer","purge"])
    parser.add_argument("--days",type=int,default=30)
    args = parser.parse_args()
    if args.command in {"relay","consumer"}:
        from .stream import relay, consume
        (relay if args.command=="relay" else consume)()
        return
    db = Database(os.environ["ATI_DATABASE_URL"])
    db.migrate()
    if args.command=="purge":
        print(purge(db,args.days))

if __name__ == "__main__":
    main()
