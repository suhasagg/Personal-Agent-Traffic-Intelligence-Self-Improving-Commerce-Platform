import argparse
import os
from datetime import date, datetime, timedelta, timezone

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

def purge_commerce(db, days, now=None):
    if not 1<=days<=30:
        raise ValueError("Retention must be between 1 and 30 days")
    cutoff=stamp((now or datetime.now(timezone.utc))-timedelta(days=days))
    with db.transaction(write=True) as tx:
        # Lock old assessment rows first; writers serialize outcomes/reviews on
        # the same row in PostgreSQL. SQLite uses a writer transaction.
        if tx.pg:
            tx.execute("SELECT assessment_id FROM commerce_assessments WHERE created_at<? FOR UPDATE",(cutoff,))
        # A complete assessment lifecycle is removed together.
        outcomes=tx.execute("DELETE FROM commerce_outcomes WHERE EXISTS (SELECT 1 FROM commerce_assessments a WHERE a.tenant=commerce_outcomes.tenant AND a.site=commerce_outcomes.site AND a.assessment_id=commerce_outcomes.assessment_id AND a.created_at<?)",(cutoff,)).rowcount
        audit=tx.execute("DELETE FROM commerce_audit WHERE EXISTS (SELECT 1 FROM commerce_assessments a WHERE a.tenant=commerce_audit.tenant AND a.site=commerce_audit.site AND a.assessment_id=commerce_audit.assessment_id AND a.created_at<?)",(cutoff,)).rowcount
        assessments=tx.execute("DELETE FROM commerce_assessments WHERE created_at<?",(cutoff,)).rowcount
        snapshots=tx.execute("DELETE FROM commerce_report_outbox WHERE report_day<?",(cutoff[:10],)).rowcount
        return {"assessments":assessments,"outcomes":outcomes,"audit":audit,"snapshots":snapshots}

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command",choices=["migrate","relay","consumer","purge","purge-commerce","export-commerce","relay-commerce","consumer-commerce"])
    parser.add_argument("--days",type=int,default=30)
    parser.add_argument("--day",type=date.fromisoformat)
    args = parser.parse_args()
    if args.command in {"relay-commerce","consumer-commerce"}:
        from .commerce_stream import relay_commerce,consume_commerce
        (relay_commerce if args.command=="relay-commerce" else consume_commerce)()
        return
    if args.command in {"relay","consumer"}:
        from .stream import relay, consume
        (relay if args.command=="relay" else consume)()
        return
    db = Database(os.environ["ATI_DATABASE_URL"])
    db.migrate()
    if args.command=="purge":
        print(purge(db,args.days))
    elif args.command=="export-commerce":
        from .commerce_stream import enqueue_day
        from .config import Settings
        if args.day is None:parser.error("export-commerce requires --day")
        settings=Settings.load()
        print({"queued":sum(enqueue_day(db,tenant,site,args.day) for tenant,site in settings.commerce_policies)})
    elif args.command=="purge-commerce":
        print(purge_commerce(db,args.days))

if __name__ == "__main__":
    main()
