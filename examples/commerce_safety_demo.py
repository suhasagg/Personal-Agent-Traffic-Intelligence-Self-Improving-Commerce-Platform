"""Synthetic local commerce safety demonstration. Zero external connections or payments."""
from datetime import datetime,timedelta,timezone
from pathlib import Path
from uuid import uuid4
import json,tempfile
from agent_traffic.commerce import assess,review_assessment,record_outcome,safety_report
from agent_traffic.commerce_models import Assessment,CommercePolicy,CommerceReview,Outcome
from agent_traffic.config import Principal
from agent_traffic.db import Database
from agent_traffic.models import Window

def run_demo():
    now=datetime.now(timezone.utc)
    policy=CommercePolicy(currency="INR",max_order_minor=100000,allowed_categories=["goods"])
    collector=Principal("demo","store","collector","ingest")
    reviewer=Principal("demo","store","reviewer","reviewer")
    analyst=Principal("demo","store","analyst","analyst")
    with tempfile.TemporaryDirectory() as folder:
        db=Database("sqlite:///"+str(Path(folder)/"safety.db"));db.migrate()
        for i in range(40):
            request=Assessment(assessment_id=uuid4(),observed_at=now,expires_at=now+timedelta(minutes=5),
                quote_digest="a"*64,amount_minor=120000 if i<5 else 50000,
                currency="INR",category="goods",purchase_kind="one_time",
                agent_identity="unknown" if 5<=i<10 else "verified",merchant_identity="verified",
                customer_consent="withdrawn" if 10<=i<15 else "verified",exact_quote_approval="verified",
                intent_match="matched",content_review="clear")
            result=assess(db,collector,request,policy,now)
            if result["state"]=="pending_review":
                result=review_assessment(db,reviewer,result["assessment_id"],CommerceReview(
                    assessment_digest=result["assessment_digest"],decision="approve"),policy,now)
                observation=Outcome(observation_id=uuid4(),observed_at=now,
                                    kind="payment_declined" if i<20 else "payment_completed")
                record_outcome(db,collector,result["assessment_id"],observation,now)
        return safety_report(db,analyst,Window(start=now-timedelta(minutes=1),end=now+timedelta(minutes=1)),now)

if __name__=="__main__":
    print(json.dumps(run_demo(),indent=2))
