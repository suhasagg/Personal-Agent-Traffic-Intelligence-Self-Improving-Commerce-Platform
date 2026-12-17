"""Seed a local instance with synthetic data, then inspect and review a proposal."""
import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen
from uuid import uuid4

parser = argparse.ArgumentParser()
parser.add_argument("--stream-wait",action="store_true",help="Allow projection worker time to consume")
args=parser.parse_args()
base=os.getenv("ATI_DEMO_URL","http://127.0.0.1:8080").rstrip("/")
if urlsplit(base).hostname not in {"127.0.0.1","localhost","::1"}:
    raise SystemExit("Demo only accepts local URLs")

def call(method,path,role,data=None):
    request=Request(base+path,method=method,
                    data=json.dumps(data).encode() if data is not None else None,
                    headers={"Authorization":"Bearer "+os.environ["ATI_"+role.upper()+"_TOKEN"],
                             "Content-Type":"application/json"})
    with urlopen(request,timeout=15) as result:
        return json.load(result)

now=datetime.now(timezone.utc)
events=[]
for i in range(30):
    journey=str(uuid4())
    for j,(route,stage,status) in enumerate([("product_detail","detail",200),
                                               ("checkout","checkout",503 if i<15 else 200)]):
        events.append(dict(event_id=str(uuid4()),journey_id=journey,
            occurred_at=(now-timedelta(seconds=20-j)).isoformat(),
            route=route,actor="personal_agent",evidence="declared",intent="purchase",
            stage=stage,status=status,latency_ms=125,consent="permitted"))
print("Ingest:",call("POST","/v1/events","ingest",{"events":events}))
params=urlencode({"start":(now-timedelta(minutes=5)).isoformat(),"end":now.isoformat()})
for route in ("/v1/analytics","/v1/graph"):
    print(route,json.dumps(call("GET",route+"?"+params,"analyst"),indent=2))
proposal=call("POST","/v1/proposals?"+params,"analyst")["proposal"]
print("Proposal:",json.dumps(proposal,indent=2))
if proposal and proposal["state"]=="proposed":
    print("Explicit synthetic demo review:",call("POST","/v1/proposals/"+proposal["proposal_id"]+"/review","reviewer",{"decision":"approve"}))
if args.stream_wait:
    import time
    time.sleep(15)
