import hashlib
import importlib.util
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

from fastapi.testclient import TestClient

from agent_traffic.analytics import journey_evidence, overview
from agent_traffic.api import create_app
from agent_traffic.cli import purge
from agent_traffic.config import Principal, Settings
from agent_traffic.db import Database
from agent_traffic.edge import classify
from agent_traffic.ingest import ingest, Conflict, InvalidEvent
from agent_traffic.improvement import assess, build_workflow, create_proposal, review, evaluate, get_proposals
from agent_traffic.models import Event, Window, Actor
from agent_traffic.stream import flush_once, decode_envelope


class PlatformTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.url = "sqlite:///" + str(Path(self.temp.name)/"test.db")
        self.db = Database(self.url)
        self.db.migrate()
        self.ingester = Principal("a","store","collector","ingest")
        self.analyst = Principal("a","store","analyst","analyst")
        self.reviewer = Principal("a","store","reviewer","reviewer")
        self.other = Principal("b","store","analyst","analyst")
        self.other_site = Principal("a","other","analyst","analyst")
        self.now = datetime.now(timezone.utc)
        self.window = Window(start=self.now-timedelta(hours=1),end=self.now+timedelta(minutes=1))

    def tearDown(self):
        self.temp.cleanup()

    def event(self, **changes):
        values = dict(event_id=uuid4(),journey_id=uuid4(),occurred_at=self.now,
                      route="checkout",actor="personal_agent",evidence="declared",
                      stage="checkout",status=503,latency_ms=120,intent="purchase",consent="permitted")
        return Event(**dict(values,**changes))

    def test_idempotency_and_scope(self):
        event=self.event()
        self.assertEqual(ingest(self.db,self.ingester,[event],True),{"accepted":1,"duplicates":0})
        self.assertEqual(ingest(self.db,self.ingester,[event],True),{"accepted":0,"duplicates":1})
        self.assertEqual(overview(self.db,self.other,self.window)["traffic"],[])
        self.assertEqual(overview(self.db,self.other_site,self.window)["traffic"],[])
        self.assertEqual(overview(self.db,self.analyst,self.window)["traffic"][0]["requests"],1)
        with self.db.transaction() as tx:
            self.assertEqual(tx.one("SELECT COUNT(*) AS n FROM outbox")["n"],1)

    def test_conflicting_duplicate_rolls_back_batch(self):
        event=self.event()
        ingest(self.db,self.ingester,[event],True)
        with self.assertRaises(Conflict):
            ingest(self.db,self.ingester,[self.event(),event.model_copy(update={"status":200})],True)
        self.assertEqual(overview(self.db,self.analyst,self.window)["traffic"][0]["requests"],1)

    def test_invalid_time_and_variant(self):
        for event in (self.event(occurred_at=self.now-timedelta(days=31)),
                      self.event(variant="control"), self.event(evidence="referrer")):
            with self.assertRaises(InvalidEvent):
                ingest(self.db,self.ingester,[event])

    def seed_graph(self):
        events=[]
        for i in range(24):
            j=uuid4()
            events += [self.event(route="product_detail",stage="detail",status=200,journey_id=j,
                                  occurred_at=self.now-timedelta(seconds=1)),
                       self.event(journey_id=j,status=503 if i<12 else 200)]
        ingest(self.db,self.ingester,events)

    def test_graph_and_funnel(self):
        self.seed_graph()
        graph=journey_evidence(self.db,self.analyst,self.window)
        self.assertEqual(graph["journeys_analyzed"],24)
        self.assertEqual(graph["nodes"][0]["route"],"checkout")
        self.assertEqual(graph["edges"][0]["transitions"],24)
        self.assertEqual(overview(self.db,self.analyst,self.window)["agent_funnel"][0]["journeys"],24)

    def test_small_support_hidden(self):
        ingest(self.db,self.ingester,[self.event() for _ in range(4)])
        self.assertEqual(journey_evidence(self.db,self.analyst,self.window)["nodes"],[])

    def test_transition_requires_distinct_journeys(self):
        j=uuid4()
        events=[self.event(journey_id=j,route="detail" if i%2 else "checkout",
                           occurred_at=self.now-timedelta(seconds=20-i)) for i in range(20)]
        events += [self.event(route=r) for r in ("detail","checkout") for _ in range(5)]
        ingest(self.db,self.ingester,events)
        self.assertEqual(journey_evidence(self.db,self.analyst,self.window)["edges"],[])

    def test_proposal_and_independent_review(self):
        self.seed_graph()
        p=create_proposal(self.db,self.analyst,self.window)
        self.assertEqual(p["state"],"proposed")
        self.assertEqual(create_proposal(self.db,self.analyst,self.window)["proposal_id"],p["proposal_id"])
        with self.assertRaises(ValueError):
            review(self.db,self.other,p["proposal_id"],"approve")
        with self.assertRaises(ValueError):
            review(self.db,self.analyst,p["proposal_id"],"approve")
        self.assertEqual(review(self.db,self.reviewer,p["proposal_id"],"approve")["state"],"approved")
        with self.assertRaises(ValueError):
            review(self.db,self.reviewer,p["proposal_id"],"approve")
        self.assertEqual(get_proposals(self.db,self.other),[])
        self.assertEqual(get_proposals(self.db,self.analyst)[0]["state"],"approved")

    def test_observation_requires_approval_and_valid_window(self):
        self.seed_graph()
        p=create_proposal(self.db,self.analyst,self.window)
        with self.assertRaises(ValueError):
            evaluate(self.db,self.reviewer,p["proposal_id"],self.window)
        review(self.db,self.reviewer,p["proposal_id"],"approve")
        with self.assertRaises(ValueError):
            evaluate(self.db,self.reviewer,p["proposal_id"],self.window)

    def test_evaluation_and_learning(self):
        self.seed_graph()
        p=create_proposal(self.db,self.analyst,self.window)
        pid=p["proposal_id"]
        review(self.db,self.reviewer,pid,"approve")
        base=datetime.now(timezone.utc)-timedelta(minutes=10)
        # Move synthetic approval earlier to construct a fully elapsed experiment.
        from agent_traffic.models import stamp
        with self.db.transaction(write=True) as tx:
            tx.execute("UPDATE proposals SET approved_at=? WHERE proposal_id=?",(stamp(base),pid))
        observed=Window(start=base,end=self.now+timedelta(microseconds=1))
        events=[]
        for variant in ("control","candidate"):
            for i in range(300):
                events.append(self.event(experiment_id=pid,variant=variant,
                    occurred_at=base+timedelta(minutes=1),
                    stage="complete" if variant=="candidate" or i<100 else "checkout",
                    status=200))
        for i in range(0,len(events),200):
            ingest(self.db,self.ingester,events[i:i+200])
        result=evaluate(self.db,self.reviewer,pid,observed)
        self.assertEqual(result["decision"],"supported")
        self.assertEqual(get_proposals(self.db,self.analyst)[0]["state"],"evaluated")
        self.assertIsNone(create_proposal(self.db,self.analyst,self.window))

    def test_insufficient_and_guardrail(self):
        self.assertEqual(assess({},0)["decision"],"insufficient")
        cohorts={"control":{"journeys":300,"completed":100,"errors":0},
                "candidate":{"journeys":300,"completed":300,"errors":150}}
        self.assertEqual(assess(cohorts,0)["decision"],"not_supported")
        self.assertEqual(assess(cohorts,1)["decision"],"insufficient")

    def test_outbox_retry(self):
        ingest(self.db,self.ingester,[self.event()],True)
        def fail(*a): raise RuntimeError("broker down")
        with self.assertRaises(RuntimeError):
            flush_once(self.db,fail)
        seen=[]
        self.assertTrue(flush_once(self.db,lambda k,p:seen.append(decode_envelope(p))))
        self.assertFalse(flush_once(self.db,lambda k,p:None))
        self.assertEqual(seen[0][0:2],["a","store"])

    def test_retention(self):
        ingest(self.db,self.ingester,[self.event(occurred_at=self.now-timedelta(days=2))],True)
        self.assertEqual(purge(self.db,1,self.now),{"events":1,"outbox":1})

    def test_classifier_distinguishes_referral(self):
        self.assertEqual(classify(referrer="https://chatgpt.com/"),(Actor.ai_referral,"referrer"))
        self.assertEqual(classify(user_agent="GPTBot"),(Actor.crawler,"heuristic"))
        self.assertEqual(classify(referrer="https://chatgpt.com.example.com/"),(Actor.unknown,"unknown"))

    def test_api_roles_and_no_payload_echo(self):
        token="a"*32
        read="b"*32
        keys={hashlib.sha256(k.encode()).hexdigest():v for k,v in
              [(token,self.ingester),(read,self.analyst)]}
        with TestClient(create_app(Settings(self.url,keys))) as client:
            self.assertEqual(client.get("/health/ready").status_code,200)
            self.assertEqual(client.post("/v1/events",json={}).status_code,401)
            self.assertEqual(client.post("/v1/events",json={},headers={"Authorization":"Bearer "+read}).status_code,403)
            headers={"Authorization":"Bearer "+token}
            self.assertEqual(client.post("/v1/events",json={"events":[self.event().model_dump(mode="json")]},
                                         headers=headers).status_code,202)
            bad=client.post("/v1/events",json={"private":"secret"},headers=headers)
            self.assertEqual(bad.status_code,422)
            self.assertNotIn("secret",bad.text)
            self.assertEqual(client.post("/v1/events",content=b"x"*300000,headers=headers).status_code,413)
            params={"start":self.window.start.isoformat(),"end":self.window.end.isoformat()}
            self.assertEqual(client.get("/v1/analytics",params=params,headers=headers).status_code,403)
            self.assertEqual(client.get("/v1/analytics",params=params,headers={"Authorization":"Bearer "+read}).status_code,200)

    @unittest.skipUnless(importlib.util.find_spec("langgraph"),"LangGraph optional dependency unavailable")
    def test_langgraph_matches_builtin(self):
        self.seed_graph()
        state={"graph":journey_evidence(self.db,self.analyst,self.window),"prior":{}}
        self.assertEqual(build_workflow("langgraph")(state),build_workflow("builtin")(state))

if __name__=="__main__":
    unittest.main()
