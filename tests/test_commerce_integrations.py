import hashlib,hmac,unittest,tempfile,json,importlib.util
from datetime import datetime,timezone,timedelta
from pathlib import Path
from uuid import uuid4
from unittest.mock import Mock
from fastapi.testclient import TestClient
from agent_traffic.commerce_models import Assessment,CommercePolicy,ProviderEvidence,CommerceReview
from agent_traffic.commerce_integrations import CommerceEngine,evidence_message,merchant_context,OPAClient
from agent_traffic.commerce import assess,review_assessment,checks
from agent_traffic.config import Principal,Settings
from agent_traffic.db import Database
from agent_traffic.api import create_app
from agent_traffic.commerce_stream import enqueue_day,flush_commerce_once,decode_snapshot,Snapshot
from agent_traffic.telemetry import CommerceMetrics

class Integrations(unittest.TestCase):
    def setUp(self):
        d=tempfile.TemporaryDirectory();self.addCleanup(d.cleanup)
        self.db=Database("sqlite:///"+str(Path(d.name)/"db"));self.db.migrate()
        self.p=Principal("tenant","store","collector","ingest")
        self.r=Principal("tenant","store","reviewer","reviewer")
        self.now=datetime.now(timezone.utc)
        self.key=b"k"*32
    def body(self,now=None):
        now=now or self.now
        return Assessment(assessment_id=uuid4(),observed_at=now,expires_at=now+timedelta(minutes=4),quote_digest="a"*64,
            amount_minor=5000,currency="INR",category="goods",purchase_kind="one_time",agent_identity="verified",
            merchant_identity="verified",customer_consent="verified",exact_quote_approval="verified",intent_match="matched",content_review="clear")
    def policy(self,rail=None,opa=None):
        return CommercePolicy(currency="INR",max_order_minor=10000,allowed_categories=["goods"],required_rail=rail,opa_revision=opa,
            merchants=[{"merchant_id":"store1","categories":["goods"],"rails":[rail]}] if rail else [])
    def signed(self,rail):
        b=self.body()
        e=ProviderEvidence(rail=rail,merchant_id="store1",expires_at=b.expires_at,verification_digest="b"*64,signature="0"*64)
        b=b.model_copy(update={"provider_evidence":e})
        sign=hmac.new(self.key,evidence_message(self.p,b),hashlib.sha256).hexdigest()
        return b.model_copy(update={"provider_evidence":e.model_copy(update={"signature":sign})})
    def engine(self,rail,opa=None,workflow="builtin"):
        return CommerceEngine({("tenant","store",rail):self.key},opa,workflow)
    def test_rails_bind_evidence_and_never_execute(self):
        for rail in ("ap2","visa"):
            b=self.signed(rail);p=self.policy(rail);eng=self.engine(rail)
            result=assess(self.db,self.p,b,p,self.now,eng)
            self.assertEqual(result["state"],"pending_review")
            self.assertTrue(result["checks"]["provider_evidence_verified"])
            self.assertFalse(result["payment_authorized"])
            rev=review_assessment(self.db,self.r,result["assessment_id"],CommerceReview(assessment_digest=result["assessment_digest"],decision="approve"),p,self.now,eng)
            self.assertFalse(rev["payment_executed"])
            bad=b.model_copy(update={"assessment_id":uuid4(),"amount_minor":6000})
            self.assertEqual(assess(self.db,self.p,bad,p,self.now,eng)["state"],"blocked")
    def test_missing_wrong_scope_signature_and_wrong_rail(self):
        b=self.signed("ap2")
        for state,policy,engine,p in [
            (self.body(),self.policy("ap2"),self.engine("ap2"),self.p),
            (b,self.policy("ap2"),CommerceEngine(),self.p),
            (b,self.policy("visa"),self.engine("visa"),self.p),
            (b,self.policy("ap2"),self.engine("ap2"),Principal("other","store","collector","ingest"))]:
            # Fresh database IDs for each attempted assessment.
            flags=engine.evaluate(p,state,policy,self.now,checks(state,policy,self.now))
            self.assertFalse(flags["provider_evidence_verified"])
    def test_registry_and_opa_fail_closed(self):
        b=self.signed("ap2");p=self.policy("ap2","commerce-v1")
        self.assertTrue(merchant_context(b,p)["approved"])
        missing=p.model_copy(update={"merchants":[p.merchants[0].model_copy(update={"active":False})]})
        self.assertFalse(merchant_context(b,missing)["approved"])
        self.assertEqual(assess(self.db,self.p,b,p,self.now,self.engine("ap2"))["state"],"blocked")
        b=self.signed("ap2")
        opa=Mock();opa.allows.return_value=True
        engine=self.engine("ap2",opa)
        result=assess(self.db,self.p,b,p,self.now,engine)
        self.assertEqual(result["state"],"pending_review")
        opa.allows.return_value=False
        rev=review_assessment(self.db,self.r,result["assessment_id"],CommerceReview(assessment_digest=result["assessment_digest"],decision="approve"),p,self.now,engine)
        self.assertEqual(rev["state"],"policy_changed")
    def test_opa_client_response_contract(self):
        opa=OPAClient("http://localhost:8181")
        response=Mock();response.status=200;response.__enter__=Mock(return_value=response);response.__exit__=Mock(return_value=False)
        opa.opener.open=Mock(return_value=response)
        for value,expected in [({"result":{"allow":True,"revision":"commerce-v1"}},True),
                    ({"result":{"allow":True,"revision":"old"}},False),({"result":True},False),({},False)]:
            response.read.return_value=json.dumps(value).encode()
            self.assertEqual(opa.allows({"test":True},"commerce-v1"),expected)
        opa.opener.open.side_effect=OSError("unavailable")
        self.assertFalse(opa.allows({},"commerce-v1"))
    @unittest.skipUnless(importlib.util.find_spec("langgraph"),"LangGraph optional")
    def test_langgraph_parity(self):
        b=self.signed("visa");p=self.policy("visa");flags=checks(b,p,self.now)
        self.assertEqual(self.engine("visa",workflow="langgraph").evaluate(self.p,b,p,self.now,flags),self.engine("visa").evaluate(self.p,b,p,self.now,flags))
    def test_api_requires_verified_payment_evidence(self):
        b=self.signed("ap2");principal=self.p
        settings=Settings(self.db.url,{hashlib.sha256(b"token").hexdigest():principal},
            commerce_policies={("tenant","store"):self.policy("ap2")},
            provider_keys={("tenant","store","ap2"):self.key})
        with TestClient(create_app(settings)) as client:
            r=client.post("/v1/commerce/assessments",json=b.model_dump(mode="json"),headers={"Authorization":"Bearer token"})
            self.assertEqual(r.status_code,202);self.assertEqual(r.json()["state"],"pending_review")
    def test_aggregate_outbox_dedup_and_privacy(self):
        ago=self.now-timedelta(days=3)
        for i in range(6):assess(self.db,self.p,self.body(ago),self.policy(),ago)
        self.assertTrue(enqueue_day(self.db,"tenant","store",ago.date(),self.now))
        self.assertFalse(enqueue_day(self.db,"tenant","store",ago.date(),self.now))
        self.assertFalse(enqueue_day(self.db,"other","store",ago.date(),self.now))
        with self.assertRaises(RuntimeError):flush_commerce_once(self.db,Mock(side_effect=RuntimeError("delivery")))
        send=Mock();self.assertTrue(flush_commerce_once(self.db,send));self.assertFalse(flush_commerce_once(self.db,send))
        payload=send.call_args.args[1]
        self.assertNotIn("assessment_id",payload);self.assertNotIn("quote_digest",payload)
        rows=decode_snapshot(payload);self.assertEqual(len(rows),25)
        self.assertEqual(rows[0][-2:],[6,6])
        invalid=json.loads(payload);invalid["reports"][0]["count"]=1
        with self.assertRaises(ValueError):decode_snapshot(json.dumps(invalid))
    def test_disabled_metrics(self):
        m=CommerceMetrics(False);self.assertEqual(m.run("assessment",lambda:{"state":"blocked"}),{"state":"blocked"});m.shutdown()

if __name__=="__main__":unittest.main()
