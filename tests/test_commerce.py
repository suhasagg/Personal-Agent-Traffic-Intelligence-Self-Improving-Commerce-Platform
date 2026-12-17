import hashlib,tempfile,unittest
from datetime import datetime,timedelta,timezone
from pathlib import Path
from uuid import uuid4
from fastapi.testclient import TestClient
from pydantic import ValidationError
from agent_traffic.api import create_app
from agent_traffic.config import Principal,Settings
from agent_traffic.db import Database
from agent_traffic.models import Window
from agent_traffic.ingest import Conflict
from agent_traffic.commerce_models import Assessment,CommercePolicy,CommerceReview,Outcome
from agent_traffic.commerce import assess,review_assessment,record_outcome,safety_report
from agent_traffic.cli import purge_commerce

class CommerceTests(unittest.TestCase):
    def setUp(self):
        folder=tempfile.TemporaryDirectory();self.addCleanup(folder.cleanup)
        self.url="sqlite:///"+str(Path(folder.name)/"commerce.db")
        self.db=Database(self.url);self.db.migrate()
        self.now=datetime.now(timezone.utc)
        self.ing=Principal("a","store","collector","ingest")
        self.rev=Principal("a","store","reviewer","reviewer")
        self.read=Principal("a","store","analyst","analyst")
        self.other=Principal("b","store","other","analyst")
        self.policy=CommercePolicy(currency="INR",max_order_minor=100000,allowed_categories=["goods"])
        self.window=Window(start=self.now-timedelta(hours=1),end=self.now+timedelta(minutes=1))
    def body(self,**kw):
        return Assessment(**dict(dict(assessment_id=uuid4(),observed_at=self.now,expires_at=self.now+timedelta(minutes=5),
            quote_digest="a"*64,amount_minor=50000,currency="INR",category="goods",purchase_kind="one_time",
            agent_identity="verified",merchant_identity="verified",customer_consent="verified",
            exact_quote_approval="verified",intent_match="matched",content_review="clear"),**kw))
    def approve(self,a,now=None):
        return review_assessment(self.db,self.rev,a["assessment_id"],CommerceReview(assessment_digest=a["assessment_digest"],decision="approve"),self.policy,now or self.now)
    def test_policy_denies_each_failed_check(self):
        for change,key in [({"agent_identity":"unknown"},"agent_verified"),
             ({"merchant_identity":"unverified"},"merchant_verified"),({"customer_consent":"withdrawn"},"customer_consent"),
             ({"exact_quote_approval":"absent"},"exact_quote_approved"),({"intent_match":"mismatch"},"intent_matched"),
             ({"content_review":"flagged"},"content_review_clear"),({"amount_minor":100001},"order_budget"),
             ({"currency":"USD"},"currency_allowed"),({"category":"digital"},"category_allowed"),
             ({"purchase_kind":"recurring"},"one_time_purchase")]:
            value=assess(self.db,self.ing,self.body(**change),self.policy,self.now)
            self.assertEqual(value["state"],"blocked");self.assertFalse(value["checks"][key])
            self.assertFalse(value["payment_authorized"])
    def test_idempotent_and_conflicting_request(self):
        body=self.body();first=assess(self.db,self.ing,body,self.policy,self.now)
        replay=assess(self.db,self.ing,body,self.policy,self.now)
        self.assertTrue(replay["duplicate"]);self.assertEqual(first["assessment_digest"],replay["assessment_digest"])
        with self.assertRaises(Conflict):assess(self.db,self.ing,body.model_copy(update={"amount_minor":70000}),self.policy,self.now)
        with self.db.transaction() as tx:self.assertEqual(tx.one("SELECT COUNT(*) n FROM commerce_audit")["n"],1)
    def test_independent_review_and_no_payment(self):
        a=assess(self.db,self.ing,self.body(),self.policy,self.now)
        review=CommerceReview(assessment_digest=a["assessment_digest"],decision="approve")
        with self.assertRaises(Conflict):review_assessment(self.db,Principal("a","store","collector","reviewer"),a["assessment_id"],review,self.policy,self.now)
        wrong=CommerceReview(assessment_digest="b"*64,decision="approve")
        with self.assertRaises(Conflict):review_assessment(self.db,self.rev,a["assessment_id"],wrong,self.policy,self.now)
        reviewed=self.approve(a)
        self.assertEqual(reviewed["state"],"reviewed")
        self.assertFalse(reviewed["payment_authorized"]);self.assertFalse(reviewed["payment_executed"])
        with self.assertRaises(Conflict):self.approve(a)
    def test_expiry_and_policy_change(self):
        a=assess(self.db,self.ing,self.body(),self.policy,self.now)
        self.assertEqual(self.approve(a,self.now+timedelta(minutes=6))["state"],"expired")
        b=assess(self.db,self.ing,self.body(),self.policy,self.now)
        rev=CommerceReview(assessment_digest=b["assessment_digest"],decision="approve")
        changed=CommercePolicy(currency="INR",max_order_minor=60000,allowed_categories=["goods"])
        self.assertEqual(review_assessment(self.db,self.rev,b["assessment_id"],rev,changed,self.now)["state"],"policy_changed")
    def test_outcome_lifecycle(self):
        a=assess(self.db,self.ing,self.body(),self.policy,self.now)
        body=Outcome(observation_id=uuid4(),observed_at=self.now,kind="payment_completed")
        with self.assertRaises(Conflict):record_outcome(self.db,self.ing,a["assessment_id"],body,self.now)
        self.approve(a)
        self.assertFalse(record_outcome(self.db,self.ing,a["assessment_id"],body,self.now)["payment_executed"])
        self.assertTrue(record_outcome(self.db,self.ing,a["assessment_id"],body,self.now)["duplicate"])
        with self.assertRaises(Conflict):record_outcome(self.db,self.ing,a["assessment_id"],body.model_copy(update={"observation_id":uuid4(),"kind":"payment_error"}),self.now)
        follow=Outcome(observation_id=uuid4(),observed_at=self.now,kind="refunded")
        self.assertTrue(record_outcome(self.db,self.ing,a["assessment_id"],follow,self.now)["recorded"])
    def test_scope_cohort_and_retention(self):
        for _ in range(6):assess(self.db,self.ing,self.body(),self.policy,self.now)
        self.assertEqual(safety_report(self.db,self.other,self.window)["status"],"insufficient_cohort")
        result=safety_report(self.db,self.read,self.window)
        self.assertEqual(result["assessment_count"],6);self.assertGreaterEqual(len(result["reports"]),20)
        self.assertEqual(purge_commerce(self.db,30,self.now+timedelta(days=31))["assessments"],6)
        self.assertEqual(safety_report(self.db,self.read,self.window)["status"],"insufficient_cohort")
    def test_sparse_outcomes_and_validation(self):
        for i in range(6):assess(self.db,self.ing,self.body(**({"customer_consent":"withdrawn"} if i==0 else {})),self.policy,self.now)
        r={x["id"]:x for x in safety_report(self.db,self.read,self.window)["reports"]}
        self.assertIsNone(r["blocked"]["count"]);self.assertIsNone(r["customer_consent"]["count"])
        with self.assertRaises(ValidationError):self.body(card_number="123")
    def test_http_roles_and_configuration(self):
        tokens={k:hashlib.sha256(k.encode()).hexdigest() for k in ("ingest","reviewer","analyst","other")}
        scopes={tokens["ingest"]:self.ing,tokens["reviewer"]:self.rev,tokens["analyst"]:self.read,tokens["other"]:self.other}
        settings=Settings(self.url,scopes,commerce_policies={("a","store"):self.policy})
        def auth(k):return {"Authorization":"Bearer "+k}
        with TestClient(create_app(settings)) as client:
            body=self.body().model_dump(mode="json")
            self.assertEqual(client.post("/v1/commerce/assessments",json=body,headers=auth("analyst")).status_code,403)
            response=client.post("/v1/commerce/assessments",json=body,headers=auth("ingest"));self.assertEqual(response.status_code,202)
            record=response.json();detail="/v1/commerce/assessments/"+record["assessment_id"];path=detail+"/review"
            self.assertEqual(client.get(detail,headers=auth("reviewer")).json()["state"],"pending_review")
            self.assertEqual(client.get(detail,headers=auth("analyst")).status_code,403)
            self.assertEqual(client.post(path,json={"assessment_digest":record["assessment_digest"],"decision":"approve"},headers=auth("reviewer")).json()["state"],"reviewed")
            params={"start":self.window.start.isoformat(),"end":self.window.end.isoformat()}
            self.assertEqual(client.get("/v1/commerce/reports",params=params,headers=auth("other")).status_code,403)
            self.assertEqual(client.get("/v1/commerce/reports",params=params,headers=auth("analyst")).status_code,200)
if __name__=="__main__":unittest.main()
