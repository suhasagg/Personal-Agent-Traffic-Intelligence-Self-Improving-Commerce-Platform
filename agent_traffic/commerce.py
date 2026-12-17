"""First-party safety assessment and review. There is NO payment execution path."""
import hashlib,json
from collections import Counter
from datetime import datetime,timezone,timedelta
from uuid import uuid4
from .models import stamp
from .ingest import Conflict
from .commerce_models import CommercePolicy,Assessment,CommerceReview,Outcome
from .commerce_integrations import CommerceEngine

def digest(obj):
    return hashlib.sha256(json.dumps(obj,sort_keys=True,separators=(",",":")).encode()).hexdigest()

def policy_digest(policy):
    return digest(policy.model_dump(mode="json",exclude_defaults=True))

def checks(body:Assessment,policy:CommercePolicy,now:datetime)->dict[str,bool]:
    # Identity and approval evidence are asserted by the authorized site collector,
    # not independently authenticated by this analytics service.
    return {
        "fresh_evidence":now-timedelta(minutes=5)<=body.observed_at<=now+timedelta(seconds=30) and now<body.expires_at,
        "agent_verified":body.agent_identity=="verified",
        "merchant_verified":body.merchant_identity=="verified",
        "customer_consent":body.customer_consent=="verified",
        "exact_quote_approved":body.exact_quote_approval=="verified",
        "intent_matched":body.intent_match=="matched",
        "content_review_clear":body.content_review=="clear",
        "currency_allowed":body.currency==policy.currency,
        "order_budget":body.currency==policy.currency and body.amount_minor<=policy.max_order_minor,
        "category_allowed":body.category in policy.allowed_categories,
        "one_time_purchase":body.purchase_kind=="one_time",
    }

def audit(tx,p,id,action,now):
    tx.execute("INSERT INTO commerce_audit VALUES (?,?,?,?,?,?,?)",
               (p.tenant,p.site,str(uuid4()),id,p.name,action,stamp(now)))

def public(row,now):
    effective=row["state"]
    if effective=="pending_review" and now>=datetime.fromisoformat(row["expires_at"]):
        effective="expired"
    return {"assessment_id":row["assessment_id"],"assessment_digest":row["request_digest"],
            "state":effective,"checks":json.loads(row["checks_json"]),
            "expires_at":row["expires_at"],"reviewed_at":row["reviewed_at"],
            "payment_authorized":False,"payment_executed":False}

def get_row(tx,p,id,lock=False):
    return tx.one("SELECT * FROM commerce_assessments WHERE tenant=? AND site=? AND assessment_id=?"+
                  (" FOR UPDATE" if lock and tx.pg else ""), (p.tenant,p.site,id))

def assess(db,p,body,policy,now=None,engine=None):
    now=now or datetime.now(timezone.utc);aid=str(body.assessment_id)
    req=digest(body.model_dump(mode="json",exclude_none=True));pd=policy_digest(policy)
    flags=(engine or CommerceEngine()).evaluate(p,body,policy,now,checks(body,policy,now))
    state="pending_review" if all(flags.values()) else "blocked"
    with db.transaction(write=True) as tx:
        inserted=tx.execute(
            "INSERT INTO commerce_assessments(tenant,site,assessment_id,created_at,created_by,expires_at,request_digest,policy_digest,state,checks_json) VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT (tenant,site,assessment_id) DO NOTHING",
            (p.tenant,p.site,aid,stamp(now),p.name,stamp(body.expires_at),req,pd,state,json.dumps(flags,sort_keys=True))).rowcount
        row=get_row(tx,p,aid,True)
        if row["request_digest"]!=req:raise Conflict("Assessment ID already used for different evidence")
        if inserted:audit(tx,p,aid,"assessment_"+state,now)
        return {**public(row,now),"duplicate":not bool(inserted)}

def inspect_assessment(db,p,aid,policy,now=None):
    now=now or datetime.now(timezone.utc)
    with db.transaction() as tx:
        row=get_row(tx,p,aid)
        if row is None:raise ValueError("Assessment not found in this scope")
        return {**public(row,now),"policy_current":row["policy_digest"]==policy_digest(policy)}

def review_assessment(db,p,aid,body:CommerceReview,policy,now=None,engine=None):
    now=now or datetime.now(timezone.utc)
    with db.transaction(write=True) as tx:
        row=get_row(tx,p,aid,True)
        if row is None:raise ValueError("Assessment not found in this scope")
        if row["created_by"]==p.name:raise Conflict("Independent reviewer required")
        if row["request_digest"]!=body.assessment_digest:raise Conflict("Assessment evidence changed")
        if row["state"]!="pending_review":raise Conflict("Assessment is not pending")
        if now>=datetime.fromisoformat(row["expires_at"]):state="expired"
        elif row["policy_digest"]!=policy_digest(policy):state="policy_changed"
        elif body.decision=="approve" and not (engine or CommerceEngine()).review_allowed(json.loads(row["checks_json"]),policy):
            state="policy_changed"
        else:state="reviewed" if body.decision=="approve" else "rejected"
        tx.execute("UPDATE commerce_assessments SET state=?,reviewer=?,reviewed_at=? WHERE tenant=? AND site=? AND assessment_id=?",
                   (state,p.name,stamp(now),p.tenant,p.site,aid))
        audit(tx,p,aid,"review_"+state,now)
        return public(get_row(tx,p,aid),now)

def record_outcome(db,p,aid,body:Outcome,now=None):
    """Record site-reported outcomes; never submit or retry a transaction."""
    now=now or datetime.now(timezone.utc)
    if body.observed_at>now+timedelta(seconds=30) or body.observed_at<now-timedelta(days=30):
        raise ValueError("Outcome observation out of allowed window")
    oid=str(body.observation_id);dg=digest({"assessment_id":aid,"body":body.model_dump(mode="json")})
    phase="payment" if body.kind.startswith("payment_") else "post_purchase"
    with db.transaction(write=True) as tx:
        row=get_row(tx,p,aid,True)
        if row is None:raise ValueError("Assessment not found in this scope")
        old=tx.one("SELECT digest FROM commerce_outcomes WHERE tenant=? AND site=? AND observation_id=?",(p.tenant,p.site,oid))
        if old:
            if old["digest"]!=dg:raise Conflict("Observation ID already used")
            return {"recorded":True,"duplicate":True,"payment_executed":False}
        if row["state"]!="reviewed":raise Conflict("Assessment not independently reviewed")
        if body.observed_at<datetime.fromisoformat(row["reviewed_at"]):raise ValueError("Outcome predates review")
        if phase=="post_purchase":
            first=tx.one("SELECT kind,occurred_at FROM commerce_outcomes WHERE tenant=? AND site=? AND assessment_id=? AND phase=?",(p.tenant,p.site,aid,"payment"))
            if not first or first["kind"]!="payment_completed" or body.observed_at<datetime.fromisoformat(first["occurred_at"]):
                raise Conflict("Post-purchase event requires an earlier completed observation")
        inserted=tx.execute("INSERT INTO commerce_outcomes VALUES (?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING",
                            (p.tenant,p.site,oid,aid,phase,body.kind,stamp(body.observed_at),dg)).rowcount
        if not inserted:raise Conflict("An observation for this outcome phase already exists")
        audit(tx,p,aid,"observed_"+body.kind,now)
        return {"recorded":True,"duplicate":False,"payment_executed":False}

def safety_report(db,p,w,now=None):
    """Coarse scoped counts; suppress small assessment populations and outcome cells."""
    now=now or datetime.now(timezone.utc)
    if not timedelta(0)<w.end-w.start<=timedelta(days=90):raise ValueError("window must cover up to 90 days")
    args=(p.tenant,p.site,stamp(w.start),stamp(w.end))
    with db.transaction() as tx:
        rows=tx.rows("SELECT assessment_id,state,checks_json,expires_at,reviewed_at FROM commerce_assessments WHERE tenant=? AND site=? AND created_at>=? AND created_at<? ORDER BY created_at LIMIT 25001",args)
        if len(rows)>25000:raise ValueError("report window contains too many assessments")
        outcomes=tx.rows("SELECT o.kind,COUNT(*) n FROM commerce_outcomes o JOIN commerce_assessments a ON o.tenant=a.tenant AND o.site=a.site AND o.assessment_id=a.assessment_id WHERE a.tenant=? AND a.site=? AND a.created_at>=? AND a.created_at<? GROUP BY o.kind",args)
        audit_n=tx.one("SELECT COUNT(DISTINCT a.assessment_id) n FROM commerce_assessments a JOIN commerce_audit l ON a.tenant=l.tenant AND a.site=l.site AND a.assessment_id=l.assessment_id WHERE a.tenant=? AND a.site=? AND a.created_at>=? AND a.created_at<?",args)["n"]
    total=len(rows)
    if total<5:return {"status":"insufficient_cohort","assessment_count":None,"reports":[]}
    states=Counter();passed=Counter();evaluated=Counter()
    for row in rows:
        state=row["state"]
        if state=="pending_review" and now>=datetime.fromisoformat(row["expires_at"]):state="expired"
        states[state]+=1
        for name,ok in json.loads(row["checks_json"]).items():
            passed[name]+=bool(ok);evaluated[name]+=1
    observed={r["kind"]:r["n"] for r in outcomes}
    # Suppress low counts and complementary low counts to limit sparse disclosure.
    def protected(n,den):
        return n if (n==0 or n>=5) and (den-n==0 or den-n>=5) else None
    def rate(n,den):
        return round(n/den*100,2) if den and protected(n,den) is not None else None
    def item(id,title,n,den=total):
        return {"id":id,"title":title,"count":protected(n,den) if den>=5 else None,"denominator":den if den>=5 else None,
                "rate_pct":rate(n,den) if den>=5 else None}
    reports=[item("assessments","Assessments",total)]
    for name,title in [("agent_verified","Agent verification"),("merchant_verified","Merchant verification"),
                       ("customer_consent","Customer consent"),("exact_quote_approved","Exact quote approval"),
                       ("intent_matched","Intent alignment"),("content_review_clear","Content review clear"),
                       ("currency_allowed","Currency compliance"),("order_budget","Per-order budget compliance"),
                       ("category_allowed","Category compliance"),("one_time_purchase","One-time purchase scope"),
                       ("fresh_evidence","Evidence freshness")]:
        reports.append(item(name,title,passed[name]))
    for name,title in [("provider_evidence_verified","Provider evidence verification"),("merchant_registry_approved","Approved merchant knowledge"),("opa_policy_allowed","OPA policy compliance")]:
        if evaluated[name]:
            reports.append(item(name,title,passed[name],evaluated[name]))
    for key in ("blocked","pending_review","reviewed","rejected","expired","policy_changed"):
        reports.append(item(key,key.replace("_"," ").capitalize(),states[key]))
    payment_n=sum(observed.get(k,0) for k in ("payment_completed","payment_declined","payment_error"))
    reports.append(item("outcome_coverage","Reported payment outcome coverage",payment_n))
    for key in ("payment_completed","payment_declined","payment_error","refunded","cancelled"):
        den=payment_n if key.startswith("payment_") else observed.get("payment_completed",0)
        reports.append(item(key,key.replace("_"," ").capitalize(),observed.get(key,0),den))
    reports.append(item("audit_coverage","Assessment audit coverage",audit_n))
    # Recommendations use already published, coarse report values only. No policy
    # edits, source changes or new operational permissions are performed.
    by_id={r["id"]:r for r in reports}
    findings=[]
    for key,threshold,title in [("customer_consent",95,"Review consent collection quality"),
                               ("exact_quote_approved",95,"Review quote approval evidence"),
                               ("agent_verified",95,"Review identity evidence quality"),
                               ("order_budget",95,"Review budget clarification"),
                               ("reviewed",70,"Review the human approval process")]:
        rate_value=by_id[key]["rate_pct"]
        if rate_value is not None and rate_value<threshold:
            findings.append({"report_id":key,"observed_pct":rate_value,"reference_pct":threshold,
                             "recommendation":title,"status":"operator_review_required"})
    return {"status":"ok","assessment_count":total,"reports":reports,"findings":findings,
            "as_of":stamp(now),"attribution":"assessment creation window; outcome observations as of query time"}
