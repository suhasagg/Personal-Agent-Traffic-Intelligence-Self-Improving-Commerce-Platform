"""Bounded commerce evidence adapters; no mandate creation, payment credentials or execution."""
import hashlib
import hmac
import json
from datetime import timedelta
from typing import TypedDict
from urllib.request import Request, build_opener, HTTPRedirectHandler
from urllib.parse import urlsplit

def canonical(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=True).encode()

def evidence_message(principal,body):
    """Domain-separated, exact quote/scope binding for an approved verification gateway."""
    proof=body.provider_evidence
    return canonical({"domain":"ati-commerce-provider-evidence-v1","tenant":principal.tenant,
        "site":principal.site,"assessment_id":str(body.assessment_id),"quote_digest":body.quote_digest,
        "amount_minor":body.amount_minor,"currency":body.currency,"category":body.category,
        "assessment":body.model_dump(mode="json",exclude={"provider_evidence"}),
        "rail":proof.rail,"merchant_id":proof.merchant_id,
        "expires_at":proof.expires_at.isoformat(),"verification_digest":proof.verification_digest})

class ProviderAdapter:
    """Accept only authenticated normalized results from independent gateway."""
    def __init__(self,rail):
        self.rail=rail
    def verify(self,p,body,policy,keys,now):
        e=body.provider_evidence
        key=keys.get((p.tenant,p.site,self.rail))
        if not e or e.rail!=self.rail or not key or not now<e.expires_at<=now+timedelta(minutes=15):
            return False
        if e.expires_at<body.expires_at:
            return False
        expected=hmac.new(key,evidence_message(p,body),hashlib.sha256).hexdigest()
        return hmac.compare_digest(expected,e.signature)

class AP2EvidenceAdapter(ProviderAdapter):
    """Gateway must validate relevant closed Checkout and Payment Mandates externally."""
    def __init__(self):
        super().__init__("ap2")

class VisaEvidenceAdapter(ProviderAdapter):
    """Gateway must validate VIC purchase instruction and agent evidence through approved access."""
    def __init__(self):
        super().__init__("visa")

def knowledge_context(merchant_id,category,rail,policy):
    """Retrieve scoped graph edges and render a grounded decision explanation."""
    nodes={m.merchant_id:m for m in policy.merchants}
    node=nodes.get(merchant_id)
    if not node:return {"approved":False,"facts":[],"explanation":"No approved merchant node in this site registry."}
    facts=[["merchant","active",node.active],
           ["merchant","category_allowed",category in node.categories],
           ["merchant","rail_allowed",rail in node.rails],
           ["site_policy","category_allowed",category in policy.allowed_categories],
           ["site_policy","rail_allowed",rail==policy.required_rail]]
    approved=all(f[2] for f in facts)
    failures=[f"{subject}.{relation}" for subject,relation,ok in facts if not ok]
    return {"approved":approved,"facts":facts,
            "explanation":"Approved merchant and policy edges match." if approved else "Missing or denied edges: "+", ".join(failures),
            "currency":policy.currency,"max_order_minor":policy.max_order_minor}

def merchant_context(body,policy):
    e=body.provider_evidence
    if e is None:return {"approved":False,"facts":[]}
    return knowledge_context(e.merchant_id,body.category,e.rail,policy)

class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        return None

class OPAClient:
    def __init__(self,base_url):
        u=urlsplit(base_url)
        if u.scheme not in {"http","https"} or not u.hostname or u.username or u.password or u.path not in {"","/"} or u.query or u.fragment:
            raise ValueError("invalid configured OPA origin")
        self.url=base_url.rstrip("/")+"/v1/data/ati/commerce/decision"
        self.opener=build_opener(NoRedirect())
    def allows(self,checks,revision):
        try:
            request=Request(self.url,data=canonical({"input":{"checks":checks,"revision":revision}}),
                            headers={"Content-Type":"application/json"},method="POST")
            with self.opener.open(request,timeout=2) as response:
                if response.status!=200:return False
                data=response.read(16385)
            if len(data)>16384:return False
            result=json.loads(data).get("result")
            return isinstance(result,dict) and result.get("allow") is True and result.get("revision")==revision
        except (OSError,ValueError,AttributeError):
            return False

class EvalState(TypedDict):
    flags:dict[str,bool]

class CommerceEngine:
    """Deterministic specialist nodes; LangGraph is optional orchestration, not an LLM."""
    def __init__(self,keys=None,opa=None,workflow="builtin"):
        self.keys=keys or {}
        self.opa=opa
        self.workflow=workflow

    def evaluate(self,p,body,policy,now,initial):
        def provider(state):
            flags=dict(state["flags"])
            if policy.required_rail:
                adapter={"ap2":AP2EvidenceAdapter,"visa":VisaEvidenceAdapter}[policy.required_rail]()
                flags["provider_evidence_verified"]=adapter.verify(p,body,policy,self.keys,now)
            elif body.provider_evidence:
                # Do not accept evidence submitted against an unconfigured rail.
                flags["provider_evidence_verified"]=False
            return {"flags":flags}
        def knowledge(state):
            flags=dict(state["flags"])
            if policy.merchants:
                flags["merchant_registry_approved"]=merchant_context(body,policy)["approved"]
            return {"flags":flags}
        def enforce(state):
            flags=dict(state["flags"])
            if policy.opa_revision:
                flags["opa_policy_allowed"]=bool(self.opa and self.opa.allows(flags,policy.opa_revision))
            return {"flags":flags}
        nodes=[("provider",provider),("knowledge",knowledge),("policy",enforce)]
        state={"flags":initial}
        if self.workflow=="langgraph":
            from langgraph.graph import StateGraph,START,END
            graph=StateGraph(EvalState)
            for name,fn in nodes:graph.add_node(name,fn)
            graph.add_edge(START,"provider")
            graph.add_edge("provider","knowledge")
            graph.add_edge("knowledge","policy")
            graph.add_edge("policy",END)
            state=graph.compile().invoke(state)
        else:
            for _,fn in nodes:state=fn(state)
        return state["flags"]

    def review_allowed(self,flags,policy):
        if not policy.opa_revision:return True
        data={k:v for k,v in flags.items() if k!="opa_policy_allowed"}
        return bool(self.opa and self.opa.allows(data,policy.opa_revision))
