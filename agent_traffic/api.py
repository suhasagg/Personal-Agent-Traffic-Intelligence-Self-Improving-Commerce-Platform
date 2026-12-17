"""HTTP API. Run with uvicorn agent_traffic.api:create_app --factory."""
import hashlib
import hmac
from datetime import datetime, timezone
from typing import Literal
from contextlib import asynccontextmanager
from uuid import UUID

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from pydantic import ValidationError
from starlette.concurrency import run_in_threadpool

from .analytics import overview, journey_evidence
from .config import Settings
from .db import Database
from .ingest import ingest, Conflict, InvalidEvent
from .improvement import build_workflow, create_proposal, get_proposals, review, evaluate
from .models import Batch, Review, Window
from .commerce_models import Assessment, CommerceReview, Outcome, MerchantID, Rail
from .commerce import assess, inspect_assessment, review_assessment, record_outcome, safety_report
from .commerce_integrations import CommerceEngine,OPAClient,knowledge_context
from .telemetry import CommerceMetrics

MAX_BODY = 256 * 1024

def create_app(settings=None):
    settings = settings or Settings.load()
    db = Database(settings.database_url)
    engine = CommerceEngine(settings.provider_keys,OPAClient(settings.opa_url) if settings.opa_url else None,settings.workflow)
    metrics = CommerceMetrics(settings.otel)

    @asynccontextmanager
    async def lifespan(app):
        await run_in_threadpool(db.migrate)
        if settings.workflow == "langgraph":
            await run_in_threadpool(build_workflow, "langgraph")
        try:
            yield
        finally:
            await run_in_threadpool(metrics.shutdown)

    app = FastAPI(title="Personal Agent Traffic Intelligence", version="0.3.0", lifespan=lifespan)

    bearer = HTTPBearer(auto_error=False)

    def principal(authorization: HTTPAuthorizationCredentials | None = Depends(bearer)):
        if not authorization or len(authorization.credentials) > 1024:
            raise HTTPException(401, "Bearer credential required", headers={"WWW-Authenticate":"Bearer"})
        digest = hashlib.sha256(authorization.credentials.encode()).hexdigest()
        found = None
        for key, scope in settings.keys.items():
            if hmac.compare_digest(key, digest):
                found = scope
        if not found:
            raise HTTPException(401, "Invalid credential", headers={"WWW-Authenticate":"Bearer"})
        return found

    def scoped(*roles):
        def check(p=Depends(principal)):
            if p.role not in roles:
                raise HTTPException(403, "Role is not permitted")
            return p
        return check

    async def payload(request, model):
        body = bytearray()
        async for chunk in request.stream():
            if len(body) + len(chunk) > MAX_BODY:
                raise HTTPException(413,"Request exceeds maximum size")
            body.extend(chunk)
        try:
            return model.model_validate_json(body)
        except ValidationError:
            # Do not echo potentially sensitive request input.
            raise HTTPException(422,"Payload violates schema") from None

    def window(start: datetime, end: datetime):
        try:
            return Window(start=start,end=end)
        except ValidationError:
            raise HTTPException(422,"Timezone-aware window required") from None

    def guarded(fn, *args):
        try:
            return fn(*args)
        except Conflict as exc:
            raise HTTPException(409,str(exc)) from None
        except (InvalidEvent,ValueError) as exc:
            raise HTTPException(422,str(exc)) from None

    @app.get("/health/live")
    def live():
        return {"status":"ok"}

    @app.get("/health/ready")
    def ready():
        try:
            with db.transaction() as tx:
                tx.one("SELECT event_id FROM events LIMIT 1")
        except Exception:
            raise HTTPException(503,"Store unavailable") from None
        return {"status":"ready"}

    @app.post("/v1/events", status_code=202, openapi_extra={"requestBody":{"required":True,"content":{"application/json":{"schema":{"type":"object","required":["events"],"properties":{"events":{"type":"array","minItems":1,"maxItems":200,"items":{"type":"object"}}}}}}}})
    async def events(request: Request,p=Depends(scoped("ingest"))):
        batch = await payload(request,Batch)
        return await run_in_threadpool(guarded,ingest,db,p,batch.events,settings.stream)

    @app.get("/v1/analytics")
    def analytics(w=Depends(window),p=Depends(scoped("analyst","reviewer"))):
        return guarded(overview,db,p,w)

    @app.get("/v1/graph")
    def graph(w=Depends(window),p=Depends(scoped("analyst","reviewer"))):
        return guarded(journey_evidence,db,p,w)

    @app.get("/v1/proposals")
    def proposals(p=Depends(scoped("analyst","reviewer"))):
        return get_proposals(db,p)

    @app.post("/v1/proposals")
    def propose(w=Depends(window),p=Depends(scoped("analyst"))):
        return {"proposal":guarded(create_proposal,db,p,w,settings.workflow)}

    @app.post("/v1/proposals/{proposal_id}/review", openapi_extra={"requestBody":{"required":True,"content":{"application/json":{"schema":Review.model_json_schema()}}}})
    async def review_proposal(proposal_id: UUID,request: Request,p=Depends(scoped("reviewer"))):
        body = await payload(request,Review)
        return await run_in_threadpool(guarded,review,db,p,str(proposal_id),body.decision)

    @app.post("/v1/proposals/{proposal_id}/evaluate")
    def evaluate_proposal(proposal_id:UUID,w=Depends(window),p=Depends(scoped("reviewer"))):
        return guarded(evaluate,db,p,str(proposal_id),w)

    def commerce_policy(p):
        policy=settings.commerce_policies.get((p.tenant,p.site))
        if policy is None:
            raise HTTPException(403,"Commerce safety is not configured for this scope")
        return policy

    @app.post("/v1/commerce/assessments",status_code=202,openapi_extra={"requestBody":{"required":True,"content":{"application/json":{"schema":Assessment.model_json_schema()}}}})
    async def commerce_assess(request:Request,p=Depends(scoped("ingest"))):
        policy=commerce_policy(p)
        body=await payload(request,Assessment)
        return await run_in_threadpool(metrics.run,"assessment",guarded,assess,db,p,body,policy,None,engine)

    @app.get("/v1/commerce/assessments/{assessment_id}")
    def commerce_inspect(assessment_id:UUID,p=Depends(scoped("reviewer"))):
        return metrics.run("inspect",guarded,inspect_assessment,db,p,str(assessment_id),commerce_policy(p))

    @app.post("/v1/commerce/assessments/{assessment_id}/review",openapi_extra={"requestBody":{"required":True,"content":{"application/json":{"schema":CommerceReview.model_json_schema()}}}})
    async def commerce_review(assessment_id:UUID,request:Request,p=Depends(scoped("reviewer"))):
        policy=commerce_policy(p)
        body=await payload(request,CommerceReview)
        return await run_in_threadpool(metrics.run,"review",guarded,review_assessment,db,p,str(assessment_id),body,policy,None,engine)

    @app.post("/v1/commerce/assessments/{assessment_id}/outcomes",status_code=202,openapi_extra={"requestBody":{"required":True,"content":{"application/json":{"schema":Outcome.model_json_schema()}}}})
    async def commerce_outcome(assessment_id:UUID,request:Request,p=Depends(scoped("ingest"))):
        commerce_policy(p)
        body=await payload(request,Outcome)
        return await run_in_threadpool(metrics.run,"outcome",guarded,record_outcome,db,p,str(assessment_id),body)

    @app.get("/v1/commerce/knowledge/{merchant_id}")
    def commerce_knowledge(merchant_id:MerchantID,category:Literal["goods","services","digital"],rail:Rail,p=Depends(scoped("reviewer"))):
        return metrics.run("knowledge",knowledge_context,merchant_id,category,rail,commerce_policy(p))

    @app.get("/v1/commerce/reports")
    def commerce_reports(w=Depends(window),p=Depends(scoped("analyst","reviewer"))):
        commerce_policy(p)
        return metrics.run("report",guarded,safety_report,db,p,w)

    return app
