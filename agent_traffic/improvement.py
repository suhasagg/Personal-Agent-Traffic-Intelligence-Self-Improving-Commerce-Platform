"""Evidence -> candidate -> review -> observed experiment -> learning.
No generated code, remote browsing, or automatic website changes.
"""
from datetime import datetime, timezone
import json
import math
from typing import TypedDict, NotRequired
from uuid import uuid4

from .analytics import journey_evidence, retrieve, query_args, WHERE
from .models import stamp

MIN_EXPERIMENT_JOURNEYS = 100

class State(TypedDict):
    graph: dict
    prior: dict
    selected: NotRequired[dict | None]
    evidence: NotRequired[dict]
    recommendation: NotRequired[dict | None]


def prioritize(state: State):
    candidates = []
    for n in state["graph"]["nodes"]:
        # Avoid learning from tiny samples and reduce repeated ineffective suggestions.
        if n["requests"] >= 20 and n["error_journeys"] >= 5 and n["errors"] / n["requests"] >= .1:
            prior = state["prior"].get(n["route"])
            if prior == "supported":
                continue
            penalty = .5 if prior == "not_supported" else 1
            candidates.append((n["error_journeys"] * penalty, n["route"], n))
    return {"selected": sorted(candidates, key=lambda x: (-x[0], x[1]))[0][2] if candidates else None}


def retrieve_context(state: State):
    node = state.get("selected")
    return {"evidence": retrieve(state["graph"], node["route"]) if node else {}}


def propose(state: State):
    node = state.get("selected")
    if not node:
        return {"recommendation": None}
    return {"recommendation": {
        "route": node["route"],
        "action": "review_route_reliability",
        "title": "Review the reliability of this first-party route",
        "hypothesis": "Reducing route failures may improve completion of agent journeys.",
        "metric": "journey_completion_rate",
        "guardrail": "journey_error_rate",
        "minimum_journeys_per_variant": MIN_EXPERIMENT_JOURNEYS,
        "experiment": "Owner implements a reviewed fix and instruments randomized control/candidate cohorts.",
    }}


def validate(state: State):
    rec, node = state.get("recommendation"), state.get("selected")
    evidence = state.get("evidence", {})
    if not (rec and node and evidence.get("node") == node and rec["route"] == node["route"]
            and rec["action"] == "review_route_reliability"):
        return {"recommendation": None}
    return {"recommendation": rec}


def build_workflow(engine="builtin"):
    nodes = [prioritize, retrieve_context, propose, validate]
    if engine == "langgraph":
        from langgraph.graph import StateGraph, START, END
        builder = StateGraph(State)
        previous = START
        for fn in nodes:
            builder.add_node(fn.__name__, fn)
            builder.add_edge(previous, fn.__name__)
            previous = fn.__name__
        builder.add_edge(previous, END)
        graph = builder.compile()
        return graph.invoke
    def run(state):
        for fn in nodes:
            state = {**state, **fn(state)}
        return state
    return run


def audit(tx, scope, proposal_id, action, now):
    tx.execute("INSERT INTO audit VALUES(?,?,?,?,?,?,?)",
               (scope.tenant, scope.site, str(uuid4()), proposal_id, scope.name, action, now))


def get_proposals(db, scope):
    with db.transaction() as tx:
        rows = tx.rows("""SELECT * FROM proposals WHERE tenant=? AND site=?
           ORDER BY created_at DESC, proposal_id LIMIT 100""", (scope.tenant, scope.site))
    for row in rows:
        for field in ("evidence", "recommendation", "outcome"):
            if row[field]:
                row[field] = json.loads(row[field])
    return rows


def create_proposal(db, scope, window, engine="builtin"):
    history = get_proposals(db, scope)
    prior = {}
    for item in history:
        if item["state"] == "evaluated":
            prior.setdefault(item["recommendation"]["route"], item["outcome"]["decision"])
    graph = journey_evidence(db, scope, window)
    state = build_workflow(engine)({"graph": graph, "prior": prior})
    rec = state["recommendation"]
    if not rec:
        return None
    proposal_id = str(uuid4())
    now = stamp(datetime.now(timezone.utc))
    evidence = dict(state["evidence"], window={"start": stamp(window.start), "end": stamp(window.end)},
                    workflow_version="1", prior_decision=prior.get(rec["route"]))
    with db.transaction(write=True) as tx:
        if tx.pg:
            # Serialize candidate creation per site against concurrent duplicate requests.
            tx.execute("SELECT pg_advisory_xact_lock(hashtext(?),hashtext(?))",
                       (scope.tenant, scope.site))
        for row in tx.rows("""SELECT proposal_id,recommendation FROM proposals
           WHERE tenant=? AND site=? AND state IN ('proposed','approved')""", (scope.tenant, scope.site)):
            if json.loads(row["recommendation"])["route"] == rec["route"]:
                return {"proposal_id": row["proposal_id"], "state": "existing"}
        tx.execute("""INSERT INTO proposals(tenant,site,proposal_id,created_at,created_by,state,evidence,recommendation)
          VALUES(?,?,?,?,?,?,?,?)""", (scope.tenant,scope.site,proposal_id,now,scope.name,"proposed",
                                     json.dumps(evidence),json.dumps(rec)))
        audit(tx,scope,proposal_id,"proposed",now)
    return {"proposal_id": proposal_id, "state": "proposed", "evidence": evidence, "recommendation": rec}


def review(db, scope, proposal_id, decision):
    now = stamp(datetime.now(timezone.utc))
    state = "approved" if decision == "approve" else "rejected"
    with db.transaction(write=True) as tx:
        result = tx.execute("""UPDATE proposals SET state=?,review_by=?,approved_at=?
           WHERE tenant=? AND site=? AND proposal_id=? AND state='proposed' AND created_by<>?""",
                            (state, scope.name, now if state == "approved" else None,
                             scope.tenant,scope.site,proposal_id,scope.name))
        if result.rowcount != 1:
            raise ValueError("Not a reviewable proposal or independent reviewer required")
        audit(tx,scope,proposal_id,state,now)
    return {"proposal_id": proposal_id, "state": state}


def wilson(k, n):
    if not n:
        return 0., 1.
    z = 1.959963984540054
    p = k/n
    denom = 1 + z*z/n
    center = (p+z*z/(2*n))/denom
    delta = z*math.sqrt(p*(1-p)/n+z*z/(4*n*n))/denom
    return max(0.,center-delta), min(1.,center+delta)


def cohort_metrics(rows):
    cohorts = {}
    mixed = 0
    for row in rows:
        if row["variants"] != 1:
            mixed += 1
            continue
        cohort = cohorts.setdefault(row["variant"], {"journeys":0, "completed":0, "errors":0})
        cohort["journeys"] += 1
        cohort["completed"] += row["completed"]
        cohort["errors"] += row["errors"]
    return cohorts, mixed


def assess(cohorts, mixed):
    control = cohorts.get("control", {"journeys":0,"completed":0,"errors":0})
    candidate = cohorts.get("candidate", {"journeys":0,"completed":0,"errors":0})
    if mixed or min(control["journeys"], candidate["journeys"]) < MIN_EXPERIMENT_JOURNEYS:
        return {"decision":"insufficient", "reason":"Mixed assignment or insufficient cohort support",
                "cohorts": cohorts, "mixed_journeys":mixed}
    c, t = control, candidate
    c_lo,c_hi = wilson(c["completed"],c["journeys"])
    t_lo,t_hi = wilson(t["completed"],t["journeys"])
    ce_lo,ce_hi = wilson(c["errors"],c["journeys"])
    te_lo,te_hi = wilson(t["errors"],t["journeys"])
    # Conservative descriptive intervals; not proof of causality or randomization.
    lower = t_lo-c_hi
    upper_error = te_hi-ce_lo
    decision = "supported" if lower > 0 and upper_error <= .05 else "not_supported"
    return {"decision":decision,"cohorts":cohorts,"mixed_journeys":mixed,
            "completion_improvement_lower_bound":lower, "error_increase_upper_bound":upper_error,
            "note":"Descriptive conservative intervals; assignment and attribution must be verified independently."}


def evaluate(db, scope, proposal_id, window):
    args = query_args(scope, window)
    now = stamp(datetime.now(timezone.utc))
    with db.transaction(write=True) as tx:
        proposal = tx.one("""SELECT * FROM proposals WHERE tenant=? AND site=? AND proposal_id=?
          AND state='approved'""" + (" FOR UPDATE" if tx.pg else ""), (*args[:2], proposal_id))
        if not proposal:
            raise ValueError("An approved proposal is required")
        if args[2] < proposal["approved_at"] or args[3] > now:
            raise ValueError("Observation window must be after approval and end in the past")
        route = json.loads(proposal["recommendation"])["route"]
        rows = tx.rows(f"""SELECT journey_id,MIN(variant) AS variant,COUNT(DISTINCT variant) AS variants,
          MAX(CASE WHEN stage='complete' AND status<400 THEN 1 ELSE 0 END) AS completed,
          MAX(CASE WHEN status>=400 THEN 1 ELSE 0 END) AS errors
          FROM events WHERE {WHERE} AND actor='personal_agent' AND experiment_id=?
          GROUP BY journey_id HAVING MAX(CASE WHEN route=? THEN 1 ELSE 0 END)=1""",
                       (*args,proposal_id,route))
        cohorts,mixed = cohort_metrics(rows)
        outcome = assess(cohorts,mixed)
        outcome["window"] = {"start":args[2],"end":args[3]}
        if outcome["decision"] != "insufficient":
            tx.execute("""UPDATE proposals SET state='evaluated',outcome=?
               WHERE tenant=? AND site=? AND proposal_id=?""",
                        (json.dumps(outcome),*args[:2],proposal_id))
            audit(tx,scope,proposal_id,"evaluated",now)
        return outcome
