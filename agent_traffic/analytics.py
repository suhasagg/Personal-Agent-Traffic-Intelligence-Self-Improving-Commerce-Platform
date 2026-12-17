"""Scoped, bounded telemetry aggregation and journey-graph retrieval."""
from collections import Counter, defaultdict
from datetime import timedelta

MAX_GRAPH_EVENTS = 25000
MIN_SUPPORT = 5


def query_args(scope, window):
    from .models import stamp
    if not timedelta(0) < window.end - window.start <= timedelta(days=7):
        raise ValueError("Window must be positive and at most seven days")
    return scope.tenant, scope.site, stamp(window.start), stamp(window.end)


WHERE = "tenant=? AND site=? AND occurred_at>=? AND occurred_at<?"


def overview(db, scope, window):
    args = query_args(scope, window)
    with db.transaction() as tx:
        groups = tx.rows(f"""SELECT actor,evidence,COUNT(*) AS requests,
          SUM(CASE WHEN status>=400 THEN 1 ELSE 0 END) AS errors,
          AVG(latency_ms) AS avg_latency_ms, COUNT(DISTINCT journey_id) AS journeys
          FROM events WHERE {WHERE} GROUP BY actor,evidence ORDER BY actor,evidence""", args)
        funnel = tx.rows(f"""SELECT stage,COUNT(DISTINCT journey_id) AS journeys
          FROM events WHERE {WHERE} AND actor='personal_agent' GROUP BY stage ORDER BY stage""", args)
        intents = tx.rows(f"""SELECT intent, COUNT(*) AS requests FROM events WHERE {WHERE}
          AND actor='personal_agent' GROUP BY intent ORDER BY intent""", args)
    return {"traffic": groups, "agent_funnel": funnel, "agent_intents": intents,
            "funnel_note": "Distinct journeys per stage in window; counts are not ordered conversion."}


def journey_evidence(db, scope, window):
    args = query_args(scope, window)
    with db.transaction() as tx:
        rows = tx.rows(f"""SELECT journey_id,event_id,occurred_at,route,stage,status
          FROM events WHERE {WHERE} AND actor='personal_agent'
          ORDER BY journey_id,occurred_at,event_id LIMIT ?""", (*args, MAX_GRAPH_EVENTS + 1))
    if len(rows) > MAX_GRAPH_EVENTS:
        raise ValueError("Too many events for a graph; reduce the window")
    by_journey = defaultdict(list)
    for row in rows:
        by_journey[row["journey_id"]].append(row)
    edges, routes, errors, error_journeys, support = Counter(), Counter(), Counter(), defaultdict(set), defaultdict(set)
    edge_support = defaultdict(set)
    for journey, visits in by_journey.items():
        for i, visit in enumerate(visits):
            route = visit["route"]
            routes[route] += 1
            support[route].add(journey)
            if visit["status"] >= 400:
                errors[route] += 1
                error_journeys[route].add(journey)
            if i:
                edge = (visits[i-1]["route"], route)
                edges[edge] += 1
                edge_support[edge].add(journey)
    # Return aggregate topology only; no journey IDs or individual paths.
    nodes = [{"route": route, "requests": count, "errors": errors[route],
              "journeys": len(support[route]), "error_journeys": len(error_journeys[route])}
             for route, count in routes.items() if len(support[route]) >= MIN_SUPPORT]
    nodes.sort(key=lambda n: (-n["errors"], n["route"]))
    allowed = {n["route"] for n in nodes[:500]}
    links = [{"source": a, "target": b, "transitions": count}
             for (a, b), count in edges.most_common() if a in allowed and b in allowed and len(edge_support[(a,b)]) >= MIN_SUPPORT]
    return {"nodes": nodes[:500], "edges": links[:1000], "events_analyzed": len(rows),
            "journeys_analyzed": len(by_journey),
            "truncated": len(nodes) > 500 or len(links) > 1000}


def retrieve(graph, route):
    """Graph retrieval: evidence neighborhood for a known route, not raw page text."""
    neighbors = [e for e in graph["edges"] if route in (e["source"], e["target"])][:20]
    return {"node": next((n for n in graph["nodes"] if n["route"] == route), None),
            "neighbors": neighbors}
