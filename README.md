# Personal Agent Traffic Intelligence & Self-Improving Commerce Platform

An original, first-party analytics and optimization platform for understanding how personal AI agents interact with a website or commerce application. It distinguishes AI-generated referrals, autonomous agents, crawlers and unknown traffic; reconstructs aggregate task journeys; identifies friction; and turns evidence into controlled improvement proposals.

The project is a production-oriented reference implementation, not a copy of Adobe or Google products. It includes a runnable API, transactional data model, optional streaming/warehouse integration, LangGraph orchestration, a deterministic local execution mode, experiment feedback, role-scoped authorization, tests, and deployment guidance. It analyzes telemetry provided by the site operator; it does not crawl third-party websites, fingerprint people, or automatically change a live site.

## 1. Problem statement

Traditional client-side analytics measures human visits well, but may miss agents that use APIs or fetch resources without executing a browser tag. An AI referral is also not the same thing as an agent executing a task.

Consider an authorized shopping assistant that reaches a product page, compares options and tries checkout. If the site's checkout returns an error, the website owner needs to know which route failed, how often, which stage it blocked, and whether an approved change actually improved task completion. This platform collects first-party server telemetry and builds a privacy-conscious decision loop around those questions.

### Main goals

- Measure first-party autonomous agent traffic without conflating it with human AI referrals.
- Support trustworthy evidence grades instead of pretending user-agent strings establish identity.
- Build an aggregate journey topology from ordered application events.
- Recommend a narrow, evidence-grounded improvement with a measurable hypothesis.
- Require independent human approval and observe a controlled experiment before recording learning.
- Support replay and retries without silently inflating analytics.
- Keep the core useful without an LLM/API key; optionally use LangGraph to orchestrate the same transparent agent nodes.

## 2. System architecture

```mermaid
flowchart TD
  A[First-party site / commerce server] --> B[Trusted collector: minimize and classify]
  B --> C[FastAPI ingestion / scoped auth]
  C --> D[(PostgreSQL events)]
  C --> E[(Transactional outbox)]
  E --> F[Outbox relay]
  F --> G[Kafka-compatible event topic]
  G --> H[Warehouse consumer]
  H --> I[(ClickHouse deduplicated projection)]
  D --> J[Traffic and funnel analytics]
  D --> K[Journey graph and evidence retrieval]
  K --> L[LangGraph improvement workflow]
  L --> M[(Proposal and audit state)]
  M --> N[Independent reviewer]
  N --> O[Owner-controlled experiment]
  O --> B
  D --> P[Experiment evaluator]
  P --> M
  M --> L
```

**Data plane:** collector -> ingestion -> source of truth -> optional asynchronous warehouse.

**Intelligence plane:** scoped aggregates -> graph retrieval -> prioritization -> evidence-grounded proposal.

**Control plane:** analyst creates an evidence-backed proposal -> separate reviewer approves/rejects -> site owner implements the approved experiment outside this platform -> evaluator measures observed cohorts -> historical results inform the next prioritization run.

SQLite is a local-development substitute for PostgreSQL. The warehouse is an optional projection, not the current API query backend.

## 3. End-to-end request example

1. A registered collector observes a permitted task interaction on the owner's application.
2. It assigns an ephemeral journey UUID and a stable event UUID. It emits stage, route label, actor, evidence grade, timestamp, result and latency. No full URL, prompt, customer profile or payment information enters this data model.
3. The ingest endpoint resolves the site's scope from its credential. It verifies the schema, timestamp bounds, event consistency and batch size.
4. In one database transaction it writes the event and, if streaming is enabled, its outbox envelope.
5. The API returns 202 on durable acceptance. An identical retry returns a duplicate count; a conflicting event ID rolls back the batch and returns 409.
6. The optional relay sends the outbox envelope to Kafka-compatible infrastructure. The warehouse worker inserts the event and acknowledges its offset only after success.
7. An analyst queries traffic, stage coverage, intent counts or a bounded aggregate journey graph.
8. The improvement workflow retrieves evidence around a repeated failure route and creates a reviewable hypothesis.
9. A separate reviewer approves or rejects it. Approval is not a software deployment. An operator can implement a controlled experiment with a separate release process.
10. The evaluator analyzes tagged control and candidate journeys. The outcome is saved and considered by the next prioritization run.

## 4. Repository layout and module responsibilities

| Path | Responsibilities |
|---|---|
| `agent_traffic/models.py` | Strict Pydantic event, batch, review and time-window contracts |
| `agent_traffic/config.py` | Scoped credentials, database and workflow settings |
| `agent_traffic/edge.py` | Optional first-party evidence classification adapter; no raw signal persistence |
| `agent_traffic/api.py` | HTTP endpoints, role enforcement, request-size checks, readiness and lifecycle |
| `agent_traffic/db.py` | Portable transactional SQL, migration, tables and indexes |
| `agent_traffic/ingest.py` | Canonical event validation, deduplication and transactional outbox |
| `agent_traffic/analytics.py` | Traffic segmentation, stage coverage, intent aggregates, graph reconstruction and neighborhood retrieval |
| `agent_traffic/improvement.py` | LangGraph and builtin workflows, candidate validation, review, audit, statistical exploration and feedback |
| `agent_traffic/stream.py` | Outbox relay, Kafka config, envelope validation, ClickHouse consumer and DDL |
| `agent_traffic/cli.py` | Migrations, worker launch and source retention |
| `examples/` | Local credential setup and synthetic end-to-end demo |
| `tests/` | Core regression tests, HTTP integration, optional LangGraph parity and PostgreSQL integration |
| `deploy/warehouse-queries.sql` | Parameterized internal warehouse query example |
| `docs/DATA_CONTRACT.md` | Exact data contract and trust limitations |
| `docs/OPERATIONS.md` | Deployment, scaling, SLO targets, privacy and failure recovery |
| `compose.yaml`, `Dockerfile` | Local integration topology and non-root container build |
| `.github/workflows/test.yml` | Python test matrix plus PostgreSQL CI integration job |

## 5. Agent topology and graph-grounded reasoning

The first graph is a journey evidence graph, not a graph of individual customer profiles. Routes are nodes; successive visits in the same short-lived journey create directed edges. Node statistics include requests, errors, distinct journeys and error journeys. Supported transitions retain their observation count. The graph suppresses routes and edges with fewer than five distinct journeys, caps response size and rejects windows over 25,000 events. It cannot infer causal relationships from adjacency.

```mermaid
flowchart LR
  D[product_detail] -->|Observed transition| C[checkout]
  C -->|Observed transition| S[complete]
  C -->|Repeated failures| E[Aggregate error evidence]
  E --> R[Retrieve route neighborhood]
  R --> P[Prioritize evidence-backed hypothesis]
```

The second graph is the **LangGraph agent workflow**. Nodes have narrow contracts and pass structured state, rather than blindly prompting unconstrained agents.

| Agent node | Input | Output and design |
|---|---|---|
| Prioritization | Aggregate graph and prior measured decisions | A high-support failure candidate. Requires 20 requests, five affected journeys and 10% observed errors. Supported historical candidates are not repeated; unsupported ones are deprioritized. |
| Evidence retrieval | Selected route and graph | Selected node plus up to 20 adjacent aggregate edges. No unconstrained retrieval or external requests. |
| Proposal generation | Structured evidence | Allowlisted reliability review action with hypothesis, primary metric, error guardrail and experiment requirements. |
| Validation | Candidate plus evidence | Rejects missing or inconsistent evidence/action. Only validated candidates are persisted. |
| Reviewer (external human) | Immutable stored evidence and candidate | Independent approval or rejection; author cannot review own proposal. |
| Evaluation | Site-instrumented control and candidate observations | Sample-size checks, mixed-cohort detection, completion and error-rate interval calculations. |
| Learning (next invocation) | Persisted evaluated decisions | Reweights future candidate prioritization using observed outcomes. |

This is **graph-grounded retrieval and generation of structured recommendations**. It is a deliberately transparent GraphRAG-style pattern, without embeddings, vector search, an external LLM or generated source-code modifications. LangGraph is the real optional orchestration engine; the builtin runner executes identical node functions when LangGraph is not installed. No model training or autonomous production deployment is claimed.

## 6. Self-improvement loop and experiment safety

```mermaid
stateDiagram-v2
    [*] --> proposed
    proposed --> rejected: Independent review
    proposed --> approved: Independent review
    approved --> approved: Insufficient or mixed observations
    approved --> evaluated: Sufficient observations
    evaluated --> [*]
    rejected --> [*]
```

A proposal is a hypothesis, not a claim that the website is broken or a change has succeeded. The owner first reviews the evidence and implements any fix using their normal engineering, privacy and release procedures. Tag experiment telemetry with the approved proposal UUID and a stable control/candidate assignment for each journey.

The evaluator requires a post-approval, historical observation window of at most seven days. It computes completion and error outcomes per observed journey reaching the target route. At least 100 journeys per variant are required; mixed variant assignments invalidate the assessment. It calculates conservative differences from Wilson intervals, requiring a positive lower completion-improvement bound and an upper error-increase bound of at most five percentage points for a supported result. Insufficient results can be reevaluated. Terminal results are saved and cannot be overwritten through the API.

This is a conservative descriptive rule, not a causal inference engine. It does not guarantee randomized assignment, correct instrumentation, independent observations, multiple-testing correction or absence of selection bias. Register an experiment plan and validate these assumptions before making a rollout decision. The platform performs no deployments or purchases.

## 7. Storage and consistency

| Table | Key and purpose |
|---|---|
| events | tenant/site/event_id; canonical telemetry plus payload digest |
| outbox | tenant/site/event_id; immutable envelope and publication timestamp |
| proposals | tenant/site/proposal_id; evidence, action, review state and outcome |
| audit | tenant/site/audit_id; proposal transition, principal and timestamp |
| agent_events (ClickHouse) | tenant/site/event_id in monthly partitions; optional event projection |

Source event and outbox inserts are atomic. PostgreSQL's unique key arbitrates concurrent retries; SQLite serializes writers locally. Outbox rows are locked while waiting for bounded delivery acknowledgement (PostgreSQL SKIP LOCKED supports multiple relays). Kafka may still receive duplicates if a broker acknowledgement is lost after delivery; the consumer also may insert twice following a crash. The ClickHouse ReplacingMergeTree read pattern uses FINAL to deduplicate identical event IDs. This is **at-least-once transport with logical deduplication**, not end-to-end exactly-once.

Query windows are half-open UTC intervals. Journey topology sorts on event time and event ID; ordering is deterministic but late arrivals can change later queries. Counts per stage are distinct journeys observed in each stage, not strict sequential conversions. The analyst API serves PostgreSQL/SQLite; ClickHouse queries are internal, scoped and parameterized.

## 8. Quick start (local)

Requirements: Python 3.11+; a shell and a writable local directory.

```bash
python -m venv .venv
source .venv/bin/activate
pip install ".[test]"
# Generate distinct disposable local credentials and database URL.
eval "$(python examples/configure_local.py)"
uvicorn agent_traffic.api:create_app --factory --host 127.0.0.1 --port 8080 --no-access-log &
python examples/demo.py
```

Wait until the server reports startup complete before running the demo. Open http://127.0.0.1:8080/docs for interactive endpoint documentation. The two JSON body endpoints use an explicitly bounded parser; their request shapes are documented here and in the data contract. The demo seeds synthetic checkout failures, queries traffic and graph evidence, and demonstrates a **synthetic** independent review. It does not access a live commerce website.

## 9. Distributed integration topology

To run PostgreSQL, a Redpanda Kafka-compatible broker, ClickHouse and the API/worker containers locally:

```bash
eval "$(python examples/configure_local.py)"
export ATI_PG_PASSWORD="$(python -c 'import secrets; print(secrets.token_hex(24))')"
export ATI_CH_PASSWORD="$(python -c 'import secrets; print(secrets.token_hex(24))')"
docker compose up --build -d
docker compose ps
python examples/demo.py --stream-wait
```

The API overrides the local SQLite URL inside Compose. The generated development credentials are disposable; keep the environment private. Only the API port is bound to localhost. The topology uses a single broker and database and is **not a hardened production cluster**. For production deployment and infrastructure sizing, follow [Operations](docs/OPERATIONS.md).

## 10. API reference

All API routes except health require an explicit bearer token; its scope is used on all writes and reads.

| Method | Endpoint | Role | Result |
|---|---|---|---|
| GET | /health/live | public | Process liveness |
| GET | /health/ready | public | Source store readiness |
| POST | /v1/events | ingest | Durable batch acceptance and duplicate count |
| GET | /v1/analytics?start=&end= | analyst, reviewer | Actor/evidence, funnel, intent aggregates |
| GET | /v1/graph?start=&end= | analyst, reviewer | Aggregate graph |
| POST | /v1/proposals?start=&end= | analyst | Candidate or no qualifying candidate |
| GET | /v1/proposals | analyst, reviewer | Latest 100 scoped proposals |
| POST | /v1/proposals/{id}/review | reviewer | approve/reject |
| POST | /v1/proposals/{id}/evaluate?start=&end= | reviewer | Observed experiment assessment |

The ingestion body:

```json
{
  "events": [
    {
      "event_id": "ec731d75-e4d7-43b5-896b-6d5539e56b03",
      "journey_id": "3f37ff4d-4aaa-4611-a99c-ab70f7a98911",
      "occurred_at": "2026-12-17T06:00:00Z",
      "route": "checkout",
      "actor": "personal_agent",
      "evidence": "declared",
      "intent": "purchase",
      "stage": "checkout",
      "status": 503,
      "latency_ms": 120,
      "consent": "permitted"
    }
  ]
}
```

Replace the example timestamp and UUIDs for new observations. Reuse the identical payload for a retry. The review body is `{"decision":"approve"}` or `{"decision":"reject"}`. Use URL-encoded ISO-8601 UTC query parameters for windows. See the runnable Python example to avoid quoting mistakes.

### Configuration

| Variable | Purpose |
|---|---|
| ATI_DATABASE_URL | sqlite:///ati.db or PostgreSQL URL |
| ATI_KEYS_JSON | Secret JSON mapping random bearer tokens to tenant, site, name and role |
| ATI_WORKFLOW | builtin or langgraph |
| ATI_STREAM | true to transactionally produce envelopes |
| ATI_KAFKA_BROKERS / ATI_KAFKA_TOPIC | Kafka-compatible broker and topic name |
| ATI_KAFKA_SECURITY_PROTOCOL, ATI_KAFKA_SASL_MECHANISM, ATI_KAFKA_USERNAME, ATI_KAFKA_PASSWORD, ATI_KAFKA_CA | Optional broker transport/authentication settings |
| ATI_KAFKA_GROUP | Warehouse consumer group |
| ATI_CLICKHOUSE_HOST, ATI_CLICKHOUSE_PORT, ATI_CLICKHOUSE_USER, ATI_CLICKHOUSE_PASSWORD, ATI_CLICKHOUSE_TLS | Warehouse endpoint and authentication |
| ATI_TEST_POSTGRES_URL | Dedicated database for optional integration test |

Production secrets must never be committed. Use secret management, TLS, gateway limits and separate service privileges.

## 11. Testing and validation

```bash
pip install ".[test]"
python -m unittest discover -s tests -v
python -m compileall -q agent_traffic
# Optional dependency and integration coverage:
pip install ".[test,production]"
# Set ATI_TEST_POSTGRES_URL to a dedicated isolated database.
python -m unittest discover -s tests -v
```

The tests cover idempotency, conflicting retries, scoped isolation, invalid events, topology support thresholds, review independence, evidence prioritization, observed experiment evaluation, error guardrails, outbox retry, retention, HTTP auth and payload limits. The LangGraph parity test runs when the optional dependency is present; the PostgreSQL test runs only when the integration URL is configured. GitHub Actions is configured to install production extras and run the matrix and an isolated PostgreSQL job.

The full Compose path, broker/ClickHouse integration, live load, real agent identity verification, and operational security review are deployment validation tasks. Do not infer they were verified solely from local tests.

## 12. Engineering trade-offs and roadmap

- Prefer an explicit first-party trust model over intrusive fingerprinting or unreliable autonomous classification. Use externally verified identity attestations in a production integration.
- Prefer an auditable bounded graph above an opaque recommendation. Add incremental graph materialization and query-serving warehouse rollups before increasing limits.
- Keep website implementation changes outside the intelligence system. Its learning adapts candidate prioritization based on evidence; it does not rewrite code.
- Add OIDC/auth federation, key rotation automation, connection pooling, database RLS, Prometheus/OpenTelemetry, distributed rate limiting, durable experiment assignment, operational dashboards and versioned DB migrations for larger deployments.
- For advanced semantic RAG, add an approved provider, a privacy review, constrained inputs and deterministic validation; this reference has no live LLM dependency.
- Run throughput, replay, chaos, retention, disaster recovery and adversarial privacy tests on infrastructure sized for the deployment.

See [Data contract](docs/DATA_CONTRACT.md) and [Operations](docs/OPERATIONS.md) for operational details.

## 13. Agentic shopping safety and commerce trust analytics

The opt-in commerce module extends the original first-party journey analytics platform with a scoped evidence-and-policy assessment workflow for AI-assisted shopping. It evaluates agent and merchant verification claims, customer consent, exact quote approval, intent matching, content review, per-order spending caps, currency, category, purchase kind and evidence freshness. Every passing assessment requires an independent reviewer. The module records outcomes reported by the site and returns **25 aggregate safety measures** plus operator-reviewed improvement recommendations. Failed or unknown evidence is blocked; records are digest-bound, idempotent and scoped by tenant/site.

This is **decision support, not a payment authorization or execution system**. The site must independently verify identity and consent, confirm current quotes and spending limits, and control payment execution. No live merchant, identity or payment-provider integration or automatic policy modification is included.

Read the [commerce safety architecture, lifecycle, API, full report catalogue and operations guide](docs/COMMERCE_SAFETY.md).

```bash
pip install ".[test]"
PYTHONPATH=. python examples/commerce_safety_demo.py
python -m unittest discover -s tests -v
```

The runnable example produces a JSON report from 40 synthetic assessments without contacting any external services.

## 14. Governed commerce technology integrations (v0.3)

The existing shopping safety extension now supports separately configured AP2 and Visa Intelligent Commerce **verification-gateway evidence adapters**, an actual OPA Rego policy gate, optional LangGraph provider/knowledge/policy orchestration, scoped approved-merchant graph retrieval and grounded explanations, an aggregate-only Kafka-to-ClickHouse daily reporting pipeline, and opt-in OpenTelemetry metrics.

See the [complete integrations guide, architecture, trust boundaries, configuration, warehouse queries and deployment instructions](docs/COMMERCE_INTEGRATIONS.md). The report API exposes up to 28 safety metrics when all three extra controls are enabled. This extension never requests or handles payment credentials, independently verifies vendor-native payment mandates, or executes payments; integrations require an authorized external verification gateway and any necessary provider enrollment. The included Compose overlay and CI Rego tests support local deployment validation.
