# Governed commerce technology integrations (v0.3)

This release builds on the existing [commerce safety workflow](COMMERCE_SAFETY.md). Each additional safeguard is opt-in. The original assessment, report and independent review API is preserved. No purchase execution, credential retrieval, mandate issuance or automatic payment authorization is implemented.

## Topology and trust boundaries

```mermaid
flowchart LR
    A[Authorized first-party collector] --> B[Scoped assessment API]
    V[Independent approved payment verification gateway] -->|Minimized signed verification result| A
    B --> C[Deterministic local checks]
    C --> D[LangGraph provider evidence node]
    D --> E[Merchant graph retrieval node]
    E --> F[OPA policy node]
    F --> G[(Assessment and audit store)]
    R[Independent reviewer] --> G
    G --> H[Scoped report API]
    G --> I[Fixed-day aggregate snapshot outbox]
    I --> J[Kafka commerce-safety-v1]
    J --> K[(ClickHouse daily reports)]
    B --> L[OTLP operational metrics]
    L --> M[OpenTelemetry Collector]
```

| Technology | Implementation | Integration boundary |
|---|---|---|
| Google AP2 | AP2-specific normalized gateway evidence adapter | Independent gateway verifies real closed Checkout/Payment Mandates; this service does not parse or sign AP2 mandates |
| Visa Intelligent Commerce | VIC-specific normalized gateway evidence adapter | Gateway must be onboarded and verify Visa purchase instruction and agent evidence; no VIC API credentials, token retrieval or live payment |
| Open Policy Agent | Rego decision with mandatory baseline checks, fail-closed HTTP client, revision matching, independent review recheck | Deploy OPA privately with immutable policy bundle and secured access; configure revision |
| LangGraph | StateGraph with provider, knowledge and policy specialist nodes | Deterministic orchestration, no autonomous tools or LLM access; built-in equivalent when disabled |
| GraphRAG-style knowledge | Tenant/site approved merchant graph, category/rail/policy edges and deterministic grounded explanation | No embedding store, generative LLM or external merchant search; the registry is the approved source |
| Kafka | Dedicated daily minimized report outbox, broker-confirmed relay and manual-commit consumer | Broker and topic ACLs, TLS and source trust are deployment responsibilities |
| ClickHouse | Daily deduplicated report projection and TTL | Use tightly scoped analyst views and query limits |
| OpenTelemetry | Opt-in OTLP counters and latency histogram, low-cardinality operation/outcome labels | Only authorized operational metrics; no raw prompts, requests, merchant or tenant labels |

## AP2 and Visa evidence contract

The external gateway must be separately operated, with its provider-specific verification implementation and credentials. AP2 specifications describe cryptographically verifiable checkout and payment mandates. Visa's official development documentation describes onboarding, certification, consumer instructions and tokenized credentials. A normalized evidence result is intentionally **not** either vendor's wire protocol, signed mandate, payment token, network credential, or independent proof of payment authority.

Official references: [AP2 specification](https://ap2-protocol.org/ap2/specification/), [AP2 payment mandate](https://ap2-protocol.org/ap2/payment_mandate/), [Visa Intelligent Commerce getting started](https://developer.visa.com/docs/visa-intelligent-commerce/docs-getting-started), [Visa workflows](https://developer.visa.com/docs/visa-intelligent-commerce/vic-agent-apis-and-workflows).

The collector can submit an optional `provider_evidence` object with `rail` (ap2 or visa), opaque `merchant_id`, timezone-aware `expires_at`, an opaque SHA-256 `verification_digest`, and a gateway HMAC-SHA256 `signature`. The gateway signs the canonical domain-separated message defined by `evidence_message`, binding scope, assessment UUID, exact quote digest, full assessment fields, amount, currency, merchant, rail, expiry and verification result. Each scope/rail has its own randomly provisioned 32-byte secret (hex encoding); only the independently authorized gateway and service should possess it. The collector must not have the key. The proof expiry must cover the assessment expiry, and evidence is valid for at most 15 minutes.

A valid HMAC authenticates the gateway's statement, not the vendor's native signature or legal authority. The gateway is required to check native verification, current consent/revocation, exact quote correspondence, merchant and agent identity, and provider-defined policy before emitting evidence. No raw credentials, signed mandates, customer data, or payments are sent to this service. The application persists only the assessment digest and check booleans. Any unconfigured, absent, wrong-rail, wrong-scope, stale or mismatched proof blocks a rail-required assessment. Provider verification failure cannot be overridden by OPA, LangGraph, knowledge retrieval or a reviewer. All responses continue to set payment_authorized/payment_executed false. The external payment service must enforce real authorization, budget reservations, idempotency and any provider-driven revocation immediately before payment.

## Configuration

Example **non-live** AP2 policy (run only with a separately provisioned evidence gateway):

```json
{
  "demo/shop": {
    "currency": "INR",
    "max_order_minor": 100000,
    "allowed_categories": ["goods"],
    "required_rail": "ap2",
    "opa_revision": "commerce-v1",
    "merchants": [
      {"merchant_id": "approved-shop", "active": true, "categories": ["goods"], "rails": ["ap2"]}
    ]
  }
}
```

Set that map in `ATI_COMMERCE_POLICIES_JSON`; Visa uses rail `visa` instead. Set `ATI_PROVIDER_KEYS_JSON` to a secret-managed mapping keyed by `tenant/site/rail`, with a unique cryptographically random 32-byte key encoded as 64 hex characters. Empty JSON disables evidence keys (required-rail requests then fail closed). Existing policies without rail and merchant config keep the original behavior. The registry and required rail are configured together. Never commit secrets. Rotate credentials with a coordinated gateway and policy-revision update; the independent payment gateway remains responsible for immediate revocation.

| Variable | Role |
|---|---|
| ATI_WORKFLOW=langgraph | Choose structured commerce evaluation graph (builtin is equivalent) |
| ATI_OPA_URL | Trusted OPA origin; use private network and TLS in production |
| ATI_COMMERCE_POLICIES_JSON | Site policy, optional rail, approved merchant registry, OPA revision |
| ATI_PROVIDER_KEYS_JSON | Secret approved-gateway HMAC keys |
| ATI_COMMERCE_KAFKA_TOPIC | Aggregate-only commerce topic (default commerce-safety-v1) |
| ATI_COMMERCE_KAFKA_GROUP | Warehouse consumer group |
| ATI_OTEL=true | Enable metrics SDK and OTLP exporter |
| OTEL_EXPORTER_OTLP_METRICS_ENDPOINT | Approved OTLP HTTP metrics ingestion endpoint |
| OTEL_EXPORTER_OTLP_METRICS_HEADERS | Secret-managed collector authentication if required |

OPA receives booleans and an expected revision only, never the quote, merchant ID, evidence or scope. Unknown responses, timeout, network errors and revision mismatches fail closed. The included Rego checks every mandatory baseline constraint and all additional flags; it is a second gate, not a replacement for baseline checks. Review re-evaluates the OPA decision from the stored checks, while changing registry contents or configured policy changes the stored policy digest.

The reviewer-only endpoint `GET /v1/commerce/knowledge/{merchant_id}?category=goods&rail=ap2` retrieves only the scoped merchant, approved category/rail and site policy relations, and returns deterministic grounded facts and an explanation. An unknown merchant is denied. This is graph retrieval plus rule-based grounded generation, not a generative LLM GraphRAG service. It is not merchant identity verification.

## Reports and warehouse projection

The 25 existing reports are preserved. Up to three additional safety measures appear when evaluated: provider evidence verification, approved merchant knowledge and OPA policy compliance. Each uses the number of assessments evaluated for that particular control as denominator. These conditional reports are suppressed for sparse cohorts in the same manner as existing reports.

The commerce stream is opt-in: run a scheduled export for a fixed UTC day that ended at least 24 hours and no more than 29 days ago. Only publishable cohorts of five or more assessments produce a snapshot. It publishes metric IDs, protected counts and denominators, day, and site/tenant scope; no assessment, agent, customer, merchant, mandate, quote identifiers or individual events. Reports are frozen at first successful enqueue; late events will appear in operational reports but do not revise this frozen export. Snapshot creation and delivery publication are idempotent within retention. Delivery is at-least-once; consumer commits only after ClickHouse insert, and use FINAL for logical deduplication. ReplacingMergeTree is not exactly-once delivery. Restrict direct warehouse access to authorized roles; thresholds are coarse protections, not formal privacy.

```bash
# Run from the API container with the configured database and scope map.
python -m agent_traffic.cli export-commerce --day YYYY-MM-DD
python -m agent_traffic.cli relay-commerce
python -m agent_traffic.cli consumer-commerce
```

The latter two commands run as separate persistent workers. Sample warehouse query for a scoped analyst view:

```sql
SELECT report_day, report_id, count, denominator,
       if(denominator > 0, round(100.0 * count / denominator, 2), NULL) AS rate_pct
FROM commerce_safety_daily FINAL
WHERE tenant = 'demo' AND site = 'shop'
ORDER BY report_day, report_id;
```

Do not embed a tenant-selected SQL string; enforce the actual authorized scope and parameterize values in a reporting service. Retain snapshots for no more than 30 days; the SQL outbox is also purged by the commerce retention job. Broker retention in the local topology is 24 hours. Configure equivalent controls in managed environments.

## Local deployment and checks

Set the policy map and provider key map (an empty JSON object if no actual gateway), existing database/broker passwords and scoped bearer keys, then:

```bash
docker compose -f compose.yaml -f compose.commerce.yaml up --build
docker compose -f compose.yaml -f compose.commerce.yaml exec api \
  python -m agent_traffic.cli export-commerce --day YYYY-MM-DD
docker run --rm -v "$PWD/deploy/opa:/policies:ro" openpolicyagent/opa:1.0.0 test /policies -v
pip install ".[test,production]"
python -m unittest discover -s tests -v
```

The local OTLP collector logs only aggregate operational metrics; use an authorized backend for monitoring. No ports for OPA, OTLP, broker or warehouse are published by the overlay. It is a development topology, not a hardened production deployment. Review identity, independent gateway attestation, secret management, HA, policy bundle authenticity, audit retention, network ACLs, monitoring and operational security before any real purchasing system connects. Native AP2 verifier integration, Visa sandbox/onboarding, real Kafka/ClickHouse/OTLP deployment and load tests are external validation tasks. The optional LangGraph parity and PostgreSQL integration tests run when dependencies/configuration are available; the OPA Rego suite is defined in GitHub Actions. Local mocked HTTP and in-memory/file-based SQL tests do not substitute for live validation.
