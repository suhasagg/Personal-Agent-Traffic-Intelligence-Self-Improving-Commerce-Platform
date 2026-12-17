# Data contract and trust boundaries

A trusted collector operated by the website owner sends one JSON event per meaningful website request or task step. IDs are UUIDs; assign an event ID once and reuse on delivery retry. A journey ID is an ephemeral identifier for a single task, never a persistent customer ID. Send developer-defined labels such as `product_detail` and `checkout`, not URLs. Do not send PII or request contents.

| Field | Meaning |
|---|---|
| event_id | scoped idempotency key |
| journey_id | short-lived task identifier |
| occurred_at | ISO-8601 timezone-aware event time |
| route | lower-case stable route label |
| actor | human, ai_referral, crawler, personal_agent, unknown |
| evidence | publisher_verified, declared, referrer, heuristic, unknown |
| intent | discover, compare, purchase, support, unknown |
| stage | discover, detail, compare, cart, checkout, complete, support, other |
| status | HTTP-style result code, 100–599 |
| latency_ms | elapsed milliseconds, 0–300000 |
| experiment_id | approved proposal UUID when experiment is instrumented |
| variant | control or candidate; paired with experiment_id |
| consent | permitted, supplied only after upstream authorization |

`publisher_verified` means the operator asserts an independently authenticated publisher signal; this code does not verify external agent signatures. `declared` and `heuristic` are provisional. `referrer` represents an AI-generated referral, not proof that an AI agent operated the browser. Unknowns stay unknown. Do not infer a human's private intent; intent should come from an explicitly permitted task-stage signal. The adapter in `edge.py` is optional and does not retain raw inputs.

Tenant and site are resolved from an API key, never accepted from event input. A batch has at most 200 events and 256 KiB. UTC timestamps are accepted inside a 30-day past / five-minute future boundary; the durable digest covers canonical event fields. Same event ID plus same digest is a no-op; different digest causes a 409 and rollback of the entire batch. Deduplication ends when rows expire.

The outbox envelope adds tenant, site, and schema_version=1. It is written in the same transaction as the event. Kafka key is the scope plus journey ID; transport ordering is arrival order, not necessarily event time. Graph reconstruction sorts by occurred_at then event_id for a deterministic tie-break, not proof of causal order.

Experiment instrumentation must assign cohorts at the journey level, maintain stable assignment and include all relevant events. Client instrumentation must measure a complete stage only when business-defined task completion occurred. The platform filters observed experiment journeys reaching the selected route and excludes mixed variants. Window boundaries can censor journeys; report this limitation and use a pre-registered observation window. The platform cannot prove the assignment was randomized or that a measured difference is caused by the candidate.
