# Operations and production readiness

## Deployment sequence

1. Provision separate databases, Kafka-compatible brokers and ClickHouse in private networks; pin supported image digests and lock Python dependencies in the deployment pipeline.
2. Create per-environment credentials using a secret manager. Use TLS and authenticated brokers with ACLs. Restrict egress and ingress to the expected service endpoints. Enforce per-site quotas, request size limits and rate limits at the gateway.
3. Run `python -m agent_traffic.cli migrate` as a privileged migration job; for a hardened setup split migration and runtime DB privileges (the reference API currently also runs idempotent migrations at startup).
4. Deploy Uvicorn API replicas and verify `/health/ready`. Use PostgreSQL, not local SQLite, for replicas. Size connection limits; the reference implementation opens one connection per transaction.
5. Create the Kafka topic with appropriate partitions, retention and replication. Set `ATI_STREAM=true` at ingestion before enabling reporting projections. Start relay and consumer replicas. Verify the oldest pending outbox age and Kafka consumer lag.
6. Run the synthetic demo against a local environment; verify database and warehouse counts and retry semantics. In production, run only an approved first-party canary with synthetic labels.
7. Schedule the retention command with the approved retention period. Test backup restoration and deletion behavior across database backups, broker records and warehouse.

## Suggested SLIs and alerts

These are suggested initial targets, not measured benchmarks.

| SLI | Suggested initial objective | Diagnostic |
|---|---|---|
| Event ingestion availability | 99.9% monthly | Gateway 5xx and latency |
| First-party request ingestion p95 | <250 ms at validated traffic load | API latency histogram |
| Outbox age | <60 seconds at p95 | Oldest unpublished event |
| Warehouse freshness | <2 minutes at p95 | Broker lag and event time |
| Conflicting event IDs | Alert on sustained nonzero rate | Client retry contract |
| Experiment coverage | 100+ journeys in each variant | Cohort sample and assignment |
| Retention | Deletion within scheduled interval | DB counts and TTL checks |

The reference code supplies liveness/readiness and SQL diagnostics below. Export metrics via your existing telemetry gateway and database/broker exporters; it does not yet ship a metrics exporter or alerting infrastructure.

```sql
-- PostgreSQL internal operator queries
SELECT count(*) AS pending, min(created_at) AS oldest
FROM outbox WHERE published_at IS NULL;
SELECT state, count(*) FROM proposals GROUP BY state;
```

## Failure recovery

- **API crash before commit:** retry with identical IDs and payloads. No partial success within a batch.
- **Lost HTTP acknowledgement:** resend the identical payload. Deduplication is scoped to tenant/site and excludes duplicates within retention.
- **Broker down:** the relay transaction rolls back after failed confirmation; pending rows remain, ingestion can continue until storage quotas are reached. Restart with supervisor backoff and alert.
- **Relay crashes after broker delivery:** a message can be delivered twice. ClickHouse logical reads use FINAL with the event ID key.
- **Warehouse down:** do not acknowledge an offset until insertion succeeds. Restart the consumer after recovery.
- **Poison message:** consumer stops rather than silently lose telemetry. Investigate schema compatibility and quarantine via a separately approved operator procedure; never blindly skip offsets.
- **Warehouse lag:** the API reads the transactional source, not the warehouse. No false freshness claim.
- **Bad candidate:** reviewers can reject proposals before an experiment. After approval, the actual website rollout/rollback is controlled by the site's deployment system; this platform records only the recommendation and experiment result.
- **Data expiration:** run the purge job at least daily, with matching broker retention and warehouse TTL. An expired unpublished event is intentionally deleted. Monitor before retention deadlines.

## Security and privacy checklist

- Disable public access to Postgres, broker and ClickHouse. Use least privilege, network policy, encrypted disks and encrypted transport.
- Provision independent ingest, analyst and reviewer identities per site. Revoke/rotate credentials by updating the key configuration and restarting. For large deployments replace static key maps with OIDC and a centralized authorization service.
- TLS termination, API throttling, quotas, WAF, gateway access logs with redaction, and abuse monitoring are external deployment requirements.
- Scope every query by tenant/site from the authenticated key; do not expose unrestricted warehouse SQL. Apply database RLS as defense in depth in regulated deployments.
- Only capture synthetic per-task UUIDs and route templates. Never send raw IPs, full URLs/query parameters, prompts, cookie IDs, authentication headers, payment data or customer profiles. The schema cannot detect deliberately mislabelled sensitive content.
- Verify the collector's authority and consent upstream. Header or user-agent evidence is not identity proof. No fingerprinting or third-party crawling is performed.
- Restrict operational logs and proposal evidence access. Proposal and audit records currently persist until an operator-defined archival/deletion process; do not place personal data in route labels or principal names.
- Do not enable automated website deployments from recommendations. Independent review, integration tests and rollback remain in the owner's deployment process.

## Scaling boundaries

This implementation favors correctness of the first-party data contract and a simple durable data plane. PostgreSQL is the source of truth for validation and analytics; the optional Kafka-compatible stream and ClickHouse projection provide a foundation for large-scale rollups. The graph retrieval refuses windows over 25,000 events, limits output to 500 nodes and 1,000 edges, and suppresses low-support topology. For sustained high volume, add incremental per-site journey partitions, precomputed transitions, stream batches, connection pooling and warehouse-backed query serving; validate late arrivals, cohort consistency, retention and replay before switching. No throughput or scalability claims are made without measurement.
