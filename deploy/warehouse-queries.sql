-- Internal warehouse analysts only. The gateway must bind the tenant/site to
-- the authenticated scope; the raw warehouse is NOT an end-user query surface.
-- FINAL deduplicates retries; benchmark on your own data.
SELECT actor, evidence, count() AS requests,
       countIf(status >= 400) AS errors, avg(latency_ms) AS mean_latency_ms
FROM agent_events FINAL
WHERE tenant = {tenant:String} AND site = {site:String}
  AND occurred_at >= {start:DateTime64(6)} AND occurred_at < {end:DateTime64(6)}
GROUP BY actor, evidence
ORDER BY requests DESC;
