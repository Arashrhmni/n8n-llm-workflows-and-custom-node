# n8n Workflow Automation Showcase

### Workflow 01 — GitHub issue triage
- responds to the webhook exactly once
- returns a graceful JSON response for ignored GitHub issue actions
- waits for labeling, commenting, and Slack notification before sending the success response
- keeps the original LLM JSON-parse fallback

### Workflow 02 — API monitoring
- preserves the current endpoint metadata per item instead of accidentally reusing only the first target
- merges anomaly-service output back into the enriched probe result before alerting/logging
- removes the risk that Slack/Postgres receive incomplete data

### Workflow 03 — Nightly data quality digest
- aggregates the “top flags” query into a single row
- ensures the custom node runs once per schedule execution
- avoids duplicate Slack posts caused by merging one stats row with multiple flag rows

### Python microservice
- supports optional API-key validation via `X_API_KEY`
- computes anomaly z-scores against historical values before appending the current reading
- supports `PUBLIC_BASE_URL` for externally reachable report links instead of always returning `localhost`

## Notes

- The workflow JSON files are showcase-ready and much closer to a real demo import.
- The custom node package is intentionally minimal but valid as a starting point for an actual n8n community node.
- You still need to configure real credentials in n8n before running the workflows.
