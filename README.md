# n8n Workflow Automation Showcase — Fixed Version

This fixed version contains:
- 3 corrected n8n workflow JSON files
- an improved Python FastAPI microservice
- a minimal custom TypeScript n8n node package (`n8n-nodes-dataqual`)

## What was fixed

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

## Repository structure

```text
fixed_n8n_showcase/
├── workflows/
│   ├── 01_github_issue_triage_fixed.json
│   ├── 02_api_monitoring_anomaly_fixed.json
│   └── 03_nightly_quality_digest_fixed.json
├── custom-node/
│   ├── package.json
│   ├── tsconfig.json
│   └── src/
│       ├── credentials/
│       │   └── DataQualApi.credentials.ts
│       ├── nodes/
│       │   └── DataQualNode/
│       │       └── DataQualNode.node.ts
│       └── index.ts
└── microservice/
    └── main.py
```

## Notes

- The workflow JSON files are showcase-ready and much closer to a real demo import.
- The custom node package is intentionally minimal but valid as a starting point for an actual n8n community node.
- You still need to configure real credentials in n8n before running the workflows.
