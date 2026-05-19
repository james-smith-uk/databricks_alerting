# Databricks Alerting

An Azure Function that receives Databricks job failure webhooks, enriches them with AI-powered root cause diagnosis, and forwards enriched payloads to a downstream notification service (Slack, Teams, PagerDuty, etc.).

## Overview

```
Databricks webhook → POST /api/webhook
  → normalize payload
  → AI diagnosis      (Databricks model serving endpoint)
  → transform         (mapping.yaml → outbound payload shape)
  → store             (Unity Catalog Delta table — best-effort)
  → forward           (your outbound REST API)
```

## Prerequisites

- Python 3.13+
- [Azure Functions Core Tools](https://learn.microsoft.com/en-us/azure/azure-functions/functions-run-local) v4
- A Databricks workspace with:
  - A model serving endpoint (default: `databricks-meta-llama-3-3-70b-instruct`)
  - A SQL warehouse (for Unity Catalog storage)
  - A Unity Catalog schema to write alert history to

## Configuration

Copy `local.settings.json.example` to `local.settings.json` and fill in your values:

| Variable | Description |
|---|---|
| `DATABRICKS_HOST` | Your workspace URL, e.g. `https://<workspace>.azuredatabricks.net` |
| `DATABRICKS_TOKEN` | Personal access token or service principal secret |
| `SERVING_ENDPOINT_NAME` | Model serving endpoint for AI diagnosis |
| `DATABRICKS_WAREHOUSE_ID` | SQL warehouse ID used for Unity Catalog writes |
| `UC_CATALOG` | Unity Catalog catalog name |
| `UC_SCHEMA` | Unity Catalog schema name |

> Unity Catalog storage is optional and best-effort — missing variables disable it gracefully without blocking alert forwarding.

## Installation

```bash
pip install uv
uv sync
```

Or using pip directly:

```bash
pip install -r requirements.txt
```

## Running locally

```bash
func start
```

Endpoints:

- `GET  http://localhost:7071/api/health` — liveness probe
- `POST http://localhost:7071/api/webhook` — inbound Databricks job alert

## Implementing the outbound service

Open `function_app.py` and replace the `raise NotImplementedError` in `_send_to_outbound_service()` with your HTTP call. The function receives the transformed payload (shaped by `mapping.yaml`) and a `request_id` for idempotency tracing.

Example for a generic REST endpoint:

```python
import httpx, os

def _send_to_outbound_service(payload: dict, *, request_id: str) -> None:
    url = os.environ["OUTBOUND_SERVICE_URL"]
    headers = {
        "Authorization": f"Bearer {os.environ['OUTBOUND_API_KEY']}",
        "X-Request-Id": request_id,
    }
    with httpx.Client(timeout=10.0) as client:
        r = client.post(url, json=payload, headers=headers)
        r.raise_for_status()
```

## Customising the outbound payload (`mapping.yaml`)

`mapping.yaml` defines the shape of the payload forwarded to your notification service. Edit it freely — no code changes required.

Placeholders use dot-notation mirroring the inbound JSON:

| Placeholder | Value |
|---|---|
| `{detail.job_id}` | Databricks job ID |
| `{detail.run_id}` | Run ID |
| `{detail.run_name}` | Job name |
| `{detail.result_state}` | e.g. `FAILED`, `TIMED_OUT` |
| `{detail.run_page_url}` | Direct link to the run in the Databricks UI |
| `{time}` | ISO-8601 event timestamp |
| `{source}` | Event source string |
| `{diagnosis}` | AI root cause diagnosis from the LLM |
| `{job_tags.<key>}` | Any tag on the Databricks job definition |

## Unity Catalog table

When UC variables are configured, each alert is written to `{UC_CATALOG}.{UC_SCHEMA}.job_alerts`:

| Column | Type | Description |
|---|---|---|
| `received_at` | TIMESTAMP | When the webhook was received |
| `job_id` | STRING | Databricks job ID |
| `run_id` | STRING | Run ID |
| `run_name` | STRING | Job name |
| `result_state` | STRING | Final run state |
| `diagnosis` | STRING | AI diagnosis text |
| `run_page_url` | STRING | Link to run page |
| `payload_json` | STRING | Full transformed payload (JSON) |

The table and schema are created automatically on first invocation if they do not exist.

## Security note

Function-level key auth is disabled — access control is expected to be enforced at the Azure API Management layer. Ensure the function app is not directly reachable over the public internet.

## License

MIT
