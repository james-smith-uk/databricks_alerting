"""
Databricks Logging Agent — Azure Function inbound webhook receiver.

POST /api/webhook  Receive a job alert, run AI diagnosis, transform, forward.
GET  /api/health   Liveness probe.
"""
import asyncio
import json
import logging
import uuid
from pathlib import Path
from typing import Any

import azure.functions as func

from alerting import diagnose, store, transform

# Let the Azure Functions host own logging configuration; avoid basicConfig here
# so the host's handler (which ships logs to Application Insights) is not
# replaced or duplicated.
logger = logging.getLogger(__name__)

# Inbound request auth is enforced at the Azure API Management layer;
# function-level key auth is intentionally disabled here.
# IMPORTANT: ensure the function app is not directly reachable over the public
# internet — access must be gated through APIM via network rules or a private
# endpoint so that this auth assumption holds.
app = func.FunctionApp(http_auth_level=func.AuthLevel.ANONYMOUS)

_mapping: dict[str, Any] = {}
_mapping_ready: bool = False

try:
    _mapping = transform.load_mapping(str(Path(__file__).parent / "mapping.yaml"))
    _mapping_ready = True
    logger.info("Mapping loaded from mapping.yaml")
except Exception:
    # _mapping_ready stays False → /webhook returns 503 on every request until
    # the app is restarted with a valid mapping.yaml.  This turns a config error
    # into a clear 503 rather than silent runtime misbehaviour.
    logger.exception("Failed to load mapping.yaml — /webhook will return 503 until restarted")

_table_init_task: asyncio.Task | None = None


def _json_response(body: dict[str, Any], status_code: int) -> func.HttpResponse:
    return func.HttpResponse(
        json.dumps(body),
        mimetype="application/json",
        status_code=status_code,
    )


def _send_to_outbound_service(payload: dict[str, Any], *, request_id: str) -> None:
    """
    Send *payload* to your outbound REST API.

    Replace the ``raise NotImplementedError`` below with your HTTP call.
    The shape of *payload* is defined by the ``output`` section of mapping.yaml.

    Recommended implementation checklist:
    - Pass *request_id* as ``X-Request-Id`` (idempotency / tracing).
    - Set an explicit timeout (e.g. ``timeout=10.0``).
    - Retry with backoff on 429 / 5xx; treat 4xx as non-retriable.
    - Raise on non-2xx so the caller can distinguish 4xx from 5xx.

    Example (add ``import httpx, os`` to the top-level imports first):

        url = os.environ["OUTBOUND_SERVICE_URL"]
        headers = {
            "Authorization": f"Bearer {os.environ['OUTBOUND_API_KEY']}",
            "X-Request-Id": request_id,
        }
        with httpx.Client(timeout=10.0) as client:
            r = client.post(url, json=payload, headers=headers)
            r.raise_for_status()
    """
    raise NotImplementedError(
        "_send_to_outbound_service() has not been implemented. "
        "Open function_app.py and replace this placeholder with your REST API call."
    )


@app.route(route="health", methods=["GET"])
async def health(req: func.HttpRequest) -> func.HttpResponse:
    return _json_response({"status": "ok"}, 200)


@app.route(route="webhook", methods=["POST"])
async def webhook(req: func.HttpRequest) -> func.HttpResponse:
    global _table_init_task
    if _table_init_task is None:
        _table_init_task = asyncio.create_task(store.init_table())

    request_id = str(uuid.uuid4())
    # request_id is forwarded as a custom dimension in Application Insights via
    # the LoggerAdapter extra dict.  It does not appear in plain-text local
    # console output unless you configure a %(request_id)s format locally.
    log = logging.LoggerAdapter(logger, {"request_id": request_id})

    if not _mapping_ready:
        log.error("Mapping not loaded; rejecting request")
        return _json_response({"error": "Service unavailable — mapping not loaded"}, 503)

    # get_json() raises ValueError on malformed / missing body.
    try:
        raw = req.get_json()
    except ValueError as exc:
        log.warning("Malformed JSON body from %s: %s", req.url, exc)
        return _json_response({"error": "Invalid JSON body"}, 400)

    if not isinstance(raw, dict):
        log.warning("Expected JSON object, got %s", type(raw).__name__)
        return _json_response({"error": "JSON body must be an object"}, 400)

    try:
        payload: dict[str, Any] = transform.normalize_payload(raw)
    except ValueError as exc:
        log.warning("Payload normalization rejected input: %s", exc)
        return _json_response({"error": f"Bad payload: {exc}"}, 400)
    except Exception:
        log.exception("Payload normalization failed unexpectedly")
        return _json_response({"error": "Internal normalization error"}, 500)

    try:
        diagnosis_text, job_tags = await asyncio.wait_for(
            diagnose.diagnose(payload), timeout=90.0
        )
    except asyncio.TimeoutError:
        log.warning("Diagnosis timed out after 90s; continuing without diagnosis")
        diagnosis_text = "Diagnosis unavailable"
        job_tags = {}
    except Exception:
        log.exception("Diagnosis step failed; continuing without diagnosis")
        diagnosis_text = "Diagnosis unavailable"
        job_tags = {}

    payload["job_tags"] = job_tags

    try:
        outbound_payload = transform.transform(payload, _mapping, diagnosis=diagnosis_text)
    except Exception as exc:
        log.error("Transform failed: %s", exc)
        return _json_response({"error": "Internal transform error"}, 500)

    # Storage is best-effort: write_alert catches and logs its own errors so a
    # Delta write failure does not block forwarding.
    await store.write_alert(payload, diagnosis_text, outbound_payload)

    try:
        await asyncio.to_thread(
            _send_to_outbound_service, outbound_payload, request_id=request_id
        )
    except NotImplementedError as exc:
        log.error("Outbound service not implemented: %s", exc)
        return _json_response({"error": "Outbound service not implemented"}, 501)
    except Exception as exc:
        log.error("Outbound service call failed (%s): %s", type(exc).__name__, exc)
        return _json_response({"error": "Outbound service call failed"}, 502)

    log.info("Alert forwarded successfully")
    return _json_response({"status": "forwarded"}, 200)
