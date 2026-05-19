"""
Diagnosis pipeline for Databricks job failure alerts.

Uses a sync httpx.Client run via asyncio.to_thread to avoid httpcore[asyncio]
conflicts in the Azure Functions worker's pre-loaded environment.
"""
import asyncio
import json
import logging
import os
from typing import Any

import httpx
from databricks.sdk import WorkspaceClient

logger = logging.getLogger(__name__)

try:
    from databricks_tools_core.jobs import jobs as _jobs
    from databricks_tools_core.jobs import runs as _runs

    _TOOLS_AVAILABLE = True
except ImportError:
    logger.warning(
        "databricks-tools-core not installed; diagnosis will run without workspace tools. "
        "Install via: pip install 'databricks-tools-core @ git+https://github.com/"
        "databricks-solutions/ai-dev-kit.git#subdirectory=databricks-tools-core'"
    )
    _TOOLS_AVAILABLE = False

_SYSTEM_PROMPT = """\
You are a Databricks job failure diagnostic assistant.

Based on the run data and outputs provided, give a concise diagnosis of 2–4 sentences \
that explains the root cause and recommends a fix.

If life_cycle_state is INTERNAL_ERROR, report that this is a Databricks platform error \
and do not suggest a code fix.

Respond with plain text only — no markdown, no bullet points.
"""

_workspace_client: WorkspaceClient | None = None


def _get_auth_headers() -> dict[str, str]:
    """
    Return Authorization headers from the auto-injected SP credentials.
    """
    global _workspace_client
    if _workspace_client is None:
        _workspace_client = WorkspaceClient()
    return _workspace_client.config.authenticate()


def _endpoint_url(host: str, endpoint_name: str) -> str:
    host = host.rstrip("/")
    if not host.startswith(("http://", "https://")):
        host = f"https://{host}"
    return f"{host}/serving-endpoints/{endpoint_name}/invocations"


def _dispatch_sync(name: str, args: dict[str, Any]) -> str:
    try:
        run_id = int(args["run_id"])
        if name == "get_run":
            result = _runs.get_run(run_id=run_id)
        elif name == "get_run_output":
            result = _runs.get_run_output(run_id=run_id)
        else:
            return json.dumps({"error": f"Unknown tool: {name}"})
        return json.dumps(result, default=str)
    except Exception as exc:
        logger.warning("Tool %s(%s) failed: %s", name, args, exc)
        return json.dumps({"error": str(exc)})


def _get_job_sync(job_id: int) -> dict[str, Any]:
    try:
        return _jobs.get_job(job_id=job_id)
    except Exception as exc:
        logger.warning("Tool get_job(%s) failed: %s", job_id, exc)
        return {"error": str(exc)}


async def _dispatch(name: str, args: dict[str, Any], timeout: float = 30.0) -> str:
    try:
        return await asyncio.wait_for(
            asyncio.to_thread(_dispatch_sync, name, args),
            timeout=timeout,
        )
    except asyncio.TimeoutError:
        logger.warning("Tool %s timed out after %.0fs", name, timeout)
        return json.dumps({"error": f"Tool {name} timed out after {timeout:.0f}s"})


def _chat_sync(url: str, headers: dict[str, str], messages: list[dict]) -> dict:
    # Sync client avoids httpcore[asyncio] issues in the Azure Functions worker.
    # Called via asyncio.to_thread.
    body: dict[str, Any] = {"messages": messages, "max_tokens": 600}
    with httpx.Client(timeout=120.0) as client:
        resp = client.post(url, headers=headers, json=body)
        resp.raise_for_status()
    data = resp.json()
    try:
        return data["choices"][0]["message"]
    except (KeyError, IndexError) as exc:
        raise ValueError(f"Unexpected response shape from serving endpoint: {data}") from exc


async def _chat_with_retry(
    url: str,
    headers: dict[str, str],
    messages: list[dict],
    max_attempts: int = 3,
) -> dict:
    """
    Retry on transient HTTP errors (429 / 5xx) with exponential backoff.
    """
    delay = 1.0
    for attempt in range(max_attempts):
        try:
            return await asyncio.to_thread(_chat_sync, url, headers, messages)
        except (httpx.HTTPStatusError, httpx.RequestError) as exc:
            if isinstance(exc, httpx.HTTPStatusError):
                retriable = exc.response.status_code in (429, 500, 502, 503, 504)
            else:
                retriable = True  # timeout, connect error, etc.
            if retriable and attempt < max_attempts - 1:
                logger.warning(
                    "Serving endpoint error (attempt %d/%d); retrying in %.0fs: %s",
                    attempt + 1,
                    max_attempts,
                    delay,
                    exc,
                )
                await asyncio.sleep(delay)
                delay *= 2
            else:
                raise


async def diagnose(payload: dict) -> tuple[str, dict[str, str]]:
    """
    Return a (diagnosis_text, job_tags) tuple for the given job failure payload.

    job_tags is the dict from the job's settings.tags, or {} if unavailable.
    """
    endpoint_name = os.environ.get(
        "SERVING_ENDPOINT_NAME", "databricks-meta-llama-3-3-70b-instruct"
    )
    host = os.environ.get("DATABRICKS_HOST", "")
    if not host:
        raise ValueError("DATABRICKS_HOST not set")

    # The webhook payload contains only job/run identifiers — no error text or
    # stack traces — so without workspace tools there is nothing useful to diagnose.
    if not _TOOLS_AVAILABLE:
        raise RuntimeError("databricks-tools-core not available")

    url = _endpoint_url(host, endpoint_name)
    auth_headers = await asyncio.to_thread(_get_auth_headers)

    detail = payload.get("detail", {})
    raw_run_id = detail.get("run_id") or payload.get("run_id")
    if not raw_run_id:
        raise ValueError("payload contains no run_id")
    run_id = int(raw_run_id)

    context_parts = ["Webhook payload:\n" + json.dumps(payload, indent=2, default=str)]

    run_result_str = await _dispatch("get_run", {"run_id": run_id})
    logger.debug("get_run result snippet: %s", run_result_str[:300])

    try:
        run_data = json.loads(run_result_str)
    except json.JSONDecodeError:
        raise ValueError(f"get_run returned non-JSON: {run_result_str[:200]}")

    if "error" in run_data:
        raise ValueError(f"get_run failed: {run_data['error']}")

    context_parts.append(f"get_run result:\n{run_result_str}")

    job_tags: dict[str, str] = {}
    raw_job_id = run_data.get("job_id")
    if raw_job_id:
        job_data = await asyncio.to_thread(_get_job_sync, int(raw_job_id))
        logger.debug("get_job result snippet: %s", str(job_data)[:300])
        if "error" not in job_data:
            job_tags = job_data.get("settings", {}).get("tags") or {}
            context_parts.append("get_job result:\n" + json.dumps(job_data, indent=2, default=str))

    tasks = run_data.get("tasks") or []
    if tasks:
        failed_task = next(
            (t for t in tasks if t.get("state", {}).get("result_state") == "FAILED"),
            None,
        )
        # Only skip output fetching if the task itself hit a platform error —
        # parent INTERNAL_ERROR is common in Serverless even for normal task failures.
        task_lifecycle = (
            failed_task.get("state", {}).get("life_cycle_state", "") if failed_task else ""
        )
        task_run_id = failed_task["run_id"] if failed_task and task_lifecycle != "INTERNAL_ERROR" else None
    else:
        # No tasks: true platform-level failure before any task ran.
        # Parent life_cycle_state == INTERNAL_ERROR here is meaningful; skip output.
        parent_lifecycle = run_data.get("state", {}).get("life_cycle_state", "")
        task_run_id = run_id if parent_lifecycle != "INTERNAL_ERROR" else None

    if task_run_id is not None:
        output_str = await _dispatch("get_run_output", {"run_id": task_run_id})
        logger.debug(
            "get_run_output (task %s) result snippet: %s",
            task_run_id,
            output_str[:300],
        )
        context_parts.append(f"get_run_output (task {task_run_id}):\n{output_str}")

    messages = [
        {"role": "system", "content": _SYSTEM_PROMPT},
        {
            "role": "user",
            "content": (
                "Based on the following data, provide a 2–4 sentence diagnosis.\n\n"
                + "\n\n---\n\n".join(context_parts)
            ),
        },
    ]

    msg = await _chat_with_retry(url, auth_headers, messages)
    content = (msg.get("content") or "").strip()
    if not content:
        raise ValueError("Serving endpoint returned an empty response")
    logger.info("Diagnosis: %s", content)
    return content, job_tags
