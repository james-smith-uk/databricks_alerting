"""
Payload transformation: flattens an inbound JSON dict to dot-notation keys, then
walks a YAML-defined output structure substituting {dot.notation} placeholders.
"""
import os
import re
from pathlib import Path
from typing import Any

import yaml

_DATABRICKS_HOST: str = os.environ.get("DATABRICKS_HOST", "").rstrip("/")


def _flatten(obj: Any, prefix: str = "") -> dict:
    """Recursively flatten a nested dict/list to dot-notation keys."""
    result: dict = {}
    if isinstance(obj, dict):
        for k, v in obj.items():
            full_key = f"{prefix}.{k}" if prefix else k
            result.update(_flatten(v, full_key))
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            full_key = f"{prefix}.{i}" if prefix else str(i)
            result.update(_flatten(v, full_key))
    else:
        result[prefix] = "" if obj is None else str(obj)
    return result


def _substitute(template: str, flat: dict) -> str:
    """Replace {dot.notation.key} placeholders; leave unknown keys intact."""
    def replacer(match: re.Match) -> str:
        key = match.group(1)
        return flat.get(key, match.group(0))

    return re.sub(r"\{([^}]+)\}", replacer, template)


def _walk(node: Any, flat: dict) -> Any:
    """Recursively substitute placeholders throughout the output structure."""
    if isinstance(node, str):
        return _substitute(node, flat)
    if isinstance(node, dict):
        return {k: _walk(v, flat) for k, v in node.items()}
    if isinstance(node, list):
        return [_walk(item, flat) for item in node]
    return node


_EVENT_TYPE_TO_STATE: dict[str, str] = {
    "jobs.on_failure": "FAILED",
    "jobs.on_success": "SUCCESS",
    "jobs.on_start": "RUNNING",
    # The job is still running when this fires — it has merely exceeded the
    # configured duration threshold, not actually timed out.
    "jobs.on_duration_warning_threshold_exceeded": "DURATION_WARNING",
}


def normalize_payload(payload: dict) -> dict:
    """
    Normalise inbound payloads to a consistent internal format.

    Real Databricks notification format:
        {"event_type": "jobs.on_failure", "workspace_id": "...",
         "run": {"run_id": ...}, "job": {"job_id": ..., "name": ...}}

    Legacy / manual-test format already has a ``detail`` block and is
    returned unchanged.

    Both paths produce a ``detail`` key with:
        job_id, run_id, run_name, result_state, run_page_url
    so all downstream code (store, transform, diagnose) stays consistent.
    """
    if isinstance(payload.get("detail"), dict) and "job_id" in payload["detail"]:
        return payload  # already normalised / legacy test format

    job = payload.get("job", {})
    run = payload.get("run", {})
    event_type = payload.get("event_type", "")
    workspace_id = str(payload.get("workspace_id", ""))
    job_id = str(job.get("job_id", ""))
    run_id = str(run.get("run_id", ""))
    run_page_url = (
        f"{_DATABRICKS_HOST}/?o={workspace_id}#job/{job_id}/run/{run_id}"
        if _DATABRICKS_HOST and workspace_id and job_id and run_id
        else ""
    )

    return {
        **payload,
        "detail": {
            "job_id": job_id,
            "run_id": run_id,
            "run_name": str(job.get("name", "")),
            "result_state": _EVENT_TYPE_TO_STATE.get(event_type, event_type),
            "run_page_url": run_page_url,
        },
    }


def load_mapping(path: str) -> dict[str, Any]:
    """Load and validate the mapping YAML; raises ValueError if malformed."""
    content = Path(path).read_text()
    mapping = yaml.safe_load(content)
    if not isinstance(mapping, dict) or "output" not in mapping:
        raise ValueError(
            f"mapping.yaml must be a dict with an 'output' key (got: {type(mapping).__name__})"
        )
    return mapping


def transform(payload: dict[str, Any], mapping: dict[str, Any], diagnosis: str = "") -> dict[str, Any]:
    """
    Flatten *payload*, inject *diagnosis* as the ``diagnosis`` key, then
    walk the ``output`` section of *mapping* and substitute placeholders.

    Returns the fully-substituted output dict ready to POST as JSON.
    """
    flat = _flatten(payload)
    flat["diagnosis"] = diagnosis

    output_template = mapping.get("output", {})
    return _walk(output_template, flat)
