"""
Unity Catalog table writer — persists each processed alert and its AI diagnosis.

Table: {UC_CATALOG}.{UC_SCHEMA}.job_alerts

Written using the Databricks SDK StatementExecution API so no additional
Python database driver is needed.
"""
import asyncio
import json
import logging
import os
import re
import time
from datetime import datetime, timezone

from databricks import sdk
from databricks.sdk.service import sql

logger = logging.getLogger(__name__)

_TABLE = "job_alerts"
_IDENTIFIER_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")

_DDL = """\
CREATE TABLE IF NOT EXISTS {catalog}.{schema}.{table} (
  received_at  TIMESTAMP,
  job_id       STRING,
  run_id       STRING,
  run_name     STRING,
  result_state STRING,
  diagnosis    STRING,
  run_page_url STRING,
  payload_json STRING
)
USING DELTA
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false')
"""

# Reused across calls; WorkspaceClient reads credentials once from the environment.
_ws_client: sdk.WorkspaceClient | None = None


class _UCNotConfigured(Exception):
    """
    Raised when required UC env vars are absent and the operation cannot proceed.
    """


def _client() -> sdk.WorkspaceClient:
    global _ws_client
    if _ws_client is None:
        _ws_client = sdk.WorkspaceClient()
    return _ws_client


def _validate_identifier(name: str, label: str) -> str:
    """
    Raise ValueError if name is not a safe SQL identifier.
    """
    if not _IDENTIFIER_RE.match(name):
        raise ValueError(f"Unsafe SQL identifier for {label}: {name!r}")
    return name


def _get_config() -> tuple[str, str, str]:
    """
    Return (catalog, schema, warehouse_id) after validating identifiers.

    :raises _UCNotConfigured: if UC_CATALOG, UC_SCHEMA, or DATABRICKS_WAREHOUSE_ID are unset.
    """
    catalog = os.environ.get("UC_CATALOG", "")
    schema = os.environ.get("UC_SCHEMA", "")
    warehouse_id = os.environ.get("DATABRICKS_WAREHOUSE_ID", "")

    if not catalog or not schema or not warehouse_id:
        raise _UCNotConfigured(
            "UC_CATALOG, UC_SCHEMA, or DATABRICKS_WAREHOUSE_ID not set"
        )

    _validate_identifier(catalog, "UC_CATALOG")
    _validate_identifier(schema, "UC_SCHEMA")
    return catalog, schema, warehouse_id


def _exec_sync(
    statement: str,
    warehouse_id: str,
    timeout: int = 60,
    parameters: list[sql.StatementParameterListItem] | None = None,
) -> None:
    """
    Execute a SQL statement and wait for it to complete.
    """
    w = _client()
    resp = w.statement_execution.execute_statement(
        warehouse_id=warehouse_id,
        statement=statement,
        wait_timeout="50s",  # server-side wait
        parameters=parameters,
    )
    state = resp.status.state if resp.status else None

    # If still pending/running after server-side wait, poll manually.
    deadline = time.monotonic() + timeout
    while state in (sql.StatementState.PENDING, sql.StatementState.RUNNING):
        if time.monotonic() > deadline:
            try:
                w.statement_execution.cancel_execution(resp.statement_id)
            except Exception:
                logger.debug(
                    "Failed to cancel timed-out statement %s", resp.statement_id
                )
            raise TimeoutError(f"SQL statement timed out after {timeout}s")
        time.sleep(1)
        resp = w.statement_execution.get_statement(resp.statement_id)
        state = resp.status.state if resp.status else None

    if state is not sql.StatementState.SUCCEEDED:
        error = resp.status.error if resp.status else "unknown"
        raise RuntimeError(f"Statement failed ({state}): {error}")


def init_table_sync() -> None:
    """
    Create the alerts table if it doesn't exist.

    :raises _UCNotConfigured: if UC env vars are unset.
    """
    catalog, schema, warehouse_id = _get_config()
    _exec_sync(
        f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}",
        warehouse_id,
    )
    ddl = _DDL.format(catalog=catalog, schema=schema, table=_TABLE)
    _exec_sync(ddl, warehouse_id)
    logger.info("UC table %s.%s.%s ready", catalog, schema, _TABLE)


async def init_table() -> None:
    try:
        await asyncio.to_thread(init_table_sync)
    except _UCNotConfigured:
        logger.warning("UC logging disabled: UC_CATALOG, UC_SCHEMA, or DATABRICKS_WAREHOUSE_ID not set")
    except Exception as exc:
        logger.warning("UC table init failed: %s", exc)


def write_alert_sync(payload: dict, diagnosis: str, transformed: dict) -> None:
    """
    Write a processed alert and its diagnosis to the UC table.

    :raises _UCNotConfigured: if UC env vars are unset.
    """
    catalog, schema, warehouse_id = _get_config()

    detail = payload.get("detail", {})
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

    stmt = (
        f"INSERT INTO {catalog}.{schema}.{_TABLE}\n"
        "  (received_at, job_id, run_id, run_name, result_state, diagnosis, run_page_url, payload_json)\n"
        "VALUES\n"
        "  (:received_at, :job_id, :run_id, :run_name, :result_state, :diagnosis, :run_page_url, :payload_json)"
    )
    parameters = [
        sql.StatementParameterListItem(name="received_at", value=now, type="TIMESTAMP"),
        sql.StatementParameterListItem(name="job_id", value=str(detail.get("job_id", "")), type="STRING"),
        sql.StatementParameterListItem(name="run_id", value=str(detail.get("run_id", "")), type="STRING"),
        sql.StatementParameterListItem(name="run_name", value=str(detail.get("run_name", "")), type="STRING"),
        sql.StatementParameterListItem(name="result_state", value=str(detail.get("result_state", "")), type="STRING"),
        sql.StatementParameterListItem(name="diagnosis", value=diagnosis, type="STRING"),
        sql.StatementParameterListItem(name="run_page_url", value=str(detail.get("run_page_url", "")), type="STRING"),
        sql.StatementParameterListItem(name="payload_json", value=json.dumps(transformed, default=str), type="STRING"),
    ]
    _exec_sync(stmt, warehouse_id, parameters=parameters)
    logger.info("Alert written to UC table: %s.%s.%s", catalog, schema, _TABLE)


async def write_alert(payload: dict, diagnosis: str, transformed: dict) -> None:
    try:
        await asyncio.to_thread(write_alert_sync, payload, diagnosis, transformed)
    except _UCNotConfigured:
        pass
    except Exception as exc:
        logger.error("Failed to write alert to UC table: %s", exc)
