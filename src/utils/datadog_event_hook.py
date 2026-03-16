import json

import requests
from databricks.sdk.runtime import dbutils
from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from utils.secret_manager import (
    get_secret_from_aws_secret_manager,
    get_secret_from_databricks_secret_manager,
)

spark = SparkSession.builder.getOrCreate()
try:
    env = spark.conf.get("env")
except Exception:
    env = "dev"

# Stage and prod read the Datadog API key directly from AWS Secrets Manager
# via a UC Service Credential named explicitly per environment (no Databricks
# secret scope sync needed).
# Dev and v4c workspaces do not set `datadog_secret_arn` and fall back to
# the Databricks secret scope (dbutils.secrets).
try:
    _datadog_secret_arn = spark.conf.get("datadog_secret_arn")
except Exception:
    _datadog_secret_arn = ""

try:
    _service_credential_name = spark.conf.get("service_credential_name") or None
except Exception:
    _service_credential_name = None

if _datadog_secret_arn:
    # Name the UC Service Credential explicitly — one credential per environment.
    _botocore_session = dbutils.credentials.getServiceCredentialsProvider(
        _service_credential_name
    )
    DD_API_KEY = get_secret_from_aws_secret_manager(
        secret_arn=_datadog_secret_arn,
        aws_region="us-east-1",
        botocore_session=_botocore_session,
    )
else:
    DD_API_KEY = get_secret_from_databricks_secret_manager(
        secret_scope="datadog",  # noqa: S106
        secret_key="api-key",  # noqa: S106
        dbutils=dbutils,
    )
DD_LOG_URL = "https://http-intake.logs.datadoghq.com/api/v2/logs"


@dp.on_event_hook(max_allowable_consecutive_failures=None)
def send_to_datadog(event: dict):
    """
    This is a custom hook for sending event logs to Datadog.
    To use it in a pipeline, just import this function and the hook will be registered
    automatically. After that, during pipeline execution, events will be sent to Datadog
    logs so you can see them in the Log Explorer.

    Each event is sent with the same
    payload structure, containing the full event data as a JSON string in the message
    field. In log explorer, you can filter logs by service (pipeline_id) to see events
    from a specific pipeline, or hostname (workspace_id) if you want to see all events
    from a workspace (like `ctl-dev`) or just use `ddsource:databricks` to see all
    Databricks events.

    For more information on event hooks, see:
    https://docs.databricks.com/aws/en/ldp/event-hooks
    """
    pipeline_id = f"pipeline_id:{event.get('origin', {}).get('pipeline_id')}"
    workspace_id = f"workspace_id:{event.get('origin', {}).get('org_id')}"

    # Optionally filter events, e.g. only failures or pipeline completion
    payload = {
        "message": json.dumps(event),
        "ddsource": "databricks",
        "service": "Alchemy",
        "pipeline_id": pipeline_id,
        "hostname": workspace_id,
        "env": env,
        "tags": [],
    }

    headers = {"Content-Type": "application/json", "DD-API-KEY": DD_API_KEY}
    resp = requests.post(DD_LOG_URL, headers=headers, json=[payload], timeout=15)
    resp.raise_for_status()
