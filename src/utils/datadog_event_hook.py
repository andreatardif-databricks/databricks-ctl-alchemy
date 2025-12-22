import json

import requests
from databricks.sdk.runtime import dbutils
from pyspark import pipelines as dp

from utils.secret_manager import get_secret_from_databricks_secret_manager

DD_API_KEY = get_secret_from_databricks_secret_manager(
    secret_scope="datadog",  # noqa: S106
    secret_key="api-key",  # noqa: S106
    dbutils=dbutils,
)
DD_LOG_URL = "https://http-intake.logs.datadoghq.com/api/v2/logs"


@dp.on_event_hook(max_allowable_consecutive_failures=None)
def send_to_datadog(event: dict):
    pipeline_id = f"pipeline_id:{event.get('origin', {}).get('pipeline_id')}"
    workspace_id = f"workspace_id:{event.get('origin', {}).get('org_id')}"

    # Optionally filter events, e.g. only failures or pipeline completion
    payload = {
        "message": json.dumps(event),
        "ddsource": "databricks",
        "service": pipeline_id,
        "hostname": workspace_id,
        "tags": [],
    }

    headers = {"Content-Type": "application/json", "DD-API-KEY": DD_API_KEY}
    resp = requests.post(DD_LOG_URL, headers=headers, json=[payload], timeout=15)
    resp.raise_for_status()
