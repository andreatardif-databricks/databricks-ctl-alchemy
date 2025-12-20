import json

import requests
from databricks.sdk.runtime import dbutils
from pyspark import pipelines as dp

DD_API_KEY = dbutils.secrets.get(scope="datadog", key="api-key")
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
    # Send to Datadog logs intake
    resp = requests.post(DD_LOG_URL, headers=headers, json=[payload], timeout=15)
    resp.raise_for_status()
