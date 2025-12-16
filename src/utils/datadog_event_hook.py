import json

import requests
from pyspark import pipelines as dp

from utils.secret_manager import get_secret_from_aws_secret_manager

asm_datadog_api_key_arn = "arn:aws:secretsmanager:us-east-1:851725615284:secret:datadog/aws-sandbox-api-key-ISOWIQ"
# TODO: get ARN from environment variable (need to set in Github first)
DD_API_KEY = get_secret_from_aws_secret_manager(
    secret_arn=asm_datadog_api_key_arn, aws_region="us-east-1"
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
    # Send to Datadog logs intake
    resp = requests.post(DD_LOG_URL, headers=headers, json=[payload], timeout=15)
    resp.raise_for_status()
