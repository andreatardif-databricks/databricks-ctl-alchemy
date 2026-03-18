"""Unit tests for the new monitoring module"""

import json
import sys
import time
from pathlib import Path

# Ensure src in path
sys.path.insert(0, str(Path(__file__).parent.parent.parent / "src"))

from pipeline_framework.monitoring.metric import DatadogMetric
from pipeline_framework.monitoring.monitoring_client import MonitoringClient
from pipeline_framework.monitoring.operational_metric import OperationalMetric


class DummyResponse:
    def __init__(self, status_code, text: str = ""):
        self.status_code = status_code
        self.text = text

    def raise_for_status(self):
        if self.status_code >= 400:
            raise Exception(f"HTTP {self.status_code}")

    def json(self):
        try:
            return json.loads(self.text)
        except Exception:
            return {}


def test_datadog_metric_to_json_default_timestamp():
    # exercise new flat entry structure
    now = int(time.time())
    m = DatadogMetric(
        timestamp=now,
        service="S",
        env="E",
        workspace="W",
        duration=1.2,
        status="success",
    )
    js = m.to_json()
    assert js["timestamp"] == now
    assert js["service"] == "S"
    assert js["env"] == "E"
    assert js["workspace"] == "W"
    assert "records_written" not in js
    assert js["duration"] == 1.2
    assert js["status"] == "success"


def test_monitoring_client_retry_and_success(monkeypatch):
    calls = []

    def fake_post(url, headers, json, timeout):
        calls.append(len(calls))
        # first two attempts return retryable codes, third succeeds
        status = 503 if len(calls) < 3 else 200
        return DummyResponse(status)

    monkeypatch.setattr("requests.post", fake_post)
    client = MonitoringClient(api_key="key")
    # should not raise; use minimal log entry
    client.push_metrics([{"service": "Alchemy"}])
    assert len(calls) == 3


def test_monitoring_client_retry_exhausted(monkeypatch, caplog):
    # always return retryable failure; expect eventual exception
    def bad_post(url, headers, json, timeout):
        return DummyResponse(504)

    monkeypatch.setattr("requests.post", bad_post)
    client = MonitoringClient(api_key="key")
    caplog.set_level("WARNING")
    import pytest

    with pytest.raises(Exception) as excinfo:
        client.push_metrics([{"service": "Alchemy"}])
    assert "retryable status" in str(excinfo.value)
    assert "Failed to push metrics" in caplog.text


def test_monitoring_client_from_secret_scope_none(monkeypatch):
    # simulate secret manager failure should raise
    monkeypatch.setattr(
        "pipeline_framework.monitoring.monitoring_client.get_secret",
        lambda **kwargs: None,
    )
    import pytest

    with pytest.raises(RuntimeError):
        MonitoringClient.from_secret_scope("scope", "key")


def test_monitoring_client_from_secret_scope_aws(monkeypatch):
    # should resolve key from AWS when ARN is provided
    def fake_get_secret(**kwargs):
        assert kwargs.get("aws_secret_arn") == "arn:aws:secrets:123"
        # ensure optional fields are passed through
        assert kwargs.get("aws_region") == "us-east-1"
        return "aws-key"

    monkeypatch.setattr(
        "pipeline_framework.monitoring.monitoring_client.get_secret", fake_get_secret
    )

    client = MonitoringClient.from_secret_scope(
        datadog_secret_arn="arn:aws:secrets:123"
    )
    assert client.api_key == "aws-key"


def test_operational_metric_no_client():
    oms = OperationalMetric(
        "tbl", labels={"x": "y", "layer": "bronze"}, monitoring_client=None
    )
    with oms:
        oms.register_processed_successfully()
    # send_metrics must not error even if client is None
    oms.send_metrics()


def test_operational_metric_with_dummy_client():
    collected = []

    class DummyClient:
        def push_metrics(self, entries):
            collected.extend(entries)

    oms = OperationalMetric(
        "tbl",
        labels={
            "service": "S",
            "env": "dev",
            "workspace": "W",
            "layer": "bronze",
        },
        monitoring_client=DummyClient(),
    )
    with oms:
        oms.register_processed_failed()

    # should have exactly one log entry containing expected keys
    assert len(collected) == 1
    entry = collected[0]
    # records_written is no longer included in the payload
    assert entry["status"] == "failed"
    assert entry["service"] == "S"
    assert entry["env"] == "dev"
    assert entry["workspace"] == "W"
    assert entry["layer"] == "bronze"
    assert entry["table_name"] == "tbl"
    assert entry["ddsource"] == "databricks"


def test_push_metrics_includes_labels(monkeypatch, caplog):
    # intercept HTTP post to inspect payload
    captured = {}

    def fake_post(url, headers, json, timeout):
        captured["url"] = url
        captured["headers"] = headers
        captured["json"] = json
        return DummyResponse(200)

    monkeypatch.setattr("requests.post", fake_post)
    client = MonitoringClient(api_key="key")
    entry_template = {"service": "Alchemy", "foo": "bar"}
    client.push_metrics([entry_template])

    assert "url" in captured and captured["url"].endswith("/logs")
    payload = captured["json"]
    assert isinstance(payload, list)
    entry = payload[0]
    # should contain expected top level fields
    assert entry.get("service") == "Alchemy"
    # details may or may not be present depending on payload content
    assert entry.get("ddsource") == "databricks"


def test_monitoring_client_details_extraction(monkeypatch):
    captured = {}

    def fake_post(url, headers, json, timeout):
        captured["json"] = json
        return DummyResponse(200)

    monkeypatch.setattr("requests.post", fake_post)
    client = MonitoringClient(api_key="key")

    # include an extra field and an explicit details list
    entry = {"service": "S", "foo": "bar", "details": ["x:1"]}
    client.push_metrics([entry])
    payload = captured["json"]
    assert isinstance(payload, list)
    entry2 = payload[0]
    assert "details" in entry2
    # expected both inferred and explicit details
    assert "foo:bar" in entry2["details"]
    assert "x:1" in entry2["details"]
