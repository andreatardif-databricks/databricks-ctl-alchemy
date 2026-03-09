"""Unit tests for the new monitoring module"""

import sys
import time
from pathlib import Path

# Ensure src in path
sys.path.insert(0, str(Path(__file__).parent.parent.parent / "src"))

from pipeline_framework.monitoring.metric import DatadogMetric
from pipeline_framework.monitoring.monitoring_client import MonitoringClient
from pipeline_framework.monitoring.operational_metric import OperationalMetric


class DummyResponse:
    def __init__(self, status_code):
        self.status_code = status_code

    def raise_for_status(self):
        if self.status_code >= 400:
            raise Exception(f"HTTP {self.status_code}")


def test_datadog_metric_to_json_default_timestamp():
    m = DatadogMetric("foo", 123.4, tags=["a:1"])
    js = m.to_json()
    assert js["metric"] == "foo"
    assert js["points"][0][1] == 123.4
    assert "a:1" in js["tags"]
    # timestamp should be close to now
    assert abs(js["points"][0][0] - time.time()) < 5


def test_monitoring_client_retry_and_success(monkeypatch):
    calls = []

    def fake_post(url, headers, json, timeout):
        calls.append(len(calls))
        # first two attempts return retryable codes, third succeeds
        status = 503 if len(calls) < 3 else 200
        return DummyResponse(status)

    monkeypatch.setattr("requests.post", fake_post)
    client = MonitoringClient(api_key="key")
    # should not raise
    client.push_metrics([DatadogMetric("m", 1, tags=[])])
    assert len(calls) == 3


def test_monitoring_client_retry_exhausted(monkeypatch, caplog):
    # always return retryable failure
    def bad_post(url, headers, json, timeout):
        return DummyResponse(504)

    monkeypatch.setattr("requests.post", bad_post)
    client = MonitoringClient(api_key="key")
    caplog.set_level("WARNING")
    client.push_metrics([DatadogMetric("m", 1, tags=[])])
    # should log a warning about failure
    assert "Failed to push metrics" in caplog.text


def test_monitoring_client_from_secret_scope_none(monkeypatch):
    # simulate secret manager failure
    monkeypatch.setattr(
        "utils.secret_manager.get_secret_from_databricks_secret_manager",
        lambda secret_scope, secret_key, dbutils: None,
    )
    client = MonitoringClient.from_secret_scope("scope", "key")
    assert client is None


def test_operational_metric_no_client():
    oms = OperationalMetric("tbl", labels={"x": "y"}, monitoring_client=None)
    with oms:
        oms.register_records_written(5)
        oms.register_processed_successfully()
    # metrics should accumulate
    assert any(m.name == "records_written" for m in oms.metrics)
    # send_metrics must not error and clear metrics
    oms.send_metrics()
    assert oms.metrics == []


def test_operational_metric_with_dummy_client():
    collected = []

    class DummyClient:
        def push_metrics(self, metrics):
            collected.extend(metrics)

    oms = OperationalMetric(
        "tbl", labels={"env": "dev"}, monitoring_client=DummyClient()
    )
    with oms:
        oms.register_records_written(7)
        oms.register_processed_failed()
    oms.send_metrics()
    assert any(m.name == "records_written" and m.value == 7 for m in collected)
    assert any(m.name == "table_process_failed" for m in collected)
