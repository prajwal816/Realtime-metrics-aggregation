import pytest
from pydantic import ValidationError
from shared.schemas.telemetry import TelemetryPayload, AggregatedMetrics, Alert

def test_telemetry_payload_valid():
    payload = TelemetryPayload(
        node_id="node-1",
        cpu_usage=50.5,
        memory_usage=60.0,
        latency_ms=12.5,
        throughput_rps=500.0
    )
    assert payload.node_id == "node-1"
    assert payload.cpu_usage == 50.5

def test_telemetry_payload_invalid():
    with pytest.raises(ValidationError):
        TelemetryPayload(
            node_id="node-1",
            cpu_usage="invalid_string", # Invalid type
            memory_usage=60.0,
            latency_ms=12.5,
            throughput_rps=500.0
        )

def test_alert_schema():
    alert = Alert(
        alert_id="123",
        severity="CRITICAL",
        node_id="node-1",
        metric="cpu_usage",
        message="High CPU",
        value=95.0,
        threshold=90.0
    )
    assert alert.severity == "CRITICAL"
