from pydantic import BaseModel, Field
from typing import Optional
from datetime import datetime

class TelemetryPayload(BaseModel):
    node_id: str
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    cpu_usage: float
    memory_usage: float
    latency_ms: float
    throughput_rps: float

class AggregatedMetrics(BaseModel):
    window_start: datetime
    window_end: datetime
    node_id: Optional[str] = None  # None if global aggregation
    avg_cpu: float
    p95_cpu: float
    avg_memory: float
    p95_memory: float
    avg_latency: float
    p95_latency: float
    total_throughput: float

class Alert(BaseModel):
    alert_id: str
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    severity: str  # INFO, WARNING, CRITICAL
    node_id: Optional[str] = None
    metric: str
    message: str
    value: float
    threshold: float
