# Real-Time Distributed Metrics Aggregation Pipeline

A production-grade distributed telemetry aggregation platform that processes real-time metrics from simulated nodes using WebSocket streaming, Redis message brokering, MongoDB time-series storage, anomaly detection, and alerting.

## 1. Project Overview

This system demonstrates a scalable streaming architecture capable of handling high-throughput telemetry ingestion, performing sliding-window aggregations, detecting anomalies (both hard thresholds and statistical spikes), and dispatching alerts in real time.

## 2. Distributed Architecture Diagram

```mermaid
graph TD
    Nodes[20+ Simulated Nodes] -->|WebSockets| Ingestion[Ingestion Service]
    Ingestion -->|Publishes| StreamRaw[Redis: telemetry_raw]
    StreamRaw -->|Consumes| Aggregator[Aggregation Service]
    StreamRaw -->|Consumes| Anomaly[Anomaly Service]
    Aggregator -->|Writes| Mongo[(MongoDB Time-Series)]
    Aggregator -->|Publishes| StreamAgg[Redis: telemetry_aggregated]
    Anomaly -->|Publishes Alerts| StreamAlerts[Redis: telemetry_alerts]
    StreamAlerts -->|Consumes| Alerting[Alerting Service]
    StreamAgg -->|Consumes| Dashboard[Dashboard Service]
    StreamAlerts -->|Consumes| Dashboard
    Dashboard -->|WebSockets| UI[Real-Time UI]
```

## 3. Streaming Data Flow

- **Ingestion**: Raw metrics (CPU, Memory, Latency, RPS) arrive via WebSockets and are published to `telemetry_raw` Redis stream.
- **Aggregation**: Batches are processed every 10 seconds. Means and percentiles are computed and pushed to `telemetry_aggregated`.
- **Anomaly Detection**: Evaluates raw metrics for threshold breaches and Z-score based latency spikes. Emits to `telemetry_alerts`.
- **Alerting**: Consumes alerts and simulates webhook dispatches.
- **Dashboard**: Aggregates data streams and visualizes them on a real-time web UI.

## 4. Service Responsibilities

- `ingestion-service`: Handles concurrent WebSocket connections, validates data, publishes to stream.
- `aggregation-service`: Stateful stream processing, computes sliding windows.
- `anomaly-service`: Statistical and threshold-based evaluation.
- `alerting-service`: Notification dispatcher.
- `dashboard-service`: REST API & Web UI provider.

## 5. MongoDB Time-Series Design

Telemetry history is stored in a MongoDB Time-Series Collection (`metrics`) optimized for sequential write throughput and time-based querying.
- `timeField`: timestamp
- `metaField`: node_id
- `granularity`: seconds

## 6. Fault-Tolerance Strategy

- **Message Durability**: Redis Streams retain messages until explicitly acknowledged (`XACK`) by consumer groups.
- **Service Isolation**: If a consumer (e.g., Anomaly) crashes, messages remain in the stream. Upon restart, it resumes from its last unacknowledged ID.
- **Retry Logic**: Simulators employ exponential backoff for reconnections.

## 7. Setup Instructions

Prerequisites:
- Docker and Docker Compose
- Python 3.11+ (for local scripts)

```bash
# Clone the repository
git clone <repo-url>
cd Realtime-metrics-aggregation

# Build and start the infrastructure
docker-compose up --build -d
```

## 8. Docker Deployment Guide

The `docker-compose.yml` file provisions the complete environment:
1. `redis` (Port 6379)
2. `mongodb` (Port 27017)
3. 5 Python Microservices
4. Ingestion is exposed on `8000`, Dashboard on `8001`.

Verify services:
```bash
docker-compose ps
docker-compose logs -f dashboard-service
```

## 9. API Documentation

### Ingestion Service
- `WS /ws/telemetry`: Connect to send JSON metrics payload.

### Dashboard Service
- `GET /`: View Dashboard UI.
- `WS /ws/dashboard`: Subscribe to live aggregated metrics and alerts.
- `GET /api/history`: Fetch recent aggregations from MongoDB.

## 10. Benchmark Results

To run the benchmark script:
```bash
python benchmarks/run_benchmarks.py
```
*Expected Results (Local Docker):*
- Ingestion Throughput: ~5,000+ msgs/sec
- End-to-End Latency: < 50ms

## 11. CI/CD Pipeline Overview

Configured via GitHub Actions (`.github/workflows/ci.yml`).
- Triggers on `push` and `pull_request` to `main`.
- Validates Python syntax using `flake8`.
- Executes unit tests with `pytest`.
- Verifies Docker Compose build integrity.

## 12. Future Scaling Strategy

- Swap Redis Streams for **Apache Kafka** to handle massive partitions and multi-datacenter replication.
- Introduce Kubernetes (K8s) for horizontal pod auto-scaling (HPA) of the `aggregation` and `anomaly` services based on Kafka consumer lag.
- Implement specialized TimescaleDB or ClickHouse for long-term analytical queries.
