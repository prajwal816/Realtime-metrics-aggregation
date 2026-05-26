import asyncio
import json
import uuid
from datetime import datetime
import numpy as np
from shared.configs.settings import settings
from shared.utils.logger import get_logger
from shared.utils.redis_client import redis_client, ensure_stream_group, publish_to_stream
from shared.schemas.telemetry import Alert

logger = get_logger("anomaly-service")

# Keep a recent history for Z-score calculation
history_buffer = {}
HISTORY_SIZE = 50

async def process_anomalies():
    group_name = "anomaly_group"
    consumer_name = "anomaly_1"
    
    await ensure_stream_group(settings.STREAM_RAW, group_name)
    
    logger.info("Starting anomaly detection loop.")
    while True:
        try:
            messages = await redis_client.xreadgroup(
                groupname=group_name,
                consumername=consumer_name,
                streams={settings.STREAM_RAW: ">"},
                count=50,
                block=1000
            )
            
            if not messages:
                continue
                
            for stream, msgs in messages:
                for msg_id, msg_data in msgs:
                    try:
                        payload_str = msg_data.get("data")
                        if not payload_str:
                            continue
                        payload = json.loads(payload_str)
                        node_id = payload["node_id"]
                        
                        # Hard thresholds
                        alerts_to_send = []
                        if payload["cpu_usage"] > settings.CPU_THRESHOLD:
                            alerts_to_send.append(Alert(
                                alert_id=str(uuid.uuid4()),
                                severity="CRITICAL",
                                node_id=node_id,
                                metric="cpu_usage",
                                message=f"CPU usage exceeded {settings.CPU_THRESHOLD}%",
                                value=payload["cpu_usage"],
                                threshold=settings.CPU_THRESHOLD
                            ))
                            
                        if payload["memory_usage"] > settings.MEM_THRESHOLD:
                            alerts_to_send.append(Alert(
                                alert_id=str(uuid.uuid4()),
                                severity="WARNING",
                                node_id=node_id,
                                metric="memory_usage",
                                message=f"Memory usage exceeded {settings.MEM_THRESHOLD}%",
                                value=payload["memory_usage"],
                                threshold=settings.MEM_THRESHOLD
                            ))

                        # Statistical anomaly (Z-score on latency)
                        if node_id not in history_buffer:
                            history_buffer[node_id] = []
                        
                        latency = payload["latency_ms"]
                        history = history_buffer[node_id]
                        
                        if len(history) >= 10:  # Need some data for std dev
                            mean_lat = np.mean(history)
                            std_lat = np.std(history)
                            if std_lat > 0:
                                z_score = (latency - mean_lat) / std_lat
                                if z_score > settings.Z_SCORE_THRESHOLD:
                                    alerts_to_send.append(Alert(
                                        alert_id=str(uuid.uuid4()),
                                        severity="CRITICAL",
                                        node_id=node_id,
                                        metric="latency_ms",
                                        message=f"Latency spike detected! Z-Score: {z_score:.2f}",
                                        value=latency,
                                        threshold=settings.Z_SCORE_THRESHOLD
                                    ))
                        
                        # Update history buffer
                        history.append(latency)
                        if len(history) > HISTORY_SIZE:
                            history.pop(0)

                        for alert in alerts_to_send:
                            logger.info(f"Anomaly detected: {alert.message}")
                            await publish_to_stream(settings.STREAM_ALERTS, alert.dict())

                    except Exception as e:
                        logger.error(f"Error processing anomaly message {msg_id}: {e}")
                    finally:
                        await redis_client.xack(settings.STREAM_RAW, group_name, msg_id)
        except Exception as e:
            logger.error(f"Anomaly stream read error: {e}")
            await asyncio.sleep(1)

async def main():
    await process_anomalies()

if __name__ == "__main__":
    asyncio.run(main())
