import asyncio
import json
from datetime import datetime, timedelta
import numpy as np
from shared.configs.settings import settings
from shared.utils.logger import get_logger
from shared.utils.redis_client import redis_client, ensure_stream_group, publish_to_stream
from shared.utils.mongo_client import db_manager
from shared.schemas.telemetry import AggregatedMetrics

logger = get_logger("aggregation-service")

# Buffer structure: node_id -> { "cpu": [], "mem": [], "latency": [], "throughput": [] }
buffer_lock = asyncio.Lock()
metrics_buffer = {}

async def process_messages():
    group_name = "aggregation_group"
    consumer_name = "aggregator_1"
    
    await ensure_stream_group(settings.STREAM_RAW, group_name)
    
    logger.info("Starting message processing loop.")
    while True:
        try:
            # Read from stream
            messages = await redis_client.xreadgroup(
                groupname=group_name,
                consumername=consumer_name,
                streams={settings.STREAM_RAW: ">"},
                count=100,
                block=1000
            )
            
            if not messages:
                continue
                
            async with buffer_lock:
                for stream, msgs in messages:
                    for msg_id, msg_data in msgs:
                        try:
                            payload_str = msg_data.get("data")
                            if not payload_str:
                                continue
                            payload = json.loads(payload_str)
                            
                            node_id = payload["node_id"]
                            if node_id not in metrics_buffer:
                                metrics_buffer[node_id] = {"cpu": [], "mem": [], "latency": [], "throughput": []}
                                
                            metrics_buffer[node_id]["cpu"].append(payload["cpu_usage"])
                            metrics_buffer[node_id]["mem"].append(payload["memory_usage"])
                            metrics_buffer[node_id]["latency"].append(payload["latency_ms"])
                            metrics_buffer[node_id]["throughput"].append(payload["throughput_rps"])
                            
                        except Exception as e:
                            logger.error(f"Error processing message {msg_id}: {e}")
                        finally:
                            # Acknowledge message
                            await redis_client.xack(settings.STREAM_RAW, group_name, msg_id)
        except Exception as e:
            logger.error(f"Stream read error: {e}")
            await asyncio.sleep(1)

async def aggregate_metrics_loop():
    logger.info(f"Starting aggregation loop every {settings.AGGREGATION_WINDOW} seconds.")
    while True:
        await asyncio.sleep(settings.AGGREGATION_WINDOW)
        
        now = datetime.utcnow()
        window_start = now - timedelta(seconds=settings.AGGREGATION_WINDOW)
        
        async with buffer_lock:
            if not metrics_buffer:
                continue
                
            # Copy buffer for processing and clear original
            data_to_process = metrics_buffer.copy()
            metrics_buffer.clear()
            
        aggregations = []
        for node_id, data in data_to_process.items():
            if not data["cpu"]:
                continue
                
            agg = AggregatedMetrics(
                window_start=window_start,
                window_end=now,
                node_id=node_id,
                avg_cpu=float(np.mean(data["cpu"])),
                p95_cpu=float(np.percentile(data["cpu"], 95)),
                avg_memory=float(np.mean(data["mem"])),
                p95_memory=float(np.percentile(data["mem"], 95)),
                avg_latency=float(np.mean(data["latency"])),
                p95_latency=float(np.percentile(data["latency"], 95)),
                total_throughput=float(np.sum(data["throughput"]))
            )
            aggregations.append(agg)
            
            # Publish to aggregated stream
            await publish_to_stream(settings.STREAM_AGGREGATED, agg.dict())

        # Save to MongoDB time-series collection
        if aggregations:
            try:
                docs = [agg.dict() for agg in aggregations]
                # MongoDB expects datetime objects, Pydantic dict() provides them
                await db_manager.db["metrics"].insert_many(docs)
                logger.info(f"Aggregated and saved {len(aggregations)} node metrics to MongoDB.")
            except Exception as e:
                logger.error(f"Failed to save to MongoDB: {e}")

async def main():
    await db_manager.connect()
    try:
        await asyncio.gather(
            process_messages(),
            aggregate_metrics_loop()
        )
    finally:
        await db_manager.close()

if __name__ == "__main__":
    asyncio.run(main())
