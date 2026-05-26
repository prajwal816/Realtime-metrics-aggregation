import asyncio
import json
from shared.configs.settings import settings
from shared.utils.logger import get_logger
from shared.utils.redis_client import redis_client, ensure_stream_group

logger = get_logger("alerting-service")

async def send_webhook(alert_data: dict):
    # Simulate sending a webhook
    severity = alert_data.get('severity')
    node_id = alert_data.get('node_id')
    message = alert_data.get('message')
    
    logger.info(f"--- DISPATCHING WEBHOOK ---")
    logger.info(f"SEVERITY: {severity}")
    logger.info(f"NODE: {node_id}")
    logger.info(f"DETAILS: {message}")
    logger.info(f"---------------------------")

async def process_alerts():
    group_name = "alerting_group"
    consumer_name = "alerting_1"
    
    await ensure_stream_group(settings.STREAM_ALERTS, group_name)
    
    logger.info("Starting alerting processing loop.")
    while True:
        try:
            messages = await redis_client.xreadgroup(
                groupname=group_name,
                consumername=consumer_name,
                streams={settings.STREAM_ALERTS: ">"},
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
                        alert_payload = json.loads(payload_str)
                        
                        await send_webhook(alert_payload)
                        
                    except Exception as e:
                        logger.error(f"Error processing alert message {msg_id}: {e}")
                    finally:
                        await redis_client.xack(settings.STREAM_ALERTS, group_name, msg_id)
        except Exception as e:
            logger.error(f"Alert stream read error: {e}")
            await asyncio.sleep(1)

async def main():
    await process_alerts()

if __name__ == "__main__":
    asyncio.run(main())
