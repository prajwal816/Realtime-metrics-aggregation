import redis.asyncio as redis
from shared.configs.settings import settings
import json

redis_client = redis.Redis(
    host=settings.REDIS_HOST,
    port=settings.REDIS_PORT,
    decode_responses=True
)

async def publish_to_stream(stream_name: str, payload: dict):
    # Flatten dict or serialize it
    # Redis streams expect key-value string pairs, so we serialize complex objects to JSON
    # or just send a single field 'data'
    await redis_client.xadd(stream_name, {"data": json.dumps(payload, default=str)})

async def ensure_stream_group(stream_name: str, group_name: str):
    try:
        await redis_client.xgroup_create(stream_name, group_name, mkstream=True)
    except redis.exceptions.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise
