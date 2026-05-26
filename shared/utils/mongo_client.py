from motor.motor_asyncio import AsyncIOMotorClient
from shared.configs.settings import settings

class MongoDB:
    client: AsyncIOMotorClient = None
    db = None

    @classmethod
    async def connect(cls):
        if cls.client is None:
            cls.client = AsyncIOMotorClient(settings.MONGO_URI)
            cls.db = cls.client[settings.MONGO_DB]
            
            # Ensure time-series collection is created
            collections = await cls.db.list_collection_names()
            if "metrics" not in collections:
                await cls.db.create_collection(
                    "metrics",
                    timeseries={
                        "timeField": "timestamp",
                        "metaField": "node_id",
                        "granularity": "seconds"
                    }
                )

    @classmethod
    async def close(cls):
        if cls.client:
            cls.client.close()

db_manager = MongoDB()
