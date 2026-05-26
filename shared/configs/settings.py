import os
from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    REDIS_HOST: str = os.getenv("REDIS_HOST", "localhost")
    REDIS_PORT: int = int(os.getenv("REDIS_PORT", "6379"))
    
    MONGO_URI: str = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    MONGO_DB: str = os.getenv("MONGO_DB", "telemetry")
    
    # Streams
    STREAM_RAW: str = "telemetry_raw"
    STREAM_AGGREGATED: str = "telemetry_aggregated"
    STREAM_ALERTS: str = "telemetry_alerts"
    
    # Aggregation window in seconds
    AGGREGATION_WINDOW: int = int(os.getenv("AGGREGATION_WINDOW", "10"))
    
    # Anomaly settings
    CPU_THRESHOLD: float = float(os.getenv("CPU_THRESHOLD", "90.0"))
    MEM_THRESHOLD: float = float(os.getenv("MEM_THRESHOLD", "85.0"))
    Z_SCORE_THRESHOLD: float = float(os.getenv("Z_SCORE_THRESHOLD", "3.0"))
    
    class Config:
        env_file = ".env"

settings = Settings()
