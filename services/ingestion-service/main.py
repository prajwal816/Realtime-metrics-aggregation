import asyncio
import json
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from shared.configs.settings import settings
from shared.schemas.telemetry import TelemetryPayload
from shared.utils.logger import get_logger
from shared.utils.redis_client import publish_to_stream
from pydantic import ValidationError

logger = get_logger("ingestion-service")

app = FastAPI(title="Ingestion Service")

@app.on_event("startup")
async def startup_event():
    logger.info("Ingestion Service starting up.")

@app.websocket("/ws/telemetry")
async def websocket_telemetry(websocket: WebSocket):
    await websocket.accept()
    logger.info("New WebSocket connection accepted.")
    try:
        while True:
            data = await websocket.receive_text()
            try:
                payload = json.loads(data)
                telemetry = TelemetryPayload(**payload)
                
                # Publish to Redis Stream
                await publish_to_stream(settings.STREAM_RAW, telemetry.dict())
                
            except json.JSONDecodeError:
                logger.error("Invalid JSON received.")
                await websocket.send_text("Error: Invalid JSON")
            except ValidationError as e:
                logger.error(f"Validation Error: {e}")
                await websocket.send_text(f"Error: {e}")
            except Exception as e:
                logger.error(f"Failed to publish to stream: {e}", exc_info=True)
                
    except WebSocketDisconnect:
        logger.info("WebSocket disconnected.")
    except Exception as e:
        logger.error(f"Unexpected WebSocket error: {e}", exc_info=True)

@app.get("/health")
async def health_check():
    return {"status": "ok", "service": "ingestion"}
