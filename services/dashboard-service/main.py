import asyncio
import json
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
import os

from shared.configs.settings import settings
from shared.utils.logger import get_logger
from shared.utils.redis_client import redis_client
from shared.utils.mongo_client import db_manager

logger = get_logger("dashboard-service")

app = FastAPI(title="Dashboard Service")

# Setup static files directory
STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")
if not os.path.exists(STATIC_DIR):
    os.makedirs(STATIC_DIR)

app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

active_connections: set[WebSocket] = set()

@app.on_event("startup")
async def startup_event():
    await db_manager.connect()
    asyncio.create_task(broadcast_loop())

@app.on_event("shutdown")
async def shutdown_event():
    await db_manager.close()

async def broadcast_loop():
    last_agg_id = "$"
    last_alert_id = "$"
    
    logger.info("Starting dashboard broadcast loop.")
    while True:
        try:
            if not active_connections:
                await asyncio.sleep(1)
                continue
                
            messages = await redis_client.xread(
                streams={
                    settings.STREAM_AGGREGATED: last_agg_id,
                    settings.STREAM_ALERTS: last_alert_id
                },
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
                        
                        event_type = "aggregation" if stream == settings.STREAM_AGGREGATED else "alert"
                        
                        data_to_send = json.dumps({
                            "type": event_type,
                            "data": payload
                        })
                        
                        # Broadcast
                        disconnected = set()
                        for connection in active_connections:
                            try:
                                await connection.send_text(data_to_send)
                            except Exception:
                                disconnected.add(connection)
                                
                        for c in disconnected:
                            active_connections.remove(c)
                            
                        if stream == settings.STREAM_AGGREGATED:
                            last_agg_id = msg_id
                        else:
                            last_alert_id = msg_id
                            
                    except Exception as e:
                        logger.error(f"Error preparing broadcast: {e}")
                        
        except Exception as e:
            logger.error(f"Dashboard stream read error: {e}")
            await asyncio.sleep(1)

@app.websocket("/ws/dashboard")
async def websocket_dashboard(websocket: WebSocket):
    await websocket.accept()
    active_connections.add(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        active_connections.remove(websocket)

@app.get("/api/history")
async def get_history(limit: int = 100):
    # Fetch recent metrics from MongoDB
    try:
        cursor = db_manager.db["metrics"].find().sort("window_end", -1).limit(limit)
        results = await cursor.to_list(length=limit)
        for r in results:
            r["_id"] = str(r["_id"])
        return results
    except Exception as e:
        logger.error(f"Error fetching history: {e}")
        return []

@app.get("/")
async def get_ui():
    with open(os.path.join(STATIC_DIR, "index.html"), "r") as f:
        html = f.read()
    return HTMLResponse(html)
