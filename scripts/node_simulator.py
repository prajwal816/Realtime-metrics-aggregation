import asyncio
import websockets
import json
import random
import uuid
import time
import argparse

async def simulate_node(node_id: str, uri: str, duration: int):
    # Base normal distributions
    base_cpu = random.uniform(20.0, 50.0)
    base_mem = random.uniform(30.0, 60.0)
    base_lat = random.uniform(10.0, 50.0)
    base_rps = random.uniform(100.0, 1000.0)

    start_time = time.time()
    
    while True:
        if duration > 0 and time.time() - start_time > duration:
            break
            
        try:
            async with websockets.connect(uri) as websocket:
                print(f"Node {node_id} connected.")
                while True:
                    if duration > 0 and time.time() - start_time > duration:
                        return
                        
                    # Inject anomaly probability 1%
                    anomaly = random.random() < 0.01
                    
                    cpu = base_cpu + random.gauss(0, 5)
                    mem = base_mem + random.gauss(0, 5)
                    lat = base_lat + random.gauss(0, 10)
                    
                    if anomaly:
                        anomaly_type = random.choice(["cpu", "mem", "lat"])
                        if anomaly_type == "cpu": cpu = random.uniform(92.0, 100.0)
                        if anomaly_type == "mem": mem = random.uniform(88.0, 100.0)
                        if anomaly_type == "lat": lat = random.uniform(300.0, 1000.0)
                        print(f"Node {node_id} injected {anomaly_type} anomaly.")
                    
                    payload = {
                        "node_id": node_id,
                        "cpu_usage": max(0, min(100, cpu)),
                        "memory_usage": max(0, min(100, mem)),
                        "latency_ms": max(0, lat),
                        "throughput_rps": max(0, base_rps + random.gauss(0, 50))
                    }
                    
                    await websocket.send(json.dumps(payload))
                    await asyncio.sleep(1)  # 1 message per second per node
                    
        except Exception as e:
            print(f"Node {node_id} connection error: {e}. Reconnecting in 5s...")
            await asyncio.sleep(5)

async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--nodes", type=int, default=20, help="Number of nodes")
    parser.add_argument("--uri", type=str, default="ws://localhost:8000/ws/telemetry", help="Ingestion WS URI")
    parser.add_argument("--duration", type=int, default=0, help="Duration in seconds (0=infinite)")
    args = parser.parse_args()

    print(f"Starting {args.nodes} simulated nodes targeting {args.uri}...")
    
    tasks = []
    for i in range(args.nodes):
        node_id = f"node-{uuid.uuid4().hex[:8]}"
        tasks.append(asyncio.create_task(simulate_node(node_id, args.uri, args.duration)))
        
    await asyncio.gather(*tasks)

if __name__ == "__main__":
    asyncio.run(main())
