import asyncio
import websockets
import json
import time

async def benchmark(clients: int, messages_per_client: int):
    uri = "ws://localhost:8000/ws/telemetry"
    print(f"Starting benchmark: {clients} clients, {messages_per_client} msg/client")
    
    async def run_client(client_id):
        try:
            async with websockets.connect(uri) as ws:
                for i in range(messages_per_client):
                    payload = {
                        "node_id": f"bench-node-{client_id}",
                        "cpu_usage": 50.0,
                        "memory_usage": 50.0,
                        "latency_ms": 10.0,
                        "throughput_rps": 100.0
                    }
                    await ws.send(json.dumps(payload))
        except Exception as e:
            print(f"Client {client_id} error: {e}")

    start_time = time.time()
    tasks = [asyncio.create_task(run_client(i)) for i in range(clients)]
    await asyncio.gather(*tasks)
    end_time = time.time()
    
    duration = end_time - start_time
    total_messages = clients * messages_per_client
    throughput = total_messages / duration if duration > 0 else 0
    
    print(f"Sent {total_messages} messages in {duration:.2f} seconds.")
    print(f"Throughput: {throughput:.2f} msg/sec")

if __name__ == "__main__":
    # Wait for service to be up
    print("Ensure ingestion-service is running on port 8000")
    asyncio.run(benchmark(50, 100))
