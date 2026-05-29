import asyncio
import json
import os
import threading
from contextlib import asynccontextmanager

from confluent_kafka import Consumer, KafkaError
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "topic.OdeBsmJson")

connected_clients: set[WebSocket] = set()
bsm_queue: asyncio.Queue = None


async def broadcaster():
    while True:
        vehicle = await bsm_queue.get()
        dead = set()
        for ws in list(connected_clients):
            try:
                await ws.send_json(vehicle)
            except Exception:
                dead.add(ws)
        for ws in dead:
            connected_clients.discard(ws)


def kafka_thread(queue: asyncio.Queue, loop: asyncio.AbstractEventLoop):
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BROKER,
        "group.id": "v2x-dashboard-py",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([KAFKA_TOPIC])
    print(f"Connected to Kafka at {KAFKA_BROKER}")
    print(f"Subscribed to {KAFKA_TOPIC}")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"Kafka error: {msg.error()}")
                continue

            try:
                bsm = json.loads(msg.value())
                core = (bsm.get("payload", {})
                           .get("data", {})
                           .get("value", {})
                           .get("BasicSafetyMessage", {})
                           .get("coreData", {}))

                if not core or core.get("lat") is None or core.get("long") is None:
                    continue

                vehicle = {
                    "id": core["id"],
                    "lat": core["lat"] / 10_000_000,
                    "lng": core["long"] / 10_000_000,
                }
                print(f"BSM id={vehicle['id']} lat={vehicle['lat']:.7f} lng={vehicle['lng']:.7f}")
                asyncio.run_coroutine_threadsafe(queue.put(vehicle), loop)
            except Exception as e:
                print(f"Failed to process BSM: {e}")
    finally:
        consumer.close()


@asynccontextmanager
async def lifespan(app: FastAPI):
    global bsm_queue
    loop = asyncio.get_running_loop()
    bsm_queue = asyncio.Queue()
    asyncio.create_task(broadcaster())
    threading.Thread(target=kafka_thread, args=(bsm_queue, loop), daemon=True).start()
    yield


app = FastAPI(lifespan=lifespan)


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    connected_clients.add(ws)
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        connected_clients.discard(ws)


@app.get("/")
async def serve_index():
    return FileResponse("public/index.html")
