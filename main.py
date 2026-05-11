"""
main.py  –  FastAPI + Kafka consumer + WebSocket broadcaster
Run:  uvicorn main:app --reload --port 8000
"""

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from typing import Dict, Set

from aiokafka import AIOKafkaConsumer
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware

from models import LocationBroadcast, LocationUpdate

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC     = "delivery-location"
KAFKA_GROUP     = "location-broadcast-group"

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)


# ── In-memory stores ──────────────────────────────────────────────────────────

# Latest known location per order_id
latest_locations: Dict[str, LocationBroadcast] = {}

# WebSocket connections keyed by order_id  →  set of connected clients
connections: Dict[str, Set[WebSocket]] = {}


# ── WebSocket connection manager ──────────────────────────────────────────────

class ConnectionManager:
    def subscribe(self, order_id: str, ws: WebSocket):
        connections.setdefault(order_id, set()).add(ws)
        log.info("WS subscribed  order=%s  total=%d", order_id, len(connections[order_id]))

    def unsubscribe(self, order_id: str, ws: WebSocket):
        if order_id in connections:
            connections[order_id].discard(ws)
            if not connections[order_id]:
                del connections[order_id]

    async def broadcast(self, order_id: str, payload: dict):
        dead: Set[WebSocket] = set()
        for ws in connections.get(order_id, set()):
            try:
                await ws.send_json(payload)
            except Exception:
                dead.add(ws)
        for ws in dead:
            self.unsubscribe(order_id, ws)


manager = ConnectionManager()


# ── Kafka consumer loop (runs as background task) ─────────────────────────────

async def consume_locations():
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=KAFKA_GROUP,
        auto_offset_reset="latest",
        value_deserializer=lambda v: json.loads(v.decode()),
    )
    await consumer.start()
    log.info("Kafka consumer started → topic: %s", KAFKA_TOPIC)

    try:
        async for msg in consumer:
            try:
                data = msg.value                            # already a dict
                loc  = LocationBroadcast(**data)
                latest_locations[loc.order_id] = loc       # cache latest position

                payload = loc.model_dump(mode="json")
                await manager.broadcast(loc.order_id, payload)

                log.debug("Broadcast  order=%s  lat=%.4f  lng=%.4f",
                          loc.order_id, loc.lat, loc.lng)
            except Exception as exc:
                log.warning("Bad message skipped: %s", exc)
    finally:
        await consumer.stop()


# ── App lifespan (start/stop background consumer) ─────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(consume_locations())
    yield
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass


# ── FastAPI app ───────────────────────────────────────────────────────────────

app = FastAPI(title="Zomato-style Live Tracking", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ── WebSocket  /ws/track/{order_id} ──────────────────────────────────────────

@app.websocket("/ws/track/{order_id}")
async def track_order(websocket: WebSocket, order_id: str):
    """
    Connect here to receive live location updates for a specific order.

    On connect:  sends last-known location immediately (if available).
    Ongoing:     sends every new location published by the delivery partner.
    """
    await websocket.accept()
    manager.subscribe(order_id, websocket)

    # Send cached last-known position immediately so the map doesn't start blank
    if order_id in latest_locations:
        await websocket.send_json(
            latest_locations[order_id].model_dump(mode="json")
        )

    try:
        # Keep the connection alive; client can send pings
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.unsubscribe(order_id, websocket)
        log.info("WS disconnected  order=%s", order_id)


# ── REST: get last-known location ─────────────────────────────────────────────

@app.get("/location/{order_id}", response_model=LocationBroadcast)
async def get_location(order_id: str):
    """Polling fallback – returns the last known position."""
    if order_id not in latest_locations:
        raise HTTPException(status_code=404, detail="No location found for this order")
    return latest_locations[order_id]


# ── REST: delivery partner pushes location via HTTP (alternative to SDK) ──────

@app.post("/location", status_code=202)
async def post_location(update: LocationUpdate):
    """
    Delivery-partner mobile app posts GPS here.
    This handler publishes straight to Kafka so the consumer loop picks it up.
    Use this when the partner app can't use the Kafka SDK directly.
    """
    from aiokafka import AIOKafkaProducer

    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode(),
    )
    await producer.start()
    try:
        await producer.send(
            KAFKA_TOPIC,
            key=update.order_id.encode(),        # partition by order_id
            value=update.model_dump(mode="json"),
        )
    finally:
        await producer.stop()

    return {"status": "queued", "order_id": update.order_id}


# ── Admin: list active orders ──────────────────────────────────────────────────

@app.get("/admin/active-orders")
async def active_orders():
    return {
        "tracked_orders": list(latest_locations.keys()),
        "live_ws_connections": {k: len(v) for k, v in connections.items()},
    }
