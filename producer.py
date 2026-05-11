"""
producer.py  –  Simulates a delivery partner's mobile app
Run:  python producer.py

Publishes a new GPS coordinate every second along a fixed route,
keyed by order_id so Kafka routes the same order to the same partition.
"""

import asyncio
import json
import math
import random
import time
from datetime import datetime, timezone

from aiokafka import AIOKafkaProducer

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC     = "delivery-location"


# Simulated route: list of (lat, lng) waypoints (example: Kolkata area)
ROUTE = [
    (22.5726,  88.3639),   # start – Park Street
    (22.5744,  88.3601),
    (22.5762,  88.3567),
    (22.5780,  88.3534),
    (22.5798,  88.3498),
    (22.5812,  88.3462),
    (22.5830,  88.3425),   # end – Salt Lake
]


def interpolate_route(waypoints: list, steps_per_segment: int = 10):
    """Expand coarse waypoints into smooth fine-grained steps."""
    path = []
    for i in range(len(waypoints) - 1):
        lat1, lng1 = waypoints[i]
        lat2, lng2 = waypoints[i + 1]
        for s in range(steps_per_segment):
            t = s / steps_per_segment
            path.append((
                lat1 + (lat2 - lat1) * t,
                lng1 + (lng2 - lng1) * t,
            ))
    path.append(waypoints[-1])
    return path


def bearing_between(p1, p2):
    """Approximate compass bearing from p1 to p2 (degrees, 0=north)."""
    dlng = p2[1] - p1[1]
    x = math.cos(math.radians(p2[0])) * math.sin(math.radians(dlng))
    y = (math.cos(math.radians(p1[0])) * math.sin(math.radians(p2[0]))
         - math.sin(math.radians(p1[0])) * math.cos(math.radians(p2[0]))
         * math.cos(math.radians(dlng)))
    return (math.degrees(math.atan2(x, y)) + 360) % 360


async def run_partner(order_id: str, partner_id: str, delay_start: float = 0):
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v, default=str).encode(),
    )
    await producer.start()
    print(f"[{partner_id}] Producer started for order {order_id}")

    await asyncio.sleep(delay_start)

    route = interpolate_route(ROUTE, steps_per_segment=15)

    try:
        for idx, (lat, lng) in enumerate(route):
            # Add slight GPS noise to feel realistic
            lat += random.gauss(0, 0.00005)
            lng += random.gauss(0, 0.00005)

            brg = bearing_between(route[idx - 1], (lat, lng)) if idx > 0 else 0.0
            eta = max(0, int((len(route) - idx) * 1.5 / 60))   # rough minutes

            payload = {
                "order_id":   order_id,
                "partner_id": partner_id,
                "lat":        round(lat, 6),
                "lng":        round(lng, 6),
                "speed_kmh":  round(random.uniform(20, 35), 1),
                "bearing":    round(brg, 1),
                "eta_minutes": eta,
                "status":     "arrived" if idx == len(route) - 1 else "on_the_way",
                "timestamp":  datetime.now(timezone.utc).isoformat(),
            }

            await producer.send(
                KAFKA_TOPIC,
                key=order_id.encode(),      # same partition for same order
                value=payload,
            )
            print(f"[{partner_id}] Sent  lat={lat:.5f}  lng={lng:.5f}  ETA={eta}m")

            if payload["status"] == "arrived":
                print(f"[{partner_id}] Arrived at destination!")
                break

            await asyncio.sleep(1)          # one update per second
    finally:
        await producer.stop()
        print(f"[{partner_id}] Producer closed.")


async def main():
    # Simulate 3 delivery partners working concurrently
    await asyncio.gather(
        run_partner("ORDER-001", "PARTNER-A", delay_start=0),
        run_partner("ORDER-002", "PARTNER-B", delay_start=2),
        run_partner("ORDER-003", "PARTNER-C", delay_start=5),
    )


if __name__ == "__main__":
    asyncio.run(main())
