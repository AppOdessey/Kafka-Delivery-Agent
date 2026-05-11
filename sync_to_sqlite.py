"""
sync_to_sqlite.py – Consumes Kafka and syncs location data to SQLite
Run: python sync_to_sqlite.py
"""

import asyncio
import json
import sqlite3
import logging
from datetime import datetime

from aiokafka import AIOKafkaConsumer
from sqlalchemy import create_engine, Column, String, Float, Integer, DateTime, Text
from sqlalchemy.orm import sessionmaker, declarative_base

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "delivery-location"
KAFKA_GROUP = "sqlite-sync-group"
SQLITE_DB = "locations.db"

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

Base = declarative_base()


class LocationRecord(Base):
    __tablename__ = "locations"

    id = Column(Integer, primary_key=True, autoincrement=True)
    order_id = Column(String, nullable=False)
    partner_id = Column(String)
    lat = Column(Float)
    lng = Column(Float)
    speed_kmh = Column(Float)
    bearing = Column(Float)
    eta_minutes = Column(Integer)
    status = Column(String)
    timestamp = Column(DateTime, default=datetime.utcnow)
    raw_json = Column(Text)


engine = create_engine(f"sqlite:///{SQLITE_DB}", echo=False)
Session = sessionmaker(bind=engine)


def init_db():
    """Create table if not exists."""
    Base.metadata.create_all(engine)
    log.info(f"SQLite database initialized: {SQLITE_DB}")


async def consume_and_sync():
    """Consume Kafka messages and write to SQLite."""
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=KAFKA_GROUP,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode()),
    )
    await consumer.start()
    log.info(f"Kafka consumer started → topic: {KAFKA_TOPIC}")

    session = Session()
    count = 0

    try:
        async for msg in consumer:
            try:
                data = msg.value
                log.debug(f"Received: {data.get('order_id')} @ {data.get('lat')},{data.get('lng')}")

                record = LocationRecord(
                    order_id=data.get("order_id"),
                    partner_id=data.get("partner_id"),
                    lat=data.get("lat"),
                    lng=data.get("lng"),
                    speed_kmh=data.get("speed_kmh"),
                    bearing=data.get("bearing"),
                    eta_minutes=data.get("eta_minutes"),
                    status=data.get("status"),
                    timestamp=datetime.fromisoformat(data["timestamp"].replace("Z", "+00:00")),
                    raw_json=json.dumps(data),
                )
                session.add(record)
                session.commit()
                count += 1
                log.info(f"[{count}] Synced order {data.get('order_id')} to SQLite")

            except Exception as e:
                log.warning(f"Failed to process message: {e}")
    finally:
        await consumer.stop()
        session.close()


if __name__ == "__main__":
    init_db()
    asyncio.run(consume_and_sync())