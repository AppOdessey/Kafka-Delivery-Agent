"""
check_kafka.py – Read messages directly from Kafka topic
Usage: python check_kafka.py

Shows raw messages in the 'delivery-location' topic.
"""

import asyncio
import json

from aiokafka import AIOKafkaConsumer

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "delivery-location"


async def consume():
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="kafka-checker",
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode()),
    )
    await consumer.start()
    print(f"📡 Listening to {KAFKA_TOPIC}... (Press Ctrl+C to stop)\n")

    try:
        count = 0
        async for msg in consumer:
            count += 1
            data = msg.value
            print(f"[{count}] Order: {data.get('order_id')} | "
                  f"Partner: {data.get('partner_id')} | "
                  f"Lat: {data.get('lat'):.5f}, Lng: {data.get('lng'):.5f} | "
                  f"Status: {data.get('status')}")
    except KeyboardInterrupt:
        print(f"\n📊 Total messages received: {count}")
    finally:
        await consumer.stop()


if __name__ == "__main__":
    asyncio.run(consume())