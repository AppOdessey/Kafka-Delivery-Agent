# Kafka Fast API - Live Delivery Tracking

FastAPI + Kafka consumer with WebSocket broadcaster for real-time delivery location tracking.

## Quick Start

**1. Start Kafka** (if not already running):
```bash
docker-compose up -d
```
Wait ~10 seconds for Kafka to be ready.

**2. Install dependencies:**
```bash
pip install -r requirements.txt
```

**3. Run the SQLite sync consumer** (in one terminal - keeps running):
```bash
python sync_to_sqlite.py
```

**4. Run the producer** (in another terminal to generate fake data):
```bash
python producer.py
```

**5. Check the results:**
```bash
python test_local.py
```

## Available Scripts

| Script | Purpose |
|--------|---------|
| `producer.py` | Generates fake GPS data for 3 delivery orders |
| `sync_to_sqlite.py` | Consumes Kafka and writes to SQLite |
| `check_kafka.py` | Shows raw messages in Kafka topic |
| `test_local.py` | Verifies everything is working |

## What Each Does

- **producer.py** → Sends GPS coordinates to Kafka every second for 3 orders (ORDER-001, ORDER-002, ORDER-003)
- **sync_to_sqlite.py** → Reads from Kafka and stores in `locations.db` SQLite file
- **check_kafka.py** → Debug tool to see raw Kafka messages
- **test_local.py** → Shows the synced data in SQLite

## API Endpoints

- `GET /location/{order_id}` - Get last known location
- `POST /location` - Push location update
- `GET /ws/track/{order_id}` - WebSocket for live tracking
- `GET /admin/active-orders` - List active tracked orders