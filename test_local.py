"""
test_local.py – Run everything locally to test the feature
Usage: python test_local.py

Steps:
1. Start Kafka (via docker-compose)
2. Run sync_to_sqlite.py (background)
3. Run producer.py to generate fake data
4. Check SQLite for synced data
"""

import subprocess
import sys
import time
import sqlite3
import json

SQLITE_DB = "locations.db"


def check_kafka_running():
    """Check if Kafka is running."""
    try:
        result = subprocess.run(
            ["docker", "ps", "--filter", "name=kafka", "--format", "{{.Names}}"],
            capture_output=True, text=True
        )
        return "kafka" in result.stdout
    except FileNotFoundError:
        return False


def check_sqlite_data():
    """Query and display SQLite data."""
    try:
        conn = sqlite3.connect(SQLITE_DB)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()

        # Get all locations
        cur.execute("SELECT * FROM locations ORDER BY id DESC LIMIT 10")
        rows = cur.fetchall()

        if not rows:
            print("\n❌ No data in SQLite yet. Waiting for producer...")
            conn.close()
            return False

        print("\n" + "=" * 80)
        print("📍 Recent location records in SQLite:")
        print("=" * 80)
        for row in rows:
            print(f"  Order: {row['order_id']}")
            print(f"  Partner: {row['partner_id']}")
            print(f"  Location: ({row['lat']}, {row['lng']})")
            print(f"  Speed: {row['speed_kmh']} km/h | Bearing: {row['bearing']}°")
            print(f"  Status: {row['status']} | ETA: {row['eta_minutes']} min")
            print(f"  Time: {row['timestamp']}")
            print("-" * 40)

        # Summary by order
        cur.execute("SELECT order_id, COUNT(*) as cnt, MAX(timestamp) as last_update FROM locations GROUP BY order_id")
        summary = cur.fetchall()
        print("\n📊 Summary by order:")
        for s in summary:
            print(f"  {s['order_id']}: {s['cnt']} updates, last: {s['last_update']}")

        conn.close()
        return True
    except sqlite3.OperationalError:
        print("\n❌ Database not created yet. Run sync_to_sqlite.py first.")
        return False


def main():
    print("=" * 80)
    print("🧪 Local Test Suite for Kafka → SQLite Sync")
    print("=" * 80)

    # Step 1: Check Kafka
    print("\n1️⃣ Checking if Kafka is running...")
    if not check_kafka_running():
        print("   ⚠️ Kafka not running.")
        print("   Run: docker-compose up -d")
        print("   Then wait ~10 seconds for Kafka to be ready.")
        sys.exit(1)
    print("   ✅ Kafka is running")

    # Step 2: Check SQLite data
    print("\n2️⃣ Checking SQLite for synced data...")
    has_data = check_sqlite_data()

    if not has_data:
        print("\n📌 To test the full flow:")
        print("   1. Run: python sync_to_sqlite.py")
        print("   2. In another terminal: python producer.py")
        print("   3. Re-run this script to see results")
    else:
        print("\n✅ Test successful! Data is flowing from Kafka → SQLite")


if __name__ == "__main__":
    main()