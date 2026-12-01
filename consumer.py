import sqlite3
import redis

# 1. Connect to Redis
r = redis.Redis(host="localhost", port=6379, decode_responses=True)
STREAM_NAME = "iot_sensor_stream"
GROUP_NAME = "storage_group"
CONSUMER_NAME = "worker_1"

# Create Consumer Group (tracks which messages have been processed)
try:
    r.xgroup_create(STREAM_NAME, GROUP_NAME, id="0", mkstream=True)
except redis.exceptions.ResponseError:
    pass  # Group already exists

# 2. Setup SQLite Database & Table
conn = sqlite3.connect("iot_data.db")
cursor = conn.cursor()
cursor.execute("""
    CREATE TABLE IF NOT EXISTS sensor_readings (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        stream_msg_id TEXT UNIQUE,
        sensor_id TEXT,
        temperature REAL,
        humidity REAL,
        status TEXT,
        recorded_at TEXT
    )
""")
conn.commit()

print("Listening to Redis Stream and writing to SQLite... Press Ctrl+C to stop.")

try:
    while True:
        # Read new unread messages for this consumer group
        messages = r.xreadgroup(
            groupname=GROUP_NAME,
            consumername=CONSUMER_NAME,
            streams={STREAM_NAME: ">"},
            count=10,
            block=2000
        )

        if not messages:
            continue

        for stream, msg_list in messages:
            for msg_id, data in msg_list:
                temp = float(data["temperature"])
                humidity = float(data["humidity"])
                sensor_id = data["sensor_id"]
                timestamp = data["timestamp"]

                # Data Cleaning: Reject impossible temperatures
                if temp < -50 or temp > 100:
                    print(f"[DROPPED BAD DATA] {sensor_id}: temp={temp}")
                    r.xack(STREAM_NAME, GROUP_NAME, msg_id)
                    continue

                # Data Enrichment: Flag high temp alerts
                status = "HIGH_TEMP_ALERT" if temp > 34.0 else "NORMAL"

                # Insert into SQLite Database
                cursor.execute("""
                    INSERT OR IGNORE INTO sensor_readings 
                    (stream_msg_id, sensor_id, temperature, humidity, status, recorded_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                """, (msg_id, sensor_id, temp, humidity, status, timestamp))
                conn.commit()

                # Acknowledge message in Redis so it isn't processed twice
                r.xack(STREAM_NAME, GROUP_NAME, msg_id)
                print(f"[SAVED] {sensor_id} | {temp}°C | {status}")

except KeyboardInterrupt:
    print("\nConsumer stopped.")
finally:
    conn.close()