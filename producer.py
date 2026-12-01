import time
import random
from datetime import datetime
import redis

r = redis.Redis(host="localhost", port=6379, decode_responses=True)
STREAM_NAME = "iot_sensor_stream"

sensors = ["SENSOR_01", "SENSOR_02", "SENSOR_03", "SENSOR_04", "SENSOR_05"]

print("Starting IoT Sensor Producer...")

try:
    while True:
        sensor_id = random.choice(sensors)
        
        # Simulate occasional faulty sensor spike (10% chance)
        if random.random() < 0.10:
            temperature = -999.0
        else:
            temperature = round(random.uniform(20.0, 38.0), 2)
            
        humidity = round(random.uniform(40.0, 80.0), 2)
        timestamp = datetime.now().isoformat()

        payload = {
            "sensor_id": sensor_id,
            "temperature": temperature,
            "humidity": humidity,
            "timestamp": timestamp
        }

        # Push data to Redis Stream
        msg_id = r.xadd(STREAM_NAME, payload)
        print(f"Sent [{msg_id}] -> {payload}")
        
        time.sleep(0.5)

except KeyboardInterrupt:
    print("\nProducer stopped.")