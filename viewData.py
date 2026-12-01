import sqlite3

conn = sqlite3.connect("iot_data.db")
cursor = conn.cursor()

# 1. Total rows stored
cursor.execute("SELECT COUNT(*) FROM sensor_readings")
total = cursor.fetchone()[0]
print(f"Total Clean Readings Stored: {total}\n")

# 2. Average temperature & alert count per sensor (Great for Data Engineering demo!)
print("--- Sensor Summary ---")
cursor.execute("""
    SELECT 
        sensor_id, 
        COUNT(*) as readings, 
        ROUND(AVG(temperature), 2) as avg_temp,
        SUM(CASE WHEN status = 'HIGH_TEMP_ALERT' THEN 1 ELSE 0 END) as alerts
    FROM sensor_readings
    GROUP BY sensor_id
""")
for row in cursor.fetchall():
    print(f"{row[0]} | Count: {row[1]} | Avg Temp: {row[2]}°C | High Temp Alerts: {row[3]}")

# 3. View the 5 most recent rows
print("\n--- Latest 5 Stored Rows ---")
cursor.execute("SELECT * FROM sensor_readings ORDER BY id DESC LIMIT 5")
for row in cursor.fetchall():
    print(row)

conn.close()