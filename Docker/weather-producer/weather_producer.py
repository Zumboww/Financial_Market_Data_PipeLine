import random
import time
import json
from datetime import datetime, timedelta
import os
from kafka import KafkaProducer

# -------- CONFIGURATION --------
CONFIG = {
    "mode": "random",  # "fixed", "random", or "unknown"
    "fixed_region": "Tehran",
    "sleep_seconds": int(os.getenv("SLEEP_SECONDS", 2)),
    "random_latlon_box": {
        "lat_min": -60.0,
        "lat_max": 70.0,
        "lon_min": -150.0,
        "lon_max": 160.0
    },
    "regions": [
        {"region": "Tehran", "lat": 35.6892, "lon": 51.3890},
        {"region": "Dubai", "lat": 25.2048, "lon": 55.2708},
        {"region": "London", "lat": 51.5074, "lon": -0.1278},
        {"region": "New York", "lat": 40.7128, "lon": -74.0060},
        {"region": "Tokyo", "lat": 35.6895, "lon": 139.6917},
        {"region": "Sydney", "lat": -33.8688, "lon": 151.2093}
    ]
}

# Redpanda Kafka config
KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "weather_raw")

# --------------------------------

def seasonal_temperature(base_temp, month):
    seasonal_factor = {
        12: -5, 1: -5, 2: -4,
        3: 0, 4: 4, 5: 7,
        6: 10, 7: 12, 8: 10,
        9: 6, 10: 3, 11: -1
    }
    return base_temp + seasonal_factor.get(month, 0)

def random_lat_lon():
    box = CONFIG["random_latlon_box"]
    return (
        round(random.uniform(box["lat_min"], box["lat_max"]), 4),
        round(random.uniform(box["lon_min"], box["lon_max"]), 4)
    )

def generate_weather_record(timestamp):
    if CONFIG["mode"] == "fixed":
        region_info = next((r for r in CONFIG["regions"] if r["region"] == CONFIG["fixed_region"]), None)
        if not region_info:
            raise ValueError("Fixed region not found")
    elif CONFIG["mode"] == "random":
        region_info = random.choice(CONFIG["regions"])
    else:  # unknown mode
        lat, lon = random_lat_lon()
        region_info = {"region": "Unknown", "lat": lat, "lon": lon}

    base_temp = random.uniform(-10, 35)
    temperature = round(seasonal_temperature(base_temp, timestamp.month), 1)
    humidity = random.randint(20, 100)
    wind_speed = round(random.uniform(0, 15), 1)

    p = random.random()
    if p < 0.05:
        weather = "Clear"
    elif p < 0.35:
        weather = "Cloudy"
    elif p < 0.7:
        weather = "Rain"
    elif p < 0.9:
        weather = "Storm"
    else:
        weather = "Snow"

    return {
        "timestamp": timestamp.strftime("%Y-%m-%d %H:%M:%S"),
        "region": region_info["region"],
        "latitude": region_info["lat"],
        "longitude": region_info["lon"],
        "temperature_c": temperature,
        "humidity_percent": humidity,
        "wind_speed_mps": wind_speed,
        "weather": weather
    }

def main():
    print(f"Connecting to Redpanda at {KAFKA_BROKER}...")
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    print(f"Producing to topic '{KAFKA_TOPIC}' every {CONFIG['sleep_seconds']} second(s)")

    current_time = datetime.now()
    while True:
        record = generate_weather_record(current_time)
        print(f"Sending: {json.dumps(record)}")
        producer.send(KAFKA_TOPIC, value=record)
        producer.flush()

        current_time += timedelta(hours=1)
        time.sleep(CONFIG["sleep_seconds"])

if __name__ == "__main__":
    main()