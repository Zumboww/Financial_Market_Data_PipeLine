import random
import time
import csv
import json
from datetime import datetime, timedelta

# -------- CONFIGURATION --------
CONFIG = {
    "mode": random.choice(["random","fixed", "unknown"]),  # "fixed" or "random"
    "fixed_region": "Tehran",
    "csv_output": "weather_data.csv",
    "sleep_seconds": 1,       # use 3600 for real hourly simulation
    "random_latlon_box": {    # random lat/lon within global bounding box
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
# --------------------------------


# --- Helper functions ---
def seasonal_temperature(base_temp, month):
    """Adjust temperature by month (northern hemisphere pattern)."""
    seasonal_factor = {
        12: -5, 1: -5, 2: -4,   # Winter
        3: 0, 4: +4, 5: +7,     # Spring
        6: +10, 7: +12, 8: +10, # Summer
        9: +6, 10: +3, 11: -1   # Fall
    }
    return base_temp + seasonal_factor.get(month, 0)

def random_lat_lon():
    """Generate random lat/lon within global bounds."""
    box = CONFIG["random_latlon_box"]
    return (
        round(random.uniform(box["lat_min"], box["lat_max"]), 4),
        round(random.uniform(box["lon_min"], box["lon_max"]), 4)
    )


def generate_weather_record(timestamp):
    # Pick region
    if CONFIG["mode"] == "fixed":
        region_info = next((r for r in CONFIG["regions"] if r["region"] == CONFIG["fixed_region"]), None)
        if not region_info:
            raise ValueError("Fixed region not found in region list.")
    elif CONFIG["mode"] == "random":
        region_info = random.choice(CONFIG["regions"])
    else:
        lat, lon = random_lat_lon()
        region_info = {"region": "Unknown", "lat": lat, "lon": lon}

    # --- Core weather generators ---
    base_temp = random.uniform(-10, 35)
    temperature = round(seasonal_temperature(base_temp, timestamp.month), 1)
    humidity = random.randint(20, 100)
    wind_speed = round(random.uniform(0, 15), 1)

    # Precipitation category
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


def log_to_csv(record, filename):
    file_exists = False
    try:
        with open(filename, "r"):
            file_exists = True
    except FileNotFoundError:
        pass

    with open(filename, "a", newline="") as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=record.keys())
        if not file_exists:
            writer.writeheader()
        writer.writerow(record)


def stream_weather_data():
    print("Starting full-featured unlimited hourly weather data stream…")
    current_time = datetime.now()

    while True:
        record = generate_weather_record(current_time)
        print(json.dumps(record, indent=2))

        # Save to CSV
        log_to_csv(record, CONFIG["csv_output"])

        # Advance hour
        current_time += timedelta(hours=1)
        time.sleep(CONFIG["sleep_seconds"])


if __name__ == "__main__":
    stream_weather_data()