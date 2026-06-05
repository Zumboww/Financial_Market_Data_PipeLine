"""
Fake Price Producer
===================
Generates synthetic gold / currency / crypto prices alongside the real
Nerkh API producer so the pipeline accumulates a large dataset quickly.

Produces to the same Redpanda topics with the identical message schema
so the Bronze / Silver / Gold layers process fake data transparently.

Usage
-----
    python services/fake_price_producer.py
"""

import random
import time
import json
import os
from datetime import datetime, timezone
from kafka import KafkaProducer

# Configuration
TOPIC_MAP = {
    "gold": "prices.gold",
    "currency": "prices.currency",
    "crypto": "prices.crypto",
}

# Initial state based on your seed data
SEED_DATA = {
    "gold": {"GOLD18K": 18629700, "SEKE_EMAMI": 186000000},
    "currency": {"USD": 169910, "EUR": 202670},
    "crypto": {"BTC": 13444841270, "ETH": 366970989}
}

# Stateful dictionary to track the "moving" price
last_prices = {cat: assets.copy() for cat, assets in SEED_DATA.items()}

VOLATILITY = 0.0015  # 0.15% max change per tick to keep it realistic
FETCH_INTERVAL = 2

def _generate_next_price(last_price: int) -> int:
    """Calculates next price using a Normal Distribution (Random Walk)."""
    change_pct = random.gauss(0, VOLATILITY)
    return max(1, int(last_price * (1 + change_pct)))

def _build_message(asset_name: str, current: int, category: str) -> dict:
    now = datetime.now(timezone.utc)
    return {
        "asset_name": asset_name,
        "category": category.capitalize(),
        "current_price": current,
        "min_1h": int(current * 0.99),
        "max_1h": int(current * 1.01),
        "min_12h": int(current * 0.95),
        "max_12h": int(current * 1.05),
        "change_1h_pct": round(random.uniform(-1, 1), 2),
        "change_12h_pct": round(random.uniform(-4, 4), 2),
        "timestamp": now.strftime("%Y-%m-%d %H:%M:%S"),
        "ingestion_ts": now.isoformat(),
        "source": "synthetic"  # Critical for downstream filtering
    }

def main():
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        acks=1, # Optimized for high-throughput synthetic data
        compression_type="gzip", 
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"[FakeProducer] Connected to {bootstrap}. Producing synthetic data...")

    try:
        while True:
            start_tick = time.time()
            count = 0
            
            for category, assets in last_prices.items():
                topic = TOPIC_MAP[category]
                for asset_name, price in assets.items():
                    # Update state
                    new_price = _generate_next_price(price)
                    last_prices[category][asset_name] = new_price
                    
                    # Send message
                    msg = _build_message(asset_name, new_price, category)
                    producer.send(topic=topic, key=asset_name, value=msg)
                    count += 1
            
            producer.flush()
            
            # Sync timing to maintain steady throughput
            elapsed = time.time() - start_tick
            time.sleep(max(0, FETCH_INTERVAL - elapsed))
            print(f"[{datetime.now().strftime('%H:%M:%S')}] Injected {count} records.")
            
    except KeyboardInterrupt:
        print("Stopping producer...")
    finally:
        producer.close()

if __name__ == "__main__":
    main()
