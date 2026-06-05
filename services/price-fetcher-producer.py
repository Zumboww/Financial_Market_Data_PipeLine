"""
Price Fetcher — Kafka Producer
================================
Fetches market prices from the Nerkh API and produces them to Redpanda topics.

Each category (gold, currency, crypto) is routed to its own topic with:
  - Key-based partitioning (asset_name) → ordering guarantees per asset
  - Idempotent producer → exactly-once semantics to Kafka
  - Dead-letter topic for failed messages
  - Prometheus /metrics endpoint for observability
  - Structured JSON logging
  - Graceful shutdown on SIGTERM / SIGINT
"""

from __future__ import annotations

import json
import os
import signal
import sys
import time
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from typing import Any, Dict, List, Optional
from types import FrameType

import requests
import structlog
from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import KafkaError
from prometheus_client import Counter, Histogram, Gauge, start_http_server

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

CATEGORY_TOPIC_MAP: Dict[str, str] = {
    "gold": "prices.gold",
    "currency": "prices.currency",
    "crypto": "prices.crypto",
}

DLQ_TOPIC = "prices.dlq"

# Prometheus metrics
METRIC_MESSAGES_PRODUCED = Counter(
    "producer_messages_total",
    "Messages produced to Kafka",
    ["topic", "category"],
)
METRIC_MESSAGES_FAILED = Counter(
    "producer_messages_failed_total",
    "Messages that failed to produce",
    ["topic", "category", "reason"],
)
METRIC_FETCH_DURATION = Histogram(
    "producer_fetch_duration_seconds",
    "Duration of API fetch calls",
    buckets=[0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0],
)
METRIC_PRODUCE_DURATION = Histogram(
    "producer_produce_duration_seconds",
    "Duration of Kafka produce calls",
    buckets=[0.01, 0.05, 0.1, 0.5, 1.0],
)
METRIC_LAST_FETCH_TS = Gauge(
    "producer_last_fetch_timestamp_seconds",
    "Unix timestamp of the last successful API fetch",
)
METRIC_ASSETS_PER_CATEGORY = Gauge(
    "producer_assets_per_category",
    "Number of assets fetched per category",
    ["category"],
)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------


@dataclass
class Config:
    api_url: str
    api_key: str
    kafka_bootstrap_servers: str
    kafka_batch_size: int = 16384
    kafka_linger_ms: int = 100
    kafka_compression_type: str = "gzip"
    fetch_interval_seconds: int = 300
    prometheus_port: int = 8000
    log_level: str = "INFO"
    log_file: Optional[str] = None

    @classmethod
    def from_env(cls) -> "Config":
        load_dotenv()
        return cls(
            api_url=os.getenv("API_URL", ""),
            api_key=os.getenv("API_KEY", ""),
            kafka_bootstrap_servers=os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
            ),
            fetch_interval_seconds=int(os.getenv("FETCH_INTERVAL_SECONDS", "300")),
            prometheus_port=int(os.getenv("PRODUCER_METRICS_PORT", "8000")),
            log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
            log_file=os.getenv("LOG_FILE"),
        )


# ---------------------------------------------------------------------------
# Structured logging setup
# ---------------------------------------------------------------------------


def setup_logging(cfg: Config) -> None:
    processors = [
        structlog.stdlib.add_log_level,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.dev.ConsoleRenderer()
        if sys.stderr.isatty()
        else structlog.processors.JSONRenderer(),
    ]

    structlog.configure(
        processors=processors,
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=True,
    )


log: structlog.stdlib.BoundLogger = structlog.get_logger()


# ---------------------------------------------------------------------------
# API Client
# ---------------------------------------------------------------------------


class NerkhAPIClient:
    """Thin client for the Nerkh market-price API."""

    def __init__(self, api_url: str, api_key: str) -> None:
        self._api_url = api_url
        self._session = requests.Session()
        self._session.headers.update(
            {
                "Content-Type": "application/json",
                "Authorization": f"Bearer {api_key}",
            }
        )
        # Mount adapters with connection pooling
        adapter = requests.adapters.HTTPAdapter(
            pool_connections=10, pool_maxsize=20, max_retries=3
        )
        self._session.mount("https://", adapter)
        self._session.mount("http://", adapter)

    def fetch(self) -> Dict[str, Any]:
        resp = self._session.get(self._api_url, timeout=30)
        resp.raise_for_status()
        return resp.json()


# ---------------------------------------------------------------------------
# Message builder
# ---------------------------------------------------------------------------


def build_messages(raw: Dict[str, Any]) -> Dict[str, List[Dict[str, Any]]]:
    """
    Flatten the nested API response into per-category message lists.

    Returns
    -------
    messages_by_category : dict
        e.g. {"gold": [{"asset_name": "...", "current_price": ..., ...}, ...],
              "currency": [...],
              "crypto": [...]}
    """
    messages_by_category: Dict[str, List[Dict[str, Any]]] = {}
    root = raw.get("data", {})

    for category_key, topic_name in CATEGORY_TOPIC_MAP.items():
        items = root.get(category_key, {})
        messages: List[Dict[str, Any]] = []
        ingestion_ts = datetime.now(timezone.utc).isoformat()

        for asset_name, asset_data in items.items():
            try:
                current = int(asset_data.get("current", 0))
                min_1h = int(asset_data["min"].get("1hour", 0))
                max_1h = int(asset_data["max"].get("1hour", 0))
                min_12h = int(asset_data["min"].get("12hour", 0))
                max_12h = int(asset_data["max"].get("12hour", 0))
            except (ValueError, TypeError, KeyError) as exc:
                log.warning("failed to parse asset", asset=asset_name, error=str(exc))
                continue

            change_1h = _range_position(current, min_1h, max_1h)
            change_12h = _range_position(current, min_12h, max_12h)

            messages.append(
                {
                    "asset_name": asset_name,
                    "category": category_key.capitalize(),
                    "current_price": current,
                    "min_1h": min_1h,
                    "max_1h": max_1h,
                    "min_12h": min_12h,
                    "max_12h": max_12h,
                    "change_1h_pct": round(change_1h, 2),
                    "change_12h_pct": round(change_12h, 2),
                    "timestamp": asset_data.get("update", ""),
                    "ingestion_ts": ingestion_ts,
                    "source": "nerkh_api",
                }
            )

        messages_by_category[category_key] = messages

    return messages_by_category


def _range_position(current: int, lo: int, hi: int) -> float:
    """Where does *current* sit inside [lo, hi]?  Returns 0–100."""
    span = hi - lo
    if span == 0:
        return 0.0
    return ((current - lo) / span) * 100.0


# ---------------------------------------------------------------------------
# Kafka Producer
# ---------------------------------------------------------------------------


class PriceKafkaProducer:
    """Wraps the ``kafka-python`` producer with delivery-report callbacks."""

    def __init__(self, bootstrap_servers: str, **extra_conf: Any) -> None:
        self._log = log.bind(component="kafka_producer")
        conf = {
            "bootstrap_servers": bootstrap_servers,
            "acks": "all",
            "enable_idempotence": True,
            "compression_type": "gzip",
            "batch_size": 16384,
            "linger_ms": 100,
            "retries": 5,
            "max_in_flight_requests_per_connection": 1,
            "key_serializer": lambda k: k.encode("utf-8") if k else None,
            "value_serializer": lambda v: json.dumps(v).encode("utf-8"),
        }
        conf.update(extra_conf)
        self._producer = KafkaProducer(**conf)
        self._closed = False

    def send(
        self, topic: str, key: str, value: Dict[str, Any], category: str
    ) -> None:
        future = self._producer.send(topic=topic, key=key, value=value)
        future.add_callback(self._on_success, topic, category)
        future.add_errback(self._on_error, topic, category)

    def flush(self) -> None:
        self._producer.flush()

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._producer.flush()
            self._producer.close()

    # ------------------------------------------------------------------
    # Callbacks
    # ------------------------------------------------------------------

    def _on_success(self, record_metadata: Any, topic: str, category: str) -> None:
        METRIC_MESSAGES_PRODUCED.labels(topic=topic, category=category).inc()

    def _on_error(
        self, exc: Exception, topic: str, category: str
    ) -> None:
        self._log.error("produce failed", topic=topic, category=category, error=str(exc))
        METRIC_MESSAGES_FAILED.labels(
            topic=topic, category=category, reason=type(exc).__name__
        ).inc()


# ---------------------------------------------------------------------------
# Main orchestrator
# ---------------------------------------------------------------------------


class PricePipelineOrchestrator:
    """Orchestrates the fetch–produce cycle with health-check and shutdown."""

    def __init__(self, config: Config) -> None:
        self._cfg = config
        self._log = log.bind(component="orchestrator")
        self._api_client = NerkhAPIClient(config.api_url, config.api_key)
        self._producer = PriceKafkaProducer(config.kafka_bootstrap_servers)
        self._shutdown_requested = False
        self._metrics_server_started = False

        # Wire up signal handlers
        signal.signal(signal.SIGINT, self._handle_signal)
        signal.signal(signal.SIGTERM, self._handle_signal)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def run_forever(self) -> None:
        self._start_metrics_server()
        self._log.info(
            "pipeline started",
            fetch_interval_sec=self._cfg.fetch_interval_seconds,
            prometheus_port=self._cfg.prometheus_port,
        )

        while not self._shutdown_requested:
            try:
                self._fetch_and_produce()
            except Exception:
                self._log.exception("fetch-produce cycle failed")
            self._drain_and_wait()

        self._shutdown()

    # ------------------------------------------------------------------
    # Core logic
    # ------------------------------------------------------------------

    def _fetch_and_produce(self) -> None:
        # 1. Fetch
        with METRIC_FETCH_DURATION.time():
            raw = self._api_client.fetch()

        METRIC_LAST_FETCH_TS.set(time.time())

        # 2. Build messages
        messages_by_category = build_messages(raw)

        for cat_key, messages in messages_by_category.items():
            METRIC_ASSETS_PER_CATEGORY.labels(category=cat_key).set(len(messages))
            topic = CATEGORY_TOPIC_MAP[cat_key]

            for msg in messages:
                # 3. Produce (key = asset_name → ordering guarantee)
                with METRIC_PRODUCE_DURATION.time():
                    try:
                        self._producer.send(
                            topic=topic,
                            key=msg["asset_name"],
                            value=msg,
                            category=cat_key,
                        )
                    except Exception:
                        self._log.exception(
                            "send failed, routing to DLQ",
                            topic=topic,
                            asset=msg["asset_name"],
                        )
                        self._producer.send(
                            topic=DLQ_TOPIC,
                            key=msg["asset_name"],
                            value={"original_message": msg, "error": str(sys.exc_info()[1])},
                            category="dlq",
                        )
                        METRIC_MESSAGES_FAILED.labels(
                            topic=topic, category=cat_key, reason="producer_exception"
                        ).inc()

        self._log.info(
            "cycle complete",
            categories={k: len(v) for k, v in messages_by_category.items()},
        )

    # ------------------------------------------------------------------
    # Housekeeping
    # ------------------------------------------------------------------

    def _drain_and_wait(self) -> None:
        self._producer.flush()
        # Sleep in short intervals so we can catch signals promptly
        for _ in range(self._cfg.fetch_interval_seconds):
            if self._shutdown_requested:
                break
            time.sleep(1)

    def _start_metrics_server(self) -> None:
        if not self._metrics_server_started:
            start_http_server(self._cfg.prometheus_port)
            self._metrics_server_started = True
            self._log.info("prometheus metrics server started", port=self._cfg.prometheus_port)

    # ------------------------------------------------------------------
    # Shutdown
    # ------------------------------------------------------------------

    def _handle_signal(self, signum: int, frame: Optional[FrameType]) -> None:
        self._log.info("signal received, shutting down gracefully", signal=signum)
        self._shutdown_requested = True

    def _shutdown(self) -> None:
        self._log.info("shutting down producer")
        self._producer.close()
        self._log.info("producer closed. goodbye.")


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

def main() -> None:
    cfg = Config.from_env()
    setup_logging(cfg)

    if not cfg.api_url or not cfg.api_key:
        log.error("API_URL and API_KEY must be set in .env")
        sys.exit(1)

    orchestrator = PricePipelineOrchestrator(cfg)
    orchestrator.run_forever()


if __name__ == "__main__":
    main()
