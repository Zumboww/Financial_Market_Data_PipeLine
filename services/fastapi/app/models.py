from datetime import date, datetime
from pydantic import BaseModel


class LatestPrice(BaseModel):
    category: str
    asset_name: str
    latest_price: float
    latest_change_1h_pct: float
    latest_change_12h_pct: float
    source: str
    last_seen: datetime


class Candle(BaseModel):
    category: str
    asset_name: str
    candle_time: datetime
    open: float
    high: float
    low: float
    close: float
    tick_count: int


class Volatility(BaseModel):
    category: str
    asset_name: str
    window_start: datetime
    volatility: float
    avg_price: float
    sample_count: int


class TopMover(BaseModel):
    category: str
    asset_name: str
    current_price: float
    change_1h_pct: float
    source: str
    last_seen: datetime


class DailySummary(BaseModel):
    category: str
    asset_name: str
    day: date
    daily_low: float
    daily_high: float
    daily_avg: float
    daily_close: float
    tick_count: int


class PriceTick(BaseModel):
    asset_name: str
    category: str
    current_price: float
    min_1h: float
    max_1h: float
    min_12h: float
    max_12h: float
    change_1h_pct: float
    change_12h_pct: float
    spread_1h: float
    spread_12h: float
    volatility_ratio: float
    ingestion_delay_ms: float
    timestamp: datetime
    ingestion_ts: datetime
    source: str


class Health(BaseModel):
    status: str
    version: str
