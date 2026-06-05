from datetime import date
from typing import Optional

from fastapi import FastAPI, Query

from app.config import settings
from app.database import get_client
from app.models import (
    Candle,
    DailySummary,
    Health,
    LatestPrice,
    PriceTick,
    TopMover,
    Volatility,
)

app = FastAPI(title=settings.app_name, version="1.0.0")


@app.get("/health", response_model=Health)
def health():
    return Health(status="ok", version="1.0.0")


@app.get("/api/v1/latest", response_model=list[LatestPrice])
def get_latest(category: Optional[str] = Query(None)):
    client = get_client()
    sql = "SELECT * FROM mv_latest_price"
    params = {}
    if category:
        sql += " WHERE category = {cat:String}"
        params = {"cat": category}
    sql += " ORDER BY category, asset_name"
    rows = client.query(sql, params).result_rows
    return [
        LatestPrice(
            category=r[0],
            asset_name=r[1],
            latest_price=r[2],
            latest_change_1h_pct=r[3],
            latest_change_12h_pct=r[4],
            source=r[5],
            last_seen=r[6],
        )
        for r in rows
    ]


@app.get("/api/v1/candles", response_model=list[Candle])
def get_candles(
    asset_name: Optional[str] = Query(None),
    category: Optional[str] = Query(None),
    since: Optional[str] = Query(None),
    limit: int = Query(100, le=5000),
):
    client = get_client()
    conditions: list[str] = []
    params: dict = {}
    if asset_name:
        conditions.append("asset_name = {asset:String}")
        params["asset"] = asset_name
    if category:
        conditions.append("category = {cat:String}")
        params["cat"] = category
    if since:
        conditions.append("candle_time >= {since:String}")
        params["since"] = since
    where = " WHERE " + " AND ".join(conditions) if conditions else ""
    sql = f"SELECT * FROM mv_candles_1m{where} ORDER BY candle_time DESC LIMIT {limit}"
    rows = client.query(sql, params).result_rows
    return [
        Candle(
            category=r[0],
            asset_name=r[1],
            candle_time=r[2],
            open=r[3],
            high=r[4],
            low=r[5],
            close=r[6],
            tick_count=r[7],
        )
        for r in rows
    ]


@app.get("/api/v1/volatility", response_model=list[Volatility])
def get_volatility(
    asset_name: Optional[str] = Query(None),
    category: Optional[str] = Query(None),
    limit: int = Query(100, le=5000),
):
    client = get_client()
    conditions: list[str] = []
    params: dict = {}
    if asset_name:
        conditions.append("asset_name = {asset:String}")
        params["asset"] = asset_name
    if category:
        conditions.append("category = {cat:String}")
        params["cat"] = category
    where = " WHERE " + " AND ".join(conditions) if conditions else ""
    sql = f"SELECT * FROM mv_volatility_5m{where} ORDER BY window_start DESC LIMIT {limit}"
    rows = client.query(sql, params).result_rows
    return [
        Volatility(
            category=r[0],
            asset_name=r[1],
            window_start=r[2],
            volatility=r[3],
            avg_price=r[4],
            sample_count=r[5],
        )
        for r in rows
    ]


@app.get("/api/v1/top-movers", response_model=list[TopMover])
def get_top_movers(
    category: Optional[str] = Query(None),
    order: str = Query("desc", pattern="^(asc|desc)$"),
):
    client = get_client()
    sql = "SELECT * FROM mv_top_movers"
    params = {}
    if category:
        sql += " WHERE category = {cat:String}"
        params["cat"] = category
    sql += f" ORDER BY change_1h_pct {order}"
    rows = client.query(sql, params).result_rows
    return [
        TopMover(
            category=r[0],
            asset_name=r[1],
            current_price=r[2],
            change_1h_pct=r[3],
            source=r[4],
            last_seen=r[5],
        )
        for r in rows
    ]


@app.get("/api/v1/daily-summary", response_model=list[DailySummary])
def get_daily_summary(
    asset_name: Optional[str] = Query(None),
    category: Optional[str] = Query(None),
    limit: int = Query(30, le=365),
):
    client = get_client()
    conditions: list[str] = []
    params: dict = {}
    if asset_name:
        conditions.append("asset_name = {asset:String}")
        params["asset"] = asset_name
    if category:
        conditions.append("category = {cat:String}")
        params["cat"] = category
    where = " WHERE " + " AND ".join(conditions) if conditions else ""
    sql = f"SELECT * FROM mv_daily_summary{where} ORDER BY day DESC LIMIT {limit}"
    rows = client.query(sql, params).result_rows
    return [
        DailySummary(
            category=r[0],
            asset_name=r[1],
            day=r[2],
            daily_low=r[3],
            daily_high=r[4],
            daily_avg=r[5],
            daily_close=r[6],
            tick_count=r[7],
        )
        for r in rows
    ]


@app.get("/api/v1/prices", response_model=list[PriceTick])
def get_prices(
    asset_name: Optional[str] = Query(None),
    category: Optional[str] = Query(None),
    since: Optional[str] = Query(None),
    limit: int = Query(100, le=5000),
):
    client = get_client()
    conditions: list[str] = []
    params: dict = {}
    if asset_name:
        conditions.append("asset_name = {asset:String}")
        params["asset"] = asset_name
    if category:
        conditions.append("category = {cat:String}")
        params["cat"] = category
    if since:
        conditions.append("timestamp >= {since:String}")
        params["since"] = since
    where = " WHERE " + " AND ".join(conditions) if conditions else ""
    sql = f"SELECT * FROM prices_tick{where} ORDER BY timestamp DESC LIMIT {limit}"
    rows = client.query(sql, params).result_rows
    return [
        PriceTick(
            asset_name=r[0],
            category=r[1],
            current_price=r[2],
            min_1h=r[3],
            max_1h=r[4],
            min_12h=r[5],
            max_12h=r[6],
            change_1h_pct=r[7],
            change_12h_pct=r[8],
            spread_1h=r[9],
            spread_12h=r[10],
            volatility_ratio=r[11],
            ingestion_delay_ms=r[12],
            timestamp=r[13],
            ingestion_ts=r[14],
            source=r[15],
        )
        for r in rows
    ]
