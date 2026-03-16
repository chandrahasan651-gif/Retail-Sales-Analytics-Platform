"""
Retail Analytics KPI API — FastAPI Application.

Serves pre-computed KPIs, forecasts, and anomalies
for Power BI DirectQuery and dashboard consumption.
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import uvicorn
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware

from app.api.schemas import (
    DailyKPI, StoreKPI, ForecastResponse, ForecastPoint,
    AnomalyOut, TopProduct,
)
from app.utils.logger import get_logger

logger = get_logger(__name__)

DATA_DIR      = os.getenv("DATA_DIR", "data")
SAMPLE_DIR    = f"{DATA_DIR}/sample"
FORECAST_DIR  = f"{DATA_DIR}/processed/forecasts"
ANOMALY_FILE  = f"{DATA_DIR}/processed/anomalies.csv"

# In-memory cache of pre-aggregated data
_cache: dict = {}


def _load_data():
    """Load all data sources into memory cache on startup."""
    txn_path = Path(f"{SAMPLE_DIR}/transactions.csv")
    if txn_path.exists():
        df = pd.read_csv(txn_path)
        df["date"] = pd.to_datetime(df["date"])
        df = df[df["is_return"] == 0]  # exclude returns for KPIs

        # Daily KPIs
        _cache["daily"] = (
            df.groupby("date")
            .agg(
                total_revenue=("revenue", "sum"),
                total_transactions=("transaction_id", "count"),
                avg_basket_value=("revenue", "mean"),
                total_units_sold=("quantity", "sum"),
                avg_margin_pct=("revenue", lambda x: 0.30),  # simplified
            )
            .reset_index()
            .sort_values("date")
        )

        # Store KPIs
        stores_path = Path(f"{SAMPLE_DIR}/stores.csv")
        stores_df = pd.read_csv(stores_path) if stores_path.exists() else pd.DataFrame()

        store_agg = (
            df.groupby("store_id")
            .agg(
                total_revenue=("revenue", "sum"),
                n_transactions=("transaction_id", "count"),
                avg_basket_value=("revenue", "mean"),
            )
            .reset_index()
        )
        if len(stores_df):
            store_agg = store_agg.merge(
                stores_df[["store_id", "store_name", "region", "tier"]],
                on="store_id", how="left",
            )
        else:
            store_agg["store_name"] = store_agg["store_id"]
            store_agg["region"]     = "Unknown"
            store_agg["tier"]       = "mid"

        _cache["stores"] = store_agg

        # Products
        products_path = Path(f"{SAMPLE_DIR}/products.csv")
        _cache["products"] = pd.read_csv(products_path) if products_path.exists() else pd.DataFrame()

        # Product performance
        _cache["product_perf"] = (
            df.merge(_cache["products"][["product_id", "product_name", "category", "brand"]],
                     on="product_id", how="left")
            .groupby(["product_id", "product_name", "category", "brand"])
            .agg(total_revenue=("revenue", "sum"), total_units=("quantity", "sum"))
            .reset_index()
            .sort_values("total_revenue", ascending=False)
        )

        logger.info("data_loaded",
                    transactions=len(df),
                    stores=len(store_agg),
                    products=len(_cache.get("products", [])))
    else:
        logger.warning("no_data_found",
                        msg="Run: python -m app.ingestion.data_generator")

    # Anomalies
    anom_path = Path(ANOMALY_FILE)
    if anom_path.exists():
        _cache["anomalies"] = pd.read_csv(anom_path)
    else:
        _cache["anomalies"] = pd.DataFrame()


@asynccontextmanager
async def lifespan(app: FastAPI):
    _load_data()
    yield


app = FastAPI(
    title="Retail Analytics KPI API",
    description="Power BI-ready KPI endpoints for retail sales analytics.",
    version="1.0.0",
    lifespan=lifespan,
)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


@app.get("/health")
async def health():
    return {"status": "ok", "data_loaded": "daily" in _cache}


@app.get("/v1/kpis/daily", response_model=list[DailyKPI], tags=["kpis"])
async def daily_kpis(
    start_date: date = Query(default=None),
    end_date:   date = Query(default=None),
    limit:      int  = Query(default=90, ge=1, le=730),
):
    """Daily portfolio-level KPIs — revenue, transactions, basket size."""
    if "daily" not in _cache:
        raise HTTPException(503, "Data not loaded")

    df = _cache["daily"].copy()
    if start_date:
        df = df[df["date"] >= pd.Timestamp(start_date)]
    if end_date:
        df = df[df["date"] <= pd.Timestamp(end_date)]

    df = df.tail(limit)

    # Add day-over-day growth
    df["revenue_vs_prev_day_pct"] = (
        df["total_revenue"].pct_change() * 100
    ).round(2)

    return [
        DailyKPI(
            date=row["date"].date(),
            total_revenue=round(row["total_revenue"], 2),
            total_transactions=int(row["total_transactions"]),
            avg_basket_value=round(row["avg_basket_value"], 2),
            total_units_sold=int(row.get("total_units_sold", 0)),
            revenue_vs_prev_day_pct=row.get("revenue_vs_prev_day_pct"),
        )
        for _, row in df.iterrows()
    ]


@app.get("/v1/kpis/store/{store_id}", response_model=StoreKPI, tags=["kpis"])
async def store_kpi(store_id: str):
    """KPIs for a single store."""
    if "stores" not in _cache:
        raise HTTPException(503, "Data not loaded")

    df = _cache["stores"]
    row = df[df["store_id"] == store_id]
    if len(row) == 0:
        raise HTTPException(404, f"Store {store_id} not found")

    r = row.iloc[0]
    return StoreKPI(
        store_id=r["store_id"],
        store_name=r.get("store_name"),
        region=r.get("region", "Unknown"),
        tier=r.get("tier", "mid"),
        total_revenue=round(float(r["total_revenue"]), 2),
        n_transactions=int(r["n_transactions"]),
        avg_basket_value=round(float(r["avg_basket_value"]), 2),
    )


@app.get("/v1/kpis/stores", response_model=list[StoreKPI], tags=["kpis"])
async def all_store_kpis(
    region: str = Query(default=None),
    tier:   str = Query(default=None),
):
    """All store KPIs, optionally filtered by region or tier."""
    if "stores" not in _cache:
        raise HTTPException(503, "Data not loaded")

    df = _cache["stores"].copy()
    if region:
        df = df[df["region"].str.lower() == region.lower()]
    if tier:
        df = df[df["tier"].str.lower() == tier.lower()]

    return [
        StoreKPI(
            store_id=r["store_id"],
            store_name=r.get("store_name"),
            region=r.get("region", "Unknown"),
            tier=r.get("tier", "mid"),
            total_revenue=round(float(r["total_revenue"]), 2),
            n_transactions=int(r["n_transactions"]),
            avg_basket_value=round(float(r["avg_basket_value"]), 2),
        )
        for _, r in df.iterrows()
    ]


@app.get("/v1/forecast/{store_id}", response_model=ForecastResponse, tags=["forecasting"])
async def get_forecast(store_id: str, horizon: int = Query(default=30, ge=7, le=365)):
    """Return saved Prophet forecast for a store. Generates on-the-fly if not cached."""
    forecast_path = Path(FORECAST_DIR) / f"forecast_{store_id}_{horizon}d.csv"

    if forecast_path.exists():
        df = pd.read_csv(forecast_path)
    else:
        # Generate on-the-fly for the request
        txn_path = Path(f"{SAMPLE_DIR}/transactions.csv")
        if not txn_path.exists():
            raise HTTPException(503, "Transaction data not found")
        try:
            from app.forecasting.prophet_forecaster import forecast_store
            txns = pd.read_csv(txn_path)
            txns["date"] = pd.to_datetime(txns["date"])
            df = forecast_store(txns, store_id=store_id, horizon_days=horizon,
                                output_dir=FORECAST_DIR)
        except Exception as exc:
            raise HTTPException(500, f"Forecast generation failed: {exc}")

    if len(df) == 0:
        raise HTTPException(404, f"No forecast available for store {store_id}")

    points = [
        ForecastPoint(
            ds=pd.Timestamp(row["ds"]).date(),
            yhat=float(row["yhat"]),
            yhat_lower=float(row["yhat_lower"]),
            yhat_upper=float(row["yhat_upper"]),
            is_forecast=bool(row.get("is_forecast", False)),
        )
        for _, row in df.tail(horizon + 30).iterrows()
    ]

    return ForecastResponse(
        store_id=store_id,
        horizon_days=horizon,
        forecast=points,
    )


@app.get("/v1/anomalies", response_model=list[AnomalyOut], tags=["monitoring"])
async def get_anomalies(
    severity: str = Query(default=None),
    store_id: str = Query(default=None),
    limit:    int = Query(default=50, ge=1, le=500),
):
    """Return detected sales anomalies, sorted by severity."""
    df = _cache.get("anomalies", pd.DataFrame())

    if len(df) == 0:
        # Run detection on the fly
        from app.utils.anomaly_detector import detect_from_csv
        txn_path = f"{SAMPLE_DIR}/transactions.csv"
        try:
            report = detect_from_csv(txn_path, ANOMALY_FILE)
            from app.utils.anomaly_detector import RetailAnomalyDetector
            df = RetailAnomalyDetector().to_dataframe(report)
            _cache["anomalies"] = df
        except Exception as exc:
            raise HTTPException(500, f"Anomaly detection failed: {exc}")

    if severity:
        df = df[df["severity"] == severity.lower()]
    if store_id:
        df = df[df["store_id"] == store_id]

    return [
        AnomalyOut(
            date=pd.Timestamp(r["date"]).date(),
            store_id=r["store_id"],
            metric=r["metric"],
            actual_value=float(r["actual_value"]),
            expected_value=float(r["expected_value"]),
            z_score=float(r["z_score"]),
            severity=r["severity"],
            direction=r["direction"],
        )
        for _, r in df.head(limit).iterrows()
    ]


@app.get("/v1/products/top", response_model=list[TopProduct], tags=["products"])
async def top_products(
    n:        int = Query(default=20, ge=1, le=100),
    category: str = Query(default=None),
):
    """Top N products by revenue."""
    if "product_perf" not in _cache:
        raise HTTPException(503, "Data not loaded")

    df = _cache["product_perf"].copy()
    if category:
        df = df[df["category"].str.lower() == category.lower()]

    return [
        TopProduct(
            product_id=r["product_id"],
            product_name=r.get("product_name", r["product_id"]),
            category=r.get("category", "Unknown"),
            brand=r.get("brand"),
            total_revenue=round(float(r["total_revenue"]), 2),
            total_units=int(r["total_units"]),
        )
        for _, r in df.head(n).iterrows()
    ]


if __name__ == "__main__":
    uvicorn.run("app.api.main:app", host="0.0.0.0", port=8000, reload=True)
