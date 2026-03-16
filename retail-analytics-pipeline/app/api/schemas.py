"""
Pydantic v2 schemas for Retail Analytics KPI API.
"""
from __future__ import annotations
from datetime import date
from pydantic import BaseModel, Field


class DailyKPI(BaseModel):
    date:                    date
    total_revenue:           float
    total_transactions:      int
    avg_basket_value:        float
    total_units_sold:        int | None = None
    avg_margin_pct:          float | None = None
    revenue_vs_prev_day_pct: float | None = None


class StoreKPI(BaseModel):
    store_id:       str
    store_name:     str | None = None
    region:         str
    tier:           str
    total_revenue:  float
    n_transactions: int
    avg_basket_value: float
    revenue_7d:     float | None = None
    wow_growth_pct: float | None = None


class ForecastPoint(BaseModel):
    ds:          date
    yhat:        float
    yhat_lower:  float
    yhat_upper:  float
    is_forecast: bool


class ForecastResponse(BaseModel):
    store_id:    str
    horizon_days: int
    forecast:    list[ForecastPoint]
    mape:        float | None = None
    rmse:        float | None = None


class AnomalyOut(BaseModel):
    date:           date
    store_id:       str
    metric:         str
    actual_value:   float
    expected_value: float
    z_score:        float
    severity:       str
    direction:      str


class TopProduct(BaseModel):
    product_id:    str
    product_name:  str
    category:      str
    brand:         str | None = None
    total_revenue: float
    total_units:   int
    avg_margin_pct: float | None = None


class KPIQueryParams(BaseModel):
    start_date: date | None = None
    end_date:   date | None = None
    region:     str | None = None
    store_id:   str | None = None
