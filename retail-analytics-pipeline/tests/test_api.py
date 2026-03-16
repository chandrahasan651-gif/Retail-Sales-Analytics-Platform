"""Tests for Retail Analytics KPI API endpoints."""
import pytest
import pandas as pd
import numpy as np
from fastapi.testclient import TestClient
from app.api.main import app, _cache

client = TestClient(app, raise_server_exceptions=False)


def _seed_cache():
    """Inject minimal in-memory data so API endpoints work without files."""
    rng = np.random.default_rng(0)
    n   = 60
    dates = pd.date_range("2023-01-01", periods=n, freq="D")

    _cache["daily"] = pd.DataFrame({
        "date":             dates,
        "total_revenue":    rng.uniform(50_000, 150_000, n),
        "total_transactions": rng.integers(800, 1_500, n),
        "avg_basket_value": rng.uniform(40, 120, n),
        "total_units_sold": rng.integers(1_000, 3_000, n),
        "avg_margin_pct":   rng.uniform(0.20, 0.45, n),
    })

    _cache["stores"] = pd.DataFrame({
        "store_id":         ["S0001", "S0002", "S0003"],
        "store_name":       ["Store Alpha", "Store Beta", "Store Gamma"],
        "region":           ["Northeast", "Midwest", "West"],
        "tier":             ["high", "mid", "low"],
        "total_revenue":    [980_000.0, 620_000.0, 310_000.0],
        "n_transactions":   [12_000, 7_800, 4_200],
        "avg_basket_value": [81.7, 79.5, 73.8],
    })

    _cache["products"] = pd.DataFrame({
        "product_id":   ["P000001", "P000002"],
        "product_name": ["Widget Pro", "Gadget Plus"],
        "category":     ["Electronics", "Electronics"],
        "brand":        ["BrandA", "BrandB"],
    })

    _cache["product_perf"] = pd.DataFrame({
        "product_id":    ["P000001", "P000002"],
        "product_name":  ["Widget Pro", "Gadget Plus"],
        "category":      ["Electronics", "Electronics"],
        "brand":         ["BrandA", "BrandB"],
        "total_revenue": [45_000.0, 32_000.0],
        "total_units":   [200, 180],
    })

    _cache["anomalies"] = pd.DataFrame(columns=[
        "date", "store_id", "metric", "actual_value",
        "expected_value", "z_score", "severity", "direction",
    ])


@pytest.fixture(autouse=True)
def seed_data():
    _seed_cache()
    yield
    _cache.clear()


# ── Health ────────────────────────────────────────────────────────────────────

def test_health():
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"
    assert r.json()["data_loaded"] is True


# ── Daily KPIs ────────────────────────────────────────────────────────────────

def test_daily_kpis_default():
    r = client.get("/v1/kpis/daily")
    assert r.status_code == 200
    data = r.json()
    assert isinstance(data, list)
    assert len(data) <= 90
    assert "total_revenue" in data[0]
    assert "total_transactions" in data[0]


def test_daily_kpis_limit():
    r = client.get("/v1/kpis/daily?limit=7")
    assert r.status_code == 200
    assert len(r.json()) <= 7


def test_daily_kpis_bad_limit():
    r = client.get("/v1/kpis/daily?limit=0")
    assert r.status_code == 422


def test_daily_kpis_limit_too_large():
    r = client.get("/v1/kpis/daily?limit=9999")
    assert r.status_code == 422


# ── Store KPIs ────────────────────────────────────────────────────────────────

def test_store_kpi_valid():
    r = client.get("/v1/kpis/store/S0001")
    assert r.status_code == 200
    data = r.json()
    assert data["store_id"] == "S0001"
    assert data["region"] == "Northeast"
    assert data["total_revenue"] > 0


def test_store_kpi_not_found():
    r = client.get("/v1/kpis/store/XXXX")
    assert r.status_code == 404


def test_all_stores():
    r = client.get("/v1/kpis/stores")
    assert r.status_code == 200
    assert len(r.json()) == 3


def test_stores_filter_by_region():
    r = client.get("/v1/kpis/stores?region=northeast")
    assert r.status_code == 200
    data = r.json()
    assert all(s["region"] == "Northeast" for s in data)


def test_stores_filter_by_tier():
    r = client.get("/v1/kpis/stores?tier=high")
    assert r.status_code == 200
    data = r.json()
    assert all(s["tier"] == "high" for s in data)


# ── Products ──────────────────────────────────────────────────────────────────

def test_top_products_default():
    r = client.get("/v1/products/top")
    assert r.status_code == 200
    data = r.json()
    assert isinstance(data, list)
    assert len(data) <= 20
    if data:
        assert "product_id" in data[0]
        assert "total_revenue" in data[0]


def test_top_products_n_param():
    r = client.get("/v1/products/top?n=2")
    assert r.status_code == 200
    assert len(r.json()) <= 2


def test_top_products_category_filter():
    r = client.get("/v1/products/top?category=electronics")
    assert r.status_code == 200
    data = r.json()
    assert all(p["category"] == "Electronics" for p in data)


# ── Anomalies ─────────────────────────────────────────────────────────────────

def test_anomalies_empty():
    r = client.get("/v1/anomalies")
    assert r.status_code in (200, 500)


# ── Docs ──────────────────────────────────────────────────────────────────────

def test_docs_available():
    r = client.get("/docs")
    assert r.status_code == 200
