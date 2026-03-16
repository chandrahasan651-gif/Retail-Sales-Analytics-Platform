"""Tests for PySpark ETL pipeline using pandas as a lightweight proxy."""
import numpy as np
import pandas as pd
import pytest
from app.ingestion.data_generator import generate_transactions, CATEGORIES, REGIONS


# ── Data generator tests ──────────────────────────────────────────────────────

def test_generate_transactions_shape():
    txns, stores, products = generate_transactions(n_stores=3, n_days=30, seed=0)
    assert len(txns) > 0
    assert len(stores) == 3
    assert len(products) == 500


def test_transactions_required_columns():
    txns, _, _ = generate_transactions(n_stores=2, n_days=7, seed=1)
    required = ["transaction_id", "store_id", "product_id", "category",
                "date", "revenue", "cost", "quantity", "is_return"]
    for col in required:
        assert col in txns.columns, f"Missing column: {col}"


def test_transaction_ids_unique():
    txns, _, _ = generate_transactions(n_stores=3, n_days=14, seed=2)
    assert txns["transaction_id"].nunique() == len(txns)


def test_store_tiers_valid():
    _, stores, _ = generate_transactions(n_stores=10, n_days=1, seed=3)
    assert set(stores["tier"].unique()).issubset({"high", "mid", "low"})


def test_regions_valid():
    txns, _, _ = generate_transactions(n_stores=5, n_days=7, seed=4)
    assert set(txns["region"].unique()).issubset(set(REGIONS))


def test_categories_valid():
    txns, _, _ = generate_transactions(n_stores=5, n_days=7, seed=5)
    assert set(txns["category"].unique()).issubset(set(CATEGORIES.keys()))


def test_revenue_non_zero():
    txns, _, _ = generate_transactions(n_stores=3, n_days=7, seed=6)
    non_return = txns[txns["is_return"] == 0]
    assert (non_return["revenue"] > 0).all()


def test_return_rate_realistic():
    txns, _, _ = generate_transactions(n_stores=5, n_days=30, seed=7)
    return_rate = txns["is_return"].mean()
    assert 0.01 < return_rate < 0.10, f"Unexpected return rate: {return_rate:.1%}"


def test_seasonal_multiplier():
    from app.ingestion.data_generator import _seasonal_multiplier
    import pandas as pd
    # December should be much higher than January
    dec = _seasonal_multiplier(pd.Timestamp("2023-12-15"))
    jan = _seasonal_multiplier(pd.Timestamp("2023-01-15"))
    assert dec > jan * 1.3, "December should have higher sales multiplier than January"


# ── Feature / aggregation tests ───────────────────────────────────────────────

def test_daily_aggregation():
    txns, _, _ = generate_transactions(n_stores=3, n_days=14, seed=8)
    txns["date"] = pd.to_datetime(txns["date"])
    daily = txns.groupby("date")["revenue"].sum()
    assert len(daily) == 14
    assert (daily > 0).all()


def test_store_kpi_aggregation():
    txns, stores, _ = generate_transactions(n_stores=5, n_days=30, seed=9)
    txns = txns[txns["is_return"] == 0]
    store_kpis = txns.groupby("store_id").agg(
        revenue=("revenue", "sum"),
        n_txns=("transaction_id", "count"),
    )
    assert len(store_kpis) == 5
    assert (store_kpis["revenue"] > 0).all()
