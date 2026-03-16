"""
Synthetic POS Transaction Data Generator.

Generates realistic retail transaction data with:
  - Seasonal patterns (holiday spikes, weekly cycles)
  - Store-level variation (high/mid/low performers)
  - Product categories with different margin profiles
  - Returns and refunds (~3% of transactions)
  - Promotional lift periods

Run:
    python -m app.ingestion.data_generator
    python -m app.ingestion.data_generator --stores 50 --days 730 --out data/sample/
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

import numpy as np
import pandas as pd

RANDOM_SEED = 42


# ── Static reference data ─────────────────────────────────────────────────────

CATEGORIES = {
    "Electronics":   {"avg_price": 285.0,  "margin": 0.18, "weight": 0.12},
    "Clothing":      {"avg_price":  65.0,  "margin": 0.45, "weight": 0.20},
    "Groceries":     {"avg_price":  22.0,  "margin": 0.22, "weight": 0.30},
    "Home & Garden": {"avg_price":  95.0,  "margin": 0.35, "weight": 0.14},
    "Sports":        {"avg_price":  80.0,  "margin": 0.38, "weight": 0.10},
    "Beauty":        {"avg_price":  45.0,  "margin": 0.55, "weight": 0.08},
    "Toys":          {"avg_price":  38.0,  "margin": 0.40, "weight": 0.06},
}

REGIONS = ["Northeast", "Southeast", "Midwest", "Southwest", "West"]

PAYMENT_METHODS = ["credit_card", "debit_card", "cash", "mobile_pay", "gift_card"]
PAYMENT_WEIGHTS = [0.38,          0.30,         0.15,   0.12,         0.05]


def _seasonal_multiplier(date: pd.Timestamp) -> float:
    """Return a revenue multiplier based on seasonality."""
    month    = date.month
    day_week = date.dayofweek   # 0=Mon, 6=Sun
    day_year = date.dayofyear

    # Weekly cycle: weekends ~30% higher
    weekly = 1.0 + 0.30 * (day_week >= 5)

    # Monthly seasonality
    monthly_factors = {
        11: 1.45,  # November (Black Friday)
        12: 1.60,  # December (Christmas)
        1:  0.85,  # January (post-holiday dip)
        2:  0.90,  # February
        3:  1.05,
        4:  1.10,  # Spring
        5:  1.12,
        6:  1.08,
        7:  1.15,  # Summer
        8:  1.10,
        9:  1.05,
        10: 1.08,
    }
    monthly = monthly_factors.get(month, 1.0)

    # Holiday spikes (approximate)
    holiday_windows = [
        (range(329, 333), 2.2),   # Black Friday week (day ~329)
        (range(355, 366), 1.8),   # Christmas week
        (range(1, 4),    0.6),    # New Year's Day
    ]
    holiday = 1.0
    for days, mult in holiday_windows:
        if day_year in days:
            holiday = mult
            break

    return weekly * monthly * holiday


def generate_transactions(
    n_stores: int = 20,
    n_days:   int = 365,
    seed:     int = RANDOM_SEED,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """
    Generate POS transactions, store metadata, and product catalog.

    Returns:
        (transactions_df, stores_df, products_df)
    """
    rng = np.random.default_rng(seed)

    # ── Store metadata ────────────────────────────────────────────────────
    store_tiers = rng.choice(["high", "mid", "low"], n_stores, p=[0.25, 0.55, 0.20])
    tier_multipliers = {"high": 1.8, "mid": 1.0, "low": 0.55}

    stores = pd.DataFrame({
        "store_id":         [f"S{str(i).zfill(4)}" for i in range(n_stores)],
        "store_name":       [f"RetailHub Store {i:03d}" for i in range(n_stores)],
        "region":           rng.choice(REGIONS, n_stores),
        "tier":             store_tiers,
        "sq_footage":       rng.integers(3_000, 25_000, n_stores),
        "opened_year":      rng.integers(2008, 2022, n_stores),
        "has_cafe":         (rng.random(n_stores) > 0.6).astype(int),
        "online_pickup":    (rng.random(n_stores) > 0.4).astype(int),
    })

    # ── Product catalog ───────────────────────────────────────────────────
    n_products = 500
    cat_names  = list(CATEGORIES.keys())
    cat_weights = [CATEGORIES[c]["weight"] for c in cat_names]
    cat_assign  = rng.choice(cat_names, n_products, p=cat_weights)

    products = pd.DataFrame({
        "product_id":   [f"P{str(i).zfill(6)}" for i in range(n_products)],
        "product_name": [f"Product-{i:05d}" for i in range(n_products)],
        "category":     cat_assign,
        "unit_price":   [
            round(CATEGORIES[c]["avg_price"] * rng.uniform(0.5, 2.0), 2)
            for c in cat_assign
        ],
        "cost_price":   [
            round(CATEGORIES[c]["avg_price"] * rng.uniform(0.5, 2.0) *
                  (1 - CATEGORIES[c]["margin"]), 2)
            for c in cat_assign
        ],
        "brand":        rng.choice(["BrandA", "BrandB", "BrandC", "BrandD", "Private"], n_products),
        "is_active":    (rng.random(n_products) > 0.08).astype(int),
    })

    # ── Transactions ──────────────────────────────────────────────────────
    start_date = pd.Timestamp("2022-01-01")
    dates      = pd.date_range(start_date, periods=n_days, freq="D")

    all_txns: list[dict] = []
    txn_id = 0

    for store_idx, store_row in stores.iterrows():
        store_id  = store_row["store_id"]
        tier_mult = tier_multipliers[store_row["tier"]]

        for date in dates:
            seasonal  = _seasonal_multiplier(date)
            base_txns = int(rng.integers(80, 180) * tier_mult * seasonal)
            n_txns    = max(10, int(rng.normal(base_txns, base_txns * 0.1)))

            for _ in range(n_txns):
                # Pick a product weighted by category popularity
                product = products.sample(1, random_state=int(rng.integers(1e6))).iloc[0]
                qty      = int(rng.choice([1, 1, 1, 2, 2, 3, 4, 5], p=[0.45, 0.20, 0.10, 0.10, 0.07, 0.04, 0.02, 0.02]))
                price    = float(product["unit_price"])
                discount = round(float(rng.choice([0, 0, 0, 0.05, 0.10, 0.15, 0.20],
                                                   p=[0.60, 0.10, 0.05, 0.10, 0.07, 0.05, 0.03])), 2)
                revenue  = round(price * qty * (1 - discount), 2)
                is_return = int(rng.random() < 0.03)

                all_txns.append({
                    "transaction_id": f"T{str(txn_id).zfill(10)}",
                    "store_id":       store_id,
                    "product_id":     product["product_id"],
                    "category":       product["category"],
                    "date":           date.date(),
                    "timestamp":      date + pd.Timedelta(
                                        hours=int(rng.integers(8, 22)),
                                        minutes=int(rng.integers(0, 59))),
                    "quantity":       qty if not is_return else -qty,
                    "unit_price":     price,
                    "discount_pct":   discount,
                    "revenue":        revenue if not is_return else -revenue,
                    "cost":           round(float(product["cost_price"]) * qty, 2),
                    "payment_method": rng.choice(PAYMENT_METHODS, p=PAYMENT_WEIGHTS),
                    "is_return":      is_return,
                    "region":         store_row["region"],
                })
                txn_id += 1

    transactions = pd.DataFrame(all_txns)
    print(f"Generated {len(transactions):,} transactions | "
          f"{n_stores} stores | {n_days} days | "
          f"Revenue: ${transactions['revenue'].sum():,.0f}")
    return transactions, stores, products


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--stores", type=int, default=20)
    parser.add_argument("--days",   type=int, default=365)
    parser.add_argument("--out",    default="data/sample")
    args = parser.parse_args()

    txns, stores, products = generate_transactions(n_stores=args.stores, n_days=args.days)

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    txns.to_csv(out / "transactions.csv",  index=False)
    stores.to_csv(out / "stores.csv",      index=False)
    products.to_csv(out / "products.csv",  index=False)

    print(f"Saved to {out}/")
    print(f"  transactions.csv  {len(txns):>10,} rows")
    print(f"  stores.csv        {len(stores):>10,} rows")
    print(f"  products.csv      {len(products):>10,} rows")
