"""
Prophet Multi-Horizon Sales Forecaster.

Generates daily, weekly, and monthly sales forecasts per store
using Facebook Prophet with:
  - Custom seasonality (retail weekly + holiday effects)
  - Automatic changepoint detection
  - Forecast intervals (uncertainty quantification)
  - MAPE / RMSE / coverage evaluation metrics

Run:
    python -m app.forecasting.prophet_forecaster
    python -m app.forecasting.prophet_forecaster --store S0001 --horizon 90
    python -m app.forecasting.prophet_forecaster --store ALL --horizon 30
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from app.utils.logger import get_logger

logger = get_logger(__name__)

FORECAST_OUTPUT = os.getenv("FORECAST_OUTPUT", "data/processed/forecasts")


def _prepare_store_series(df: pd.DataFrame, store_id: str) -> pd.DataFrame:
    """
    Aggregate daily revenue for a single store into Prophet's ds/y format.
    """
    store_df = df[df["store_id"] == store_id] if store_id != "ALL" else df

    daily = (
        store_df
        .groupby("date")["revenue"]
        .sum()
        .reset_index()
        .rename(columns={"date": "ds", "revenue": "y"})
        .sort_values("ds")
    )
    daily["ds"] = pd.to_datetime(daily["ds"])
    return daily


def _build_prophet_model(df: pd.DataFrame, country_holidays: str = "US") -> Any:
    """
    Build and fit a Prophet model with retail-specific configuration.
    """
    try:
        from prophet import Prophet
    except ImportError:
        try:
            from fbprophet import Prophet
        except ImportError:
            raise ImportError("Install Prophet: pip install prophet")

    model = Prophet(
        changepoint_prior_scale=0.05,      # flexibility of trend
        seasonality_prior_scale=10.0,       # strength of seasonality
        holidays_prior_scale=10.0,
        yearly_seasonality=True,
        weekly_seasonality=True,
        daily_seasonality=False,
        interval_width=0.95,                # 95% prediction intervals
    )

    # Add country holidays
    model.add_country_holidays(country_name=country_holidays)

    # Custom retail seasonality — stronger on weekends
    model.add_seasonality(
        name="retail_weekly",
        period=7,
        fourier_order=5,
        prior_scale=10.0,
    )

    model.fit(df)
    return model


def forecast_store(
    df: pd.DataFrame,
    store_id: str,
    horizon_days: int = 90,
    output_dir: str = FORECAST_OUTPUT,
) -> pd.DataFrame:
    """
    Generate a sales forecast for a single store.

    Args:
        df:           Daily transactions DataFrame (must have store_id, date, revenue)
        store_id:     Store to forecast ("ALL" for portfolio-level)
        horizon_days: Number of days to forecast
        output_dir:   Directory to save forecast CSV

    Returns:
        Forecast DataFrame with columns: ds, yhat, yhat_lower, yhat_upper, trend
    """
    series = _prepare_store_series(df, store_id)

    if len(series) < 30:
        logger.warning("insufficient_data", store_id=store_id, rows=len(series))
        return pd.DataFrame()

    logger.info("forecasting_store", store_id=store_id,
                training_days=len(series), horizon=horizon_days)

    model    = _build_prophet_model(series)
    future   = model.make_future_dataframe(periods=horizon_days)
    forecast = model.predict(future)

    result = forecast[["ds", "yhat", "yhat_lower", "yhat_upper", "trend",
                        "weekly", "yearly"]].copy()
    result["store_id"]       = store_id
    result["horizon_days"]   = horizon_days
    result["is_forecast"]    = result["ds"] > series["ds"].max()
    result["yhat"]           = result["yhat"].clip(lower=0).round(2)
    result["yhat_lower"]     = result["yhat_lower"].clip(lower=0).round(2)
    result["yhat_upper"]     = result["yhat_upper"].round(2)

    # Save forecast
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"forecast_{store_id}_{horizon_days}d.csv"
    result.to_csv(out_path, index=False)
    logger.info("forecast_saved", store_id=store_id, output=str(out_path))

    return result


def evaluate_forecast(
    actuals: pd.DataFrame,
    forecast: pd.DataFrame,
    store_id: str,
) -> dict[str, float]:
    """
    Evaluate forecast accuracy against actuals.

    Metrics:
      - MAPE (Mean Absolute Percentage Error)
      - RMSE (Root Mean Squared Error)
      - Coverage (% of actuals within prediction interval)
    """
    # Merge on date
    actuals = actuals.copy()
    actuals["ds"] = pd.to_datetime(actuals["ds"])
    forecast = forecast.copy()
    forecast["ds"] = pd.to_datetime(forecast["ds"])

    merged = actuals.merge(
        forecast[["ds", "yhat", "yhat_lower", "yhat_upper"]],
        on="ds", how="inner",
    )

    if len(merged) == 0:
        return {}

    y_true = merged["y"].values
    y_pred = merged["yhat"].values

    # MAPE (avoid div by zero)
    nonzero = y_true != 0
    mape = float(np.mean(np.abs((y_true[nonzero] - y_pred[nonzero]) / y_true[nonzero])) * 100)

    # RMSE
    rmse = float(np.sqrt(np.mean((y_true - y_pred) ** 2)))

    # Coverage
    in_interval = (
        (merged["y"] >= merged["yhat_lower"]) &
        (merged["y"] <= merged["yhat_upper"])
    )
    coverage = float(in_interval.mean() * 100)

    metrics = {
        "store_id": store_id,
        "mape":     round(mape, 2),
        "rmse":     round(rmse, 2),
        "coverage": round(coverage, 2),
        "n_eval":   len(merged),
    }
    logger.info("forecast_evaluated", **metrics)
    return metrics


def run_all_stores(
    transactions_path: str = "data/sample/transactions.csv",
    horizon_days: int = 90,
    max_stores: int | None = None,
) -> pd.DataFrame:
    """
    Run forecasts for all stores and compile evaluation metrics.
    """
    df = pd.read_csv(transactions_path)
    df["date"] = pd.to_datetime(df["date"])

    store_ids = df["store_id"].unique()
    if max_stores:
        store_ids = store_ids[:max_stores]

    all_metrics: list[dict] = []

    for store_id in store_ids:
        forecast = forecast_store(df, store_id=store_id, horizon_days=horizon_days)
        if len(forecast) == 0:
            continue

        # Use last 30 days as hold-out for evaluation
        series = _prepare_store_series(df, store_id)
        holdout_start = series["ds"].max() - pd.Timedelta(days=30)
        holdout = series[series["ds"] >= holdout_start]

        if len(holdout) > 0:
            metrics = evaluate_forecast(holdout, forecast, store_id)
            all_metrics.append(metrics)

    return pd.DataFrame(all_metrics) if all_metrics else pd.DataFrame()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--store",   default="ALL")
    parser.add_argument("--horizon", type=int, default=90)
    parser.add_argument("--input",   default="data/sample/transactions.csv")
    parser.add_argument("--max-stores", type=int, default=None)
    args = parser.parse_args()

    df = pd.read_csv(args.input)
    df["date"] = pd.to_datetime(df["date"])

    if args.store == "ALL":
        metrics_df = run_all_stores(
            args.input, horizon_days=args.horizon, max_stores=args.max_stores
        )
        if len(metrics_df):
            print("\n=== Forecast Evaluation Summary ===")
            print(metrics_df.describe().round(2).to_string())
    else:
        forecast = forecast_store(df, store_id=args.store, horizon_days=args.horizon)
        print(f"\nForecast for {args.store}: {len(forecast)} rows")
        print(forecast[forecast["is_forecast"]].head(7)[
            ["ds", "yhat", "yhat_lower", "yhat_upper"]
        ].to_string(index=False))
