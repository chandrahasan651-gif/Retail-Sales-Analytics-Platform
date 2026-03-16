"""Tests for Prophet forecaster and anomaly detector."""
import numpy as np
import pandas as pd
import pytest
from app.utils.anomaly_detector import RetailAnomalyDetector, _z_score_flags, _iqr_flags


# ── Anomaly detector tests ────────────────────────────────────────────────────

def test_z_score_flags_normal():
    data = pd.Series(np.random.default_rng(0).normal(100, 10, 200))
    flags, z = _z_score_flags(data, threshold=3.0)
    assert flags.sum() < 10   # very few outliers in normal distribution


def test_z_score_flags_detects_spike():
    data = pd.Series([100.0] * 99 + [500.0])  # one obvious spike
    flags, z = _z_score_flags(data, threshold=3.0)
    assert flags.iloc[-1] == True


def test_iqr_flags_detects_outlier():
    data = pd.Series([50.0] * 98 + [500.0, 1.0])
    flags = _iqr_flags(data, k=1.5)
    assert flags.iloc[-2] == True  # spike
    assert flags.iloc[-1] == True  # drop


@pytest.fixture
def daily_store_df():
    rng = np.random.default_rng(42)
    n = 180
    dates  = pd.date_range("2023-01-01", periods=n, freq="D")
    stores = ["S001"] * n + ["S002"] * n
    dates2 = list(dates) * 2
    data = pd.DataFrame({
        "store_id": stores,
        "date":     dates2,
        "revenue":  list(rng.normal(10000, 500, n)) + list(rng.normal(7000, 400, n)),
        "n_transactions": list(rng.integers(80, 120, n)) + list(rng.integers(50, 90, n)),
    })
    # Inject obvious anomaly
    data.loc[0, "revenue"] = 50000.0   # massive spike for S001
    return data


def test_anomaly_detector_finds_spike(daily_store_df):
    detector = RetailAnomalyDetector(z_threshold=2.5)
    report   = detector.detect(daily_store_df)
    spikes   = [a for a in report.anomalies if a.direction == "spike"]
    assert len(spikes) >= 1


def test_anomaly_report_has_summary(daily_store_df):
    detector = RetailAnomalyDetector()
    report   = detector.detect(daily_store_df)
    assert report.total_days > 0
    assert 0 <= report.anomaly_rate <= 1


def test_anomaly_to_dataframe(daily_store_df):
    detector = RetailAnomalyDetector()
    report   = detector.detect(daily_store_df)
    df = detector.to_dataframe(report)
    if len(df):
        assert "store_id" in df.columns
        assert "z_score" in df.columns
        assert "severity" in df.columns


def test_severity_labels(daily_store_df):
    from app.utils.anomaly_detector import _severity
    assert _severity(6.0) == "critical"
    assert _severity(4.5) == "high"
    assert _severity(3.2) == "medium"


# ── Forecaster tests (no Prophet dependency needed for unit tests) ─────────────

def test_prepare_store_series():
    from app.forecasting.prophet_forecaster import _prepare_store_series
    txns = pd.DataFrame({
        "store_id": ["S001"] * 30 + ["S002"] * 30,
        "date":     list(pd.date_range("2023-01-01", periods=30)) * 2,
        "revenue":  np.random.default_rng(0).uniform(5000, 15000, 60),
    })
    series = _prepare_store_series(txns, "S001")
    assert "ds" in series.columns
    assert "y"  in series.columns
    assert len(series) == 30
    assert series["y"].isna().sum() == 0


def test_evaluate_forecast_metrics():
    from app.forecasting.prophet_forecaster import evaluate_forecast

    rng = np.random.default_rng(0)
    dates = pd.date_range("2023-06-01", periods=30)
    actuals  = pd.DataFrame({"ds": dates, "y": rng.uniform(8000, 12000, 30)})
    forecast = pd.DataFrame({
        "ds":          dates,
        "yhat":        actuals["y"] * rng.uniform(0.95, 1.05, 30),
        "yhat_lower":  actuals["y"] * 0.80,
        "yhat_upper":  actuals["y"] * 1.20,
    })

    metrics = evaluate_forecast(actuals, forecast, "S001")
    assert "mape"     in metrics
    assert "rmse"     in metrics
    assert "coverage" in metrics
    assert metrics["mape"] >= 0
    assert 0 <= metrics["coverage"] <= 100
