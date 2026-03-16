"""
Sales Anomaly Detector — Z-score + IQR method.

Detects anomalous sales days at store and portfolio level:
  - Revenue spikes / drops outside expected range
  - Transaction count anomalies
  - Basket value outliers
  - Return rate spikes

All anomalies are scored and ranked by severity.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal

import numpy as np
import pandas as pd

from app.utils.logger import get_logger

logger = get_logger(__name__)

Z_THRESHOLD   = 3.0    # flag if |z-score| > 3
IQR_MULTIPLIER = 2.0   # flag if value outside (Q1 - k*IQR, Q3 + k*IQR)


@dataclass
class AnomalyRecord:
    date:           str
    store_id:       str
    metric:         str
    actual_value:   float
    expected_value: float
    z_score:        float
    severity:       str      # low | medium | high | critical
    direction:      str      # spike | drop


@dataclass
class AnomalyReport:
    anomalies:       list[AnomalyRecord] = field(default_factory=list)
    total_days:      int = 0
    anomaly_days:    int = 0
    anomaly_rate:    float = 0.0
    by_severity:     dict = field(default_factory=dict)
    by_metric:       dict = field(default_factory=dict)


def _z_score_flags(series: pd.Series, threshold: float = Z_THRESHOLD) -> pd.Series:
    """Return boolean mask of Z-score outliers."""
    mean  = series.mean()
    std   = series.std()
    if std == 0:
        return pd.Series(False, index=series.index)
    z = (series - mean) / std
    return z.abs() > threshold, z


def _iqr_flags(series: pd.Series, k: float = IQR_MULTIPLIER) -> pd.Series:
    """Return boolean mask of IQR outliers."""
    q1, q3 = series.quantile(0.25), series.quantile(0.75)
    iqr    = q3 - q1
    lower  = q1 - k * iqr
    upper  = q3 + k * iqr
    return (series < lower) | (series > upper)


def _severity(z_abs: float) -> str:
    if z_abs >= 5.0: return "critical"
    if z_abs >= 4.0: return "high"
    if z_abs >= 3.0: return "medium"
    return "low"


class RetailAnomalyDetector:
    """
    Detect anomalous sales patterns in retail transaction data.

    Usage:
        detector = RetailAnomalyDetector()
        report   = detector.detect(daily_df)
        anomalies_df = detector.to_dataframe(report)
    """

    def __init__(
        self,
        z_threshold:    float = Z_THRESHOLD,
        iqr_multiplier: float = IQR_MULTIPLIER,
        method:         Literal["zscore", "iqr", "both"] = "both",
    ):
        self.z_threshold    = z_threshold
        self.iqr_multiplier = iqr_multiplier
        self.method         = method

    def detect(
        self,
        df: pd.DataFrame,
        metrics: list[str] | None = None,
        store_col: str = "store_id",
        date_col:  str = "date",
    ) -> AnomalyReport:
        """
        Detect anomalies in daily metrics per store.

        Args:
            df:       DataFrame with store_id, date, and metric columns
            metrics:  Metric columns to check (default: revenue + transactions)

        Returns:
            AnomalyReport with all flagged records
        """
        if metrics is None:
            metrics = [
                c for c in ["revenue", "total_revenue", "n_transactions",
                             "avg_basket_value", "return_rate"]
                if c in df.columns
            ]

        report   = AnomalyReport()
        anomalies: list[AnomalyRecord] = []

        stores = df[store_col].unique() if store_col in df.columns else ["ALL"]

        for store in stores:
            store_df = df[df[store_col] == store] if store_col in df.columns else df

            for metric in metrics:
                if metric not in store_df.columns:
                    continue

                series = store_df.set_index(date_col)[metric].dropna()
                if len(series) < 14:
                    continue

                mean_val = float(series.mean())
                _, z_scores = _z_score_flags(series, self.z_threshold)
                z_flag  = z_scores.abs() > self.z_threshold
                iqr_flag = _iqr_flags(series, self.iqr_multiplier)

                if self.method == "zscore":
                    flag = z_flag
                elif self.method == "iqr":
                    flag = iqr_flag
                else:
                    flag = z_flag | iqr_flag

                for date_val in series.index[flag]:
                    actual    = float(series[date_val])
                    z_abs     = float(abs(z_scores[date_val]))
                    direction = "spike" if actual > mean_val else "drop"

                    anomalies.append(AnomalyRecord(
                        date=str(date_val),
                        store_id=str(store),
                        metric=metric,
                        actual_value=round(actual, 2),
                        expected_value=round(mean_val, 2),
                        z_score=round(float(z_scores[date_val]), 3),
                        severity=_severity(z_abs),
                        direction=direction,
                    ))

        report.anomalies    = sorted(anomalies, key=lambda a: abs(a.z_score), reverse=True)
        report.total_days   = len(df)
        report.anomaly_days = len({(a.date, a.store_id) for a in anomalies})
        report.anomaly_rate = round(report.anomaly_days / max(report.total_days, 1), 4)

        # Summaries
        report.by_severity = {
            sev: sum(1 for a in anomalies if a.severity == sev)
            for sev in ["critical", "high", "medium", "low"]
        }
        report.by_metric = {
            m: sum(1 for a in anomalies if a.metric == m)
            for m in metrics
        }

        logger.info("anomaly_detection_complete",
                    total_anomalies=len(anomalies),
                    anomaly_days=report.anomaly_days,
                    critical=report.by_severity.get("critical", 0))
        return report

    def to_dataframe(self, report: AnomalyReport) -> pd.DataFrame:
        """Convert AnomalyReport to a sorted DataFrame."""
        if not report.anomalies:
            return pd.DataFrame()
        rows = [
            {
                "date":           a.date,
                "store_id":       a.store_id,
                "metric":         a.metric,
                "actual_value":   a.actual_value,
                "expected_value": a.expected_value,
                "z_score":        a.z_score,
                "severity":       a.severity,
                "direction":      a.direction,
            }
            for a in report.anomalies
        ]
        return pd.DataFrame(rows).sort_values("z_score", key=abs, ascending=False)


def detect_from_csv(
    transactions_path: str = "data/sample/transactions.csv",
    output_path: str = "data/processed/anomalies.csv",
) -> AnomalyReport:
    """Convenience function: detect anomalies from raw transaction CSV."""
    df = pd.read_csv(transactions_path)
    df["date"] = pd.to_datetime(df["date"]).dt.date

    # Aggregate to daily store level
    daily = (
        df.groupby(["store_id", "date"])
        .agg(
            revenue=("revenue", "sum"),
            n_transactions=("transaction_id", "count"),
            avg_basket_value=("revenue", "mean"),
        )
        .reset_index()
    )

    detector = RetailAnomalyDetector()
    report   = detector.detect(daily)

    # Save results
    anomaly_df = detector.to_dataframe(report)
    if len(anomaly_df):
        from pathlib import Path
        Path(output_path).parent.mkdir(parents=True, exist_ok=True)
        anomaly_df.to_csv(output_path, index=False)
        logger.info("anomalies_saved", path=output_path, count=len(anomaly_df))

    return report
