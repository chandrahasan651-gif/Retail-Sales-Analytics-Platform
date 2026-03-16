# 🛒 Retail Sales Analytics Pipeline

> Production-grade end-to-end data engineering platform for retail analytics — PySpark ingestion, Kafka streaming, dbt transformations, Prophet forecasting, anomaly detection, and Power BI-ready dashboards.

![Python](https://img.shields.io/badge/Python-3.11-blue) ![PySpark](https://img.shields.io/badge/PySpark-3.5-orange) ![dbt](https://img.shields.io/badge/dbt-1.8-red) ![Kafka](https://img.shields.io/badge/Kafka-3.7-black) ![FastAPI](https://img.shields.io/badge/FastAPI-0.111-teal) ![Docker](https://img.shields.io/badge/Docker-Ready-blue)

---

## 📌 Overview

This project implements a **full retail data engineering and analytics platform**. It ingests high-volume POS transaction data from Kafka, transforms it via PySpark and dbt, generates multi-horizon sales forecasts with Prophet, detects anomalies in sales patterns, and surfaces KPIs through a FastAPI layer ready for Power BI consumption.

### Key Capabilities

| Feature | Details |
|---|---|
| **Streaming Ingestion** | Kafka → PySpark Structured Streaming pipeline |
| **Batch ETL** | PySpark + Delta Lake for large-scale transformations |
| **dbt Transformations** | Staging → Mart models with data quality tests |
| **Sales Forecasting** | Prophet multi-horizon forecast (daily/weekly/monthly) |
| **Anomaly Detection** | Z-score + IQR based sales anomaly flagging |
| **REST API** | FastAPI KPI endpoints for Power BI DirectQuery |
| **CI/CD** | GitHub Actions with dbt test + Docker build pipeline |

---

## 🏗️ Architecture

```
┌──────────────────────────────────────────────────────────────────────┐
│                        Data Sources                                   │
│    POS Systems  ──►  Kafka Topics  ◄──  E-commerce API               │
└───────────────────────────┬──────────────────────────────────────────┘
                            │
          ┌─────────────────▼──────────────────┐
          │     PySpark Structured Streaming    │
          │   (schema validation + dedup)        │
          └─────────────────┬──────────────────┘
                            │
          ┌─────────────────▼──────────────────┐
          │         AWS S3 / Delta Lake         │
          │    Bronze → Silver → Gold layers    │
          └─────────────────┬──────────────────┘
                            │
          ┌─────────────────▼──────────────────┐
          │         dbt Transformations         │
          │  staging/ → marts/                  │
          │  (KPIs, cohorts, product perf.)     │
          └─────────────────┬──────────────────┘
                            │
     ┌──────────────────────┼──────────────────────┐
     │                      │                      │
     ▼                      ▼                      ▼
Prophet Forecasting   Anomaly Detection     FastAPI KPI Layer
(daily/weekly/monthly) (Z-score + IQR)     → Power BI DirectQuery
```

---

## 🚀 Quick Start

### Prerequisites
- Python 3.11+ | Docker & Docker Compose | Java 11+ (for PySpark)

### 1. Clone & Install

```bash
git clone https://github.com/YOUR_USERNAME/retail-analytics-pipeline.git
cd retail-analytics-pipeline

python -m venv venv
source venv/bin/activate    # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Generate Sample Data

```bash
python -m app.ingestion.data_generator --stores 50 --days 730
```

### 3. Run PySpark ETL

```bash
python -m app.transform.spark_etl --input data/sample/ --output data/processed/
```

### 4. Run dbt Transformations

```bash
cd dbt && dbt run && dbt test
```

### 5. Generate Forecasts

```bash
python -m app.forecasting.prophet_forecaster --store ALL --horizon 90
```

### 6. Start API Server

```bash
uvicorn app.api.main:app --reload --port 8000
# Or: docker-compose up --build
```

---

## 📂 Project Structure

```
retail-analytics-pipeline/
├── app/
│   ├── ingestion/
│   │   ├── data_generator.py       # Synthetic POS transaction generator
│   │   ├── kafka_producer.py       # Kafka POS event producer
│   │   └── kafka_consumer.py       # PySpark Structured Streaming consumer
│   ├── transform/
│   │   ├── spark_etl.py            # PySpark batch ETL (Bronze→Silver→Gold)
│   │   └── spark_aggregations.py   # Store/product/region aggregations
│   ├── forecasting/
│   │   ├── prophet_forecaster.py   # Prophet multi-horizon forecasting
│   │   └── evaluator.py            # MAPE, RMSE, coverage metrics
│   ├── api/
│   │   ├── main.py                 # FastAPI entry point
│   │   ├── routes.py               # KPI & forecast endpoints
│   │   └── schemas.py              # Pydantic request/response models
│   └── utils/
│       ├── anomaly_detector.py     # Z-score + IQR anomaly detection
│       └── logger.py               # Structured logging
├── dbt/
│   ├── models/
│   │   ├── staging/
│   │   │   ├── stg_transactions.sql
│   │   │   └── stg_products.sql
│   │   └── marts/
│   │       ├── mart_daily_sales.sql
│   │       ├── mart_product_performance.sql
│   │       └── mart_store_kpis.sql
│   └── tests/
│       └── generic_tests.yml
├── data/sample/                    # Generated POS data (CSV)
├── notebooks/
│   └── 01_retail_analytics_eda.ipynb
├── tests/
│   ├── test_spark_etl.py
│   ├── test_forecaster.py
│   └── test_api.py
├── infra/
│   └── airflow_dag.py              # Airflow DAG for pipeline orchestration
├── .github/workflows/ci.yml
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

---

## 📊 KPI Endpoints

| Endpoint | Description |
|---|---|
| `GET /v1/kpis/daily` | Daily revenue, units, avg basket size |
| `GET /v1/kpis/store/{store_id}` | Store-level performance metrics |
| `GET /v1/forecast/{store_id}` | 90-day Prophet sales forecast |
| `GET /v1/anomalies` | Flagged anomalous sales days |
| `GET /v1/products/top` | Top N products by revenue/units |

---

## 🛠️ Tech Stack

| Layer | Technologies |
|---|---|
| Streaming | Apache Kafka, PySpark Structured Streaming |
| Batch ETL | PySpark 3.5, Delta Lake, AWS S3 |
| Transformation | dbt 1.8, SQL, DuckDB (local dev) |
| Forecasting | Prophet, pandas, NumPy |
| Anomaly Detection | Z-score, IQR, Isolation Forest |
| API | FastAPI, Pydantic v2 |
| Orchestration | Apache Airflow |
| Visualisation | Power BI, Plotly, Matplotlib |
| CI/CD | GitHub Actions, Docker |

---

## 📄 License

MIT License — see [LICENSE](LICENSE) for details.
