# 🏦 IBRD Loan Management Pipeline — Complete Walkthrough

## Project Overview

A production-grade data engineering pipeline built on the **Medallion Architecture** (RAW → STG → CURATED) to process IBRD loan datasets for cancellation analysis and predictive modeling.

---

## 📂 Directory Structure

```
ibrd_loan_pipeline/
├── config/
│   ├── pipeline_config.yaml         ← Central YAML configuration
│   └── connections.py               ← Secure connection manager (JDBC/ADLS/S3)
├── ingestion/
│   ├── batch_ingestion.py           ← Phase 1: Batch (API/CSV/JDBC)
│   ├── stream_ingestion.py          ← Phase 1: Spark Structured Streaming
│   └── jdbc_hive_connector.py       ← Reusable JDBC/Hive connectors
├── transformation/
│   ├── raw_to_stg.py                ← Phase 2a: RAW → STG cleansing
│   ├── stg_to_curated.py            ← Phase 2b: STG → CURATED enrichment
│   └── transformation.py            ← Unified transformation orchestrator
├── analytics/
│   └── business_queries.py          ← Phase 3: All 4 business queries
├── orchestration/
│   └── adf_pipeline_template.json   ← Phase 4: ADF ARM template
├── ml/
│   └── missing_value_predictor.py   ← Optional: MLlib imputation
├── utils/
│   ├── spark_session.py             ← Singleton SparkSession factory
│   ├── logger.py                    ← Enterprise logging (console + file + JSON audit)
│   └── exceptions.py                ← Custom exception hierarchy
├── tests/
│   ├── test_ingestion.py
│   ├── test_transformation.py
│   └── test_business_queries.py
└── main.py                          ← Pipeline entry point (CLI)
```

---

## 🔧 Phase-by-Phase Breakdown

### Phase 1: Ingestion

| Source | Module | Features |
|--------|--------|----------|
| World Bank API | [batch_ingestion.py](file:///c:/Enhancing%20Loan%20Management%20Efficiency%20for%20the%20International%20Bank/ibrd_loan_pipeline/ingestion/batch_ingestion.py) | Paginated SODA API fetch, retry with backoff, metadata enrichment |
| Local Files | [batch_ingestion.py](file:///c:/Enhancing%20Loan%20Management%20Efficiency%20for%20the%20International%20Bank/ibrd_loan_pipeline/ingestion/batch_ingestion.py) | CSV/JSON/Parquet, schema enforcement, PERMISSIVE mode |
| JDBC Sources | [jdbc_hive_connector.py](file:///c:/Enhancing%20Loan%20Management%20Efficiency%20for%20the%20International%20Bank/ibrd_loan_pipeline/ingestion/jdbc_hive_connector.py) | Parallel partitioned reads, upsert/MERGE writes, health checks |
| GitHub Stream | [stream_ingestion.py](file:///c:/Enhancing%20Loan%20Management%20Efficiency%20for%20the%20International%20Bank/ibrd_loan_pipeline/ingestion/stream_ingestion.py) | Structured Streaming, watermarking, checkpointed exactly-once |
| Kafka | [stream_ingestion.py](file:///c:/Enhancing%20Loan%20Management%20Efficiency%20for%20the%20International%20Bank/ibrd_loan_pipeline/ingestion/stream_ingestion.py) | JSON value parsing, extensible connector |

### Phase 2: Transformation

````carousel
**RAW → STG** ([raw_to_stg.py](file:///c:/Enhancing%20Loan%20Management%20Efficiency%20for%20the%20International%20Bank/ibrd_loan_pipeline/transformation/raw_to_stg.py))

1. Column name standardization (messy → snake_case)
2. Data type casting (multi-format date parsing)
3. Bad record quarantine (critical column validation)
4. Missing value handling (0.0 for monetary, median for rates, UNKNOWN for geo)
5. Window-based deduplication (latest record wins)
6. Data quality profiling (null %, distinct counts)
<!-- slide -->
**STG → CURATED** ([stg_to_curated.py](file:///c:/Enhancing%20Loan%20Management%20Efficiency%20for%20the%20International%20Bank/ibrd_loan_pipeline/transformation/stg_to_curated.py))

1. Derived columns: processing days, ratios, flags, age categories
2. Reference data enrichment (region joins via broadcast)
3. Country-level window aggregates (rank, totals, avg rates)
4. Optimized Parquet output (partitioned by country_code + fiscal_year, Snappy compression)
````

### Phase 3: Business Queries

> [!IMPORTANT]
> Each query is implemented in **both Spark SQL and DataFrame API** for flexibility.

| # | Business Question | Key Metrics |
|---|-------------------|-------------|
| Q1 | **Loan Processing Time** | Days: approval→signing, signing→repayment, full lifecycle; speed categories |
| Q2 | **Top 3 Recipients** | Country rank by total amount, YoY drop-off detection (>50% decline flag) |
| Q3 | **Cancellation Patterns** | Cancellation rate %, total cancelled $, avg cancellation, most recent year |
| Q4 | **Average Repayment** | Avg repayment days/years by country, min/max, stddev, repayment categories |

### Phase 4: Orchestration & ML

- **ADF ARM Template**: Event-triggered pipeline (blob created in ADLS RAW → Databricks ETL → Copy to Azure SQL → Analytics → Notifications)
- **MLlib Missing Value Predictor**: RandomForestRegressor for intelligent numeric imputation with pattern analysis and quality metrics

---

## 🚀 How to Run

```bash
# Full pipeline
spark-submit main.py --phase all

# Individual phases
spark-submit main.py --phase ingest --source api
spark-submit main.py --phase ingest --source file --input-path ./data/loans.csv --format csv
spark-submit main.py --phase ingest --source github
spark-submit main.py --phase transform
spark-submit main.py --phase analyze --use-sql
spark-submit main.py --phase ml

# Run tests
pytest tests/ -v
```

---

## 🔐 Security

- All credentials resolved from **environment variables** (never hard-coded)
- ADLS uses **OAuth2 Service Principal** authentication
- JDBC connections use **TLS/SSL encrypted transport**
- Compatible with **Azure Key Vault** / **AWS Secrets Manager**

## 📊 File Sizes

| File | Lines | Purpose |
|------|-------|---------|
| [batch_ingestion.py](file:///c:/Enhancing%20Loan%20Management%20Efficiency%20for%20the%20International%20Bank/ibrd_loan_pipeline/ingestion/batch_ingestion.py) | ~320 | API pagination, file/JDBC ingestion |
| [stream_ingestion.py](file:///c:/Enhancing%20Loan%20Management%20Efficiency%20for%20the%20International%20Bank/ibrd_loan_pipeline/ingestion/stream_ingestion.py) | ~300 | Structured Streaming (file/kafka/github) |
| [raw_to_stg.py](file:///c:/Enhancing%20Loan%20Management%20Efficiency%20for%20the%20International%20Bank/ibrd_loan_pipeline/transformation/raw_to_stg.py) | ~380 | Full RAW→STG cleansing pipeline |
| [stg_to_curated.py](file:///c:/Enhancing%20Loan%20Management%20Efficiency%20for%20the%20International%20Bank/ibrd_loan_pipeline/transformation/stg_to_curated.py) | ~370 | Enrichment, aggregation, optimization |
| [business_queries.py](file:///c:/Enhancing%20Loan%20Management%20Efficiency%20for%20the%20International%20Bank/ibrd_loan_pipeline/analytics/business_queries.py) | ~520 | All 4 business queries (SQL + DF API) |
| [adf_pipeline_template.json](file:///c:/Enhancing%20Loan%20Management%20Efficiency%20for%20the%20International%20Bank/ibrd_loan_pipeline/orchestration/adf_pipeline_template.json) | ~350 | Complete ADF ARM deployment template |
| [missing_value_predictor.py](file:///c:/Enhancing%20Loan%20Management%20Efficiency%20for%20the%20International%20Bank/ibrd_loan_pipeline/ml/missing_value_predictor.py) | ~300 | MLlib-based imputation |
