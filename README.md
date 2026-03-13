# Enhancing Loan Management Efficiency for IBRD
## International Bank for Reconstruction and Development — Data Engineering Pipeline

---

## 📌 Project Overview

This project implements a **robust, scalable data engineering pipeline** using the
**Medallion Architecture** (RAW → STG → CURATED) to process, transform, and analyze
IBRD loan datasets. The pipeline supports both **batch** and **streaming** ingestion,
and delivers business intelligence through Spark SQL analytics.

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                     DATA SOURCES                                    │
│  ┌──────────────┐  ┌──────────────────┐  ┌───────────────────────┐ │
│  │ World Bank   │  │ GitHub Streaming │  │ JDBC / Hive Sources   │ │
│  │ API (CSV/JSON│  │ (Real-time Loans)│  │ (Enterprise DBs)      │ │
│  └──────┬───────┘  └────────┬─────────┘  └───────────┬───────────┘ │
└─────────┼──────────────────┼─────────────────────────┼─────────────┘
          │                  │                         │
          ▼                  ▼                         ▼
┌─────────────────────────────────────────────────────────────────────┐
│                  INGESTION LAYER (Phase 1)                          │
│  ┌──────────────────┐  ┌──────────────────────────────────────┐    │
│  │ Batch Ingestion   │  │ Spark Structured Streaming           │    │
│  │ (ADF / PySpark)   │  │ (Real-time micro-batches)            │    │
│  └──────────────────┘  └──────────────────────────────────────┘    │
└────────────────────────────────┬────────────────────────────────────┘
                                 │
                                 ▼
┌─────────────────────────────────────────────────────────────────────┐
│              MEDALLION ARCHITECTURE (ADLS / S3)                     │
│                                                                     │
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────────────────┐ │
│  │  🥉 RAW     │───▶│  🥈 STG     │───▶│  🥇 CURATED            │ │
│  │  Unprocessed │    │  Cleansed   │    │  Enriched & Optimized   │ │
│  │  (as-is)     │    │  (validated)│    │  (partitioned/bucketed) │ │
│  └─────────────┘    └─────────────┘    └─────────────────────────┘ │
└────────────────────────────────┬────────────────────────────────────┘
                                 │
                                 ▼
┌─────────────────────────────────────────────────────────────────────┐
│              ANALYTICS & SERVING LAYER                              │
│  ┌──────────────┐  ┌──────────┐  ┌───────────────┐                │
│  │ Spark SQL /  │  │ Azure SQL│  │ Snowflake     │                │
│  │ Business     │  │ Database │  │ Data Warehouse│                │
│  │ Queries      │  └──────────┘  └───────────────┘                │
│  └──────────────┘                                                  │
└─────────────────────────────────────────────────────────────────────┘
```

## 🛠️ Tech Stack

| Component          | Technology                        |
|--------------------|-----------------------------------|
| Core Processing    | PySpark, Spark Structured Streaming |
| Storage            | Azure Data Lake (ADLS), S3        |
| Cloud Database     | Azure SQL                         |
| Orchestration      | Azure Data Factory (ADF)          |
| Compute Engine     | Databricks                        |
| Data Warehouse     | Snowflake                         |
| ML (Optional)      | PySpark MLlib                     |

## 📂 Directory Structure

```
ibrd_loan_pipeline/
├── config/
│   ├── pipeline_config.yaml          # Central pipeline configuration
│   └── connections.py                # Secure connection manager
├── ingestion/
│   ├── batch_ingestion.py            # Batch data ingestion (CSV/JSON/API)
│   ├── stream_ingestion.py           # Spark Structured Streaming
│   └── jdbc_hive_connector.py        # Reusable JDBC/Hive connectors
├── transformation/
│   ├── raw_to_stg.py                 # RAW → STG cleansing
│   ├── stg_to_curated.py            # STG → CURATED enrichment
│   └── transformation.py            # Unified transformation orchestrator
├── analytics/
│   └── business_queries.py           # Business logic & Spark SQL
├── orchestration/
│   └── adf_pipeline_template.json    # ARM/ADF pipeline definition
├── ml/
│   └── missing_value_predictor.py    # MLlib-based missing value handler
├── utils/
│   ├── spark_session.py              # Spark session factory
│   ├── logger.py                     # Enterprise logging framework
│   └── exceptions.py                # Custom exception hierarchy
├── tests/
│   ├── test_ingestion.py
│   ├── test_transformation.py
│   └── test_business_queries.py
└── main.py                           # Pipeline entry point
```

## 🚀 How to Run

```bash
# Submit the full pipeline
spark-submit --master yarn --deploy-mode cluster main.py --phase all

# Run individual phases
spark-submit main.py --phase ingest
spark-submit main.py --phase transform
spark-submit main.py --phase analyze
```

## 📊 Business Questions Answered

1. **Loan Processing Time** — Days between signing and repayment
2. **Top 3 Recipients** — Countries ranked by total loan amount with drop-off detection
3. **Cancellation Patterns** — Countries with ≥1 cancellation and sufficient borrow history
4. **Average Repayment Period** — Grouped by country

---

> **Author:** Lead Big Data Engineer  
> **Case Study:** IBRD Loan Management Efficiency Enhancement
