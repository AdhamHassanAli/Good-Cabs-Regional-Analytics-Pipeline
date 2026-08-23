# End-to-End Transportation Data Engineering: Databricks LakeFlow & Spark Declarative Pipelines

This project implements an end-to-end data engineering pipeline for **Good Cabs**, a fast-growing cab service company operating across multiple cities and regions in India [2, 6]. The business goal is to solve a systematic data platform problem: regional managers previously suffered from delayed regional insights and generic, hard-to-use dashboards, forcing them to manually export and rework data [2]. 

To restore trust and provide fast, region-specific analytics, this project shifts away from tightly coupled, procedural Spark pipelines with manual orchestration [3, 5]. Instead, it utilizes **Databricks LakeFlow Spark Declarative Pipelines (SDP)** [1, 3] to declare data intent and let Spark optimize execution plans, manage dependencies, and handle incremental processing at scale [3].

---

## Technical Architecture & Design

The project uses a modern **Medallion Architecture** (Bronze, Silver, and Gold layers) [8, 11] integrated with **Amazon S3** and **Databricks Unity Catalog** [7, 8].

```
  [ Amazon S3 ] (Raw CSVs)
        │
        ▼ (Autoloader / Read Stream / Materialized Views)
  ┌────────────────────────────────────────────────────────┐
  │                   BRONZE LAYER                         │
  │  - city (Materialized View)                             │
  │  - trips (Streaming Table via Autoloader)             │
  └────────────────────────┬───────────────────────────────┘
                           │
                           ▼ (Rename Columns / program calendar / Data Quality Rules)
  ┌────────────────────────────────────────────────────────┐
  │                   SILVER LAYER                         │
  │  - city (Materialized View)                             │
  │  - calendar (Programmatic Dimension)                   │
  │  - trips_staging (Validation View with Expectations)   │
  │  - trips (Streaming Table via Auto CDC / SCD Type 1)   │
  └────────────────────────┬───────────────────────────────┘
                           │
                           ▼ (Denormalize Join)
  ┌────────────────────────────────────────────────────────┐
  │                    GOLD LAYER                          │
  │  - fact_trips (Unified Core Gold View)                 │
  │  - City-Specific Secure Views (e.g. Vadodara View)     │
  └────────────────────────┬───────────────────────────────┘
                           │
                           ▼ (Role-Based Access Control)
  [ Regional Dashboards / Databricks Genie AI Analytics ]
```

### Key Technical Components:
*   **Data Source & Landing Zone (S3)**: Dimension data (`city.csv`) and daily transactional trips data (`trips_*.csv`) are stored in an Amazon S3 bucket, connected to Databricks via an external location [6, 11, 14].
*   **Databricks Free Edition**: Leveraging Databricks Community/Free Edition for cloud-based serverless execution [1, 8, 10].
*   **LakeFlow Spark Declarative Pipelines (SDP)**: An advanced declarative framework to build batch and streaming pipelines in SQL and Python [1]. It automates dependency resolution, DAG generation, orchestration, and incremental processing [1, 3, 29].
*   **Unity Catalog**: Provides unified access control, data governance, and secure management of tables and views [8, 68].
*   **Unified AI Analytics (Genie)**: Enables regional managers to query the data using natural language, auto-converting queries to SQL [63, 64].

---

## Medallion Pipeline Implementation

### 1. Bronze Layer (Raw Data Ingestion)
The Bronze layer ingests raw source CSVs from Amazon S3 and appends standard metadata columns (`file_name` and `ingest_date_time`) for auditing and debugging [11, 17, 21].
*   **City Table (Dimension)**: Defined as a **Materialized View** (`at dp.materialized_view`) [22]. It performs a batch read of the city CSV from S3 [20, 21].
*   **Trips Table (Fact)**: Defined as a **Streaming Table** (`at dp.table`) [45]. It utilizes **Databricks Autoloader** (`cloudfiles`) with a schema rescue mode to read incoming S3 CSVs continuously [42, 43, 44]. This allows the pipeline to dynamically process only newly added files (e.g., daily drops) rather than reprocessing existing files [42, 43].

### 2. Silver Layer (Clean, Validate, & Enrich)
The Silver layer cleans column names, handles data types, runs validation, and establishes dimension modeling [34].
*   **City Table**: Reads from Bronze, adds silver-specific timestamps, and renames columns to distinguish bronze vs. silver process times [26, 27].
*   **Calendar Table (Programmatic Dimension)**: Programmatically generates a complete date table for the year 2025 using SQL/Python config parameters (`start_date`, `end_date`) [36, 37, 40]. It derives analytical dimensions (year, month, quarter, week, weekday, Indian national holidays) to facilitate time-series BI/AI analysis [36, 38, 41].
*   **Trips Table (Validation & Auto CDC)**:
    *   **Data Validation**: Utilizes SDP expectations (`expect`) to define and track data quality rules [50]. It checks that driver ratings and passenger ratings are between 1 and 10, and that trip business dates are after 2020 [50, 51]. Invalid records are logged for monitoring without breaking the pipeline [50, 51].
    *   **Auto CDC (Change Data Capture)**: Uses the **Auto CDC flow** to merge data from a staging view into the Silver trips streaming table based on `trip_id` [51, 52]. This applies **SCD Type 1 (Upsert)** behavior natively [52, 53]. If an ID exists, the pipeline overrides the record; otherwise, it inserts it, managing out-of-order records automatically using timestamps [52, 53].

### 3. Gold Layer (Business-Ready & Analytics)
The Gold layer denormalizes data and prepares business-ready views [34, 58].
*   **Unified Fact Table (`fact_trips`)**: Joins the Silver `trips` fact table, `city` dimension, and `calendar` dimension in SQL to generate a single, highly performant, denormalized view [59, 60].
*   **Secure Regional Views**: Generates filtered, city-specific views (e.g., `fact_trips_vadodara` where `city_id` is `'GJ02'`) [60, 61]. This ensures regional managers only query data scoped directly to their local jurisdiction [58, 62].

---

## Data Governance & Security

Using Databricks **Unity Catalog**, the pipeline enforces secure data governance through **Role-Based Access Control (RBAC)** [8, 69, 70]:
1.  **Identity Management**: Users are added to Databricks and categorized into localized team groups (e.g., `vadodara_team` group) [69, 70].
2.  **Privilege Granting**: Instead of individual access, permissions are granted directly to the localized teams [69, 70].
3.  **Scoped Access**: A regional manager added to the `vadodara_team` group can only view and query the Gold layer's specific regional views (e.g., `fact_trips_vadodara`) [70, 71]. They are completely restricted from viewing or accessing the raw Bronze or Silver tables [71].

---

## Continuous Processing & Incremental Loading

Orchestration is configured via Databricks job settings [65]. Instead of running on a manual schedule or once-a-day batch, the pipeline mode is configured as **Continuous** [65]:
*   The pipeline runs continuously in the background [66].
*   When a new day's file (e.g., `27th December`) is uploaded to S3, the Autoloader detects the file change [66, 67].
*   The streaming engine automatically triggers incremental loading [66, 67].
*   The Auto CDC engine ensures only new/updated records flow through Bronze -> Silver staging -> Silver streaming, and updates Gold views on the fly, saving substantial compute power [52, 56, 67, 73].

---

## Core Benefits of Databricks LakeFlow SDP

The shift from traditional procedural Spark pipelines to Databricks LakeFlow SDP delivered concrete, tangible outcomes [75]:
1.  **Drastic Code Reduction**: Under procedural imperative Spark, executing Silver trips ingestion with manual CDC upsert logic requires **135 lines of code** [55, 72]. Under LakeFlow SDP, this is simplified into just **50 lines of code** [54, 72]. Less code directly translates to lower maintenance costs and a highly reduced error rate [56, 72].
2.  **Automatic Orchestration**: Rather than manually writing orchestration jobs and stitching execution schedules together, LakeFlow SDP automatically builds, manages, and resolves the entire pipeline dependency graph (DAG) from the code definitions [1, 29, 73].
3.  **Optimized Incremental Computation**: Built-in incremental computation handles updates, Slowly Changing Dimensions (SCD), and out-of-sequence events out of the box without requiring manual query logic, speeding up regional dashboard delivery [73, 74].
