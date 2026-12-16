# E-Commerce Delta Lakehouse

![PySpark](https://img.shields.io/badge/PySpark-4.3+-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-4.5+-00ADD8?style=for-the-badge&logo=databricks&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.10+-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Architecture](https://img.shields.io/badge/Architecture-Medallion-2EA44F?style=for-the-badge)

An end-to-end **E-Commerce Data Lakehouse** built with **PySpark** and **Delta Lake** following the **Medallion Architecture (Bronze → Silver → Gold)**. It covers idempotent raw CSV ingestion, schema enforcement, data quality quarantining, deduplication, `MERGE` upserts, table compaction (`OPTIMIZE`), and curated analytical tables.

---

## Architecture Design

```mermaid
flowchart LR
    subgraph Raw["1. Raw Landing Zone (data/raw)"]
        RC["customers/*.csv"]
        RP["products/*.csv"]
        RO["orders/*.csv"]
    end

    subgraph Bronze["2. Bronze Layer (lakehouse/bronze)"]
        BC["bronze/customers"]
        BP["bronze/products"]
        BO["bronze/orders (partitioned: _ingestion_date)"]
    end

    subgraph Silver["3. Silver Layer (lakehouse/silver)"]
        SC["silver/customers (MERGE upsert)"]
        SP["silver/products (MERGE upsert)"]
        SO["silver/orders (cleaned + enriched + MERGE)"]
        SQ["silver/quarantine_orders (invalid rows)"]
    end

    subgraph Gold["4. Gold Layer (lakehouse/gold)"]
        GD["gold/daily_revenue"]
        GC["gold/category_sales"]
        GL["gold/customer_ltv"]
    end

    subgraph Consume["5. Analytics & Exploration"]
        NB["notebooks/lakehouse_exploration.ipynb"]
    end

    RC --> BC
    RP --> BP
    RO --> BO

    BC --> SC
    BP --> SP
    BO --> SO
    BO --> SQ
    SC --> SO
    SP --> SO

    SO --> GD
    SO --> GC
    SO --> GL

    GD --> NB
    GC --> NB
    GL --> NB
    SO --> NB
```

---

## Medallion Layers & Data Model

| Layer | Table | Description | Key Delta Features |
| :--- | :--- | :--- | :--- |
| **Bronze** | `bronze/customers` | Raw customer records with `_source_file` & `_ingested_at` | Explicit `StructType` schema, file-level idempotency |
| **Bronze** | `bronze/products` | Raw product catalog records with audit metadata | Explicit `StructType` schema, `mergeSchema` support |
| **Bronze** | `bronze/orders` | Raw multi-batch order events | Partitioned by `_ingestion_date`, `left_anti` duplicate-file guard |
| **Silver** | `silver/customers` | Trimmed, standardized, deduplicated customer dimension | Window deduplication + Delta `MERGE` + `OPTIMIZE` |
| **Silver** | `silver/products` | Validated product catalog (`unit_price > 0`, normalized categories) | Window deduplication + Delta `MERGE` + `OPTIMIZE` |
| **Silver** | `silver/orders` | Validated, deduplicated orders enriched with customer, product, `net_amount`, and `profit_amount` | Partitioned by `order_month`, Delta `MERGE` + `OPTIMIZE` |
| **Silver** | `silver/quarantine_orders` | Isolated malformed/invalid order rows (null keys, negative quantities) | Data quality audit trail |
| **Gold** | `gold/daily_revenue` | Daily orders, fulfilled orders, units, gross/net revenue, profit, and AOV | Excludes `Cancelled`/`Returned` from revenue + `OPTIMIZE` |
| **Gold** | `gold/category_sales` | Category & sub-category revenue, profit, discount %, and profit margin % | Business KPI aggregation + `OPTIMIZE` |
| **Gold** | `gold/customer_ltv` | Customer lifetime revenue, profit, AOV, and first/last order dates | Customer 360 / LTV mart + `OPTIMIZE` |

---

## Key Engineering Highlights

- **Idempotent Ingestion:** Tracks `_source_file` in Bronze tables using a `left_anti` join so re-running ingestion never duplicates already-processed CSV files.
- **Data Quality & Quarantine:** Invalid records (e.g., missing `order_id` or negative `quantity`) are routed to `silver/quarantine_orders` instead of breaking downstream jobs or polluting analytics.
- **Deterministic Deduplication & Upserts:** Uses `Window.partitionBy(...).orderBy(_ingested_at DESC, _source_file DESC)` so newer order batches cleanly supersede older records via **Delta `MERGE`**.
- **File Compaction & Time Travel:** Runs `DeltaTable.forPath(...).optimize().executeCompaction()` on Silver and Gold tables and preserves full `_delta_log` history for `versionAsOf` queries.
- **Centralized Logging & Paths:** Shared `create_spark_session()`, layer paths, and dual stdout + file logging (`logs/pipeline.log`) in `src/utilities/spark_session.py`.

---

## Project Structure

```text
ecommerce-lakehouse/
├── data/
│   └── raw/
│       ├── customers/
│       │   └── customers.csv
│       ├── products/
│       │   └── products.csv
│       └── orders/
│           ├── orders_batch_1.csv
│           └── orders_batch_2.csv
├── lakehouse/                  # Generated Delta tables (gitignored)
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── src/
│   ├── ingestion/
│   │   └── ingest_orders.py
│   ├── transformations/
│   │   ├── bronze_to_silver.py
│   │   └── silver_to_gold.py
│   └── utilities/
│       └── spark_session.py
├── notebooks/
│   └── lakehouse_exploration.ipynb
├── logs/                       # Generated pipeline logs (gitignored)
├── .gitignore
├── requirements.txt
└── README.md
```

---

## Quickstart

### 1. Prerequisites

- Python 3.10+
- Java 17 (required by PySpark)

### 2. Setup Environment

```bash
git clone https://github.com/sahal9229/ecommerce-lakehouse.git
cd ecommerce-lakehouse

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Run the Medallion Pipeline

Execute each stage from the `ecommerce-lakehouse/` root:

```bash
PYTHONPATH=. python src/ingestion/ingest_orders.py
PYTHONPATH=. python src/transformations/bronze_to_silver.py
PYTHONPATH=. python src/transformations/silver_to_gold.py
```

### 4. Explore Tables & Delta Time Travel

Open `notebooks/lakehouse_exploration.ipynb` in JupyterLab/VS Code to inspect Bronze/Silver/Gold counts, quarantined records, and Delta table `history()` / `versionAsOf` queries.

---

## Verified Pipeline Output

Sample execution metrics recorded in `logs/pipeline.log`:

| Stage | Table | Rows |
| :--- | :--- | ---: |
| **Bronze** | `bronze/customers` | 21 |
| **Bronze** | `bronze/products` | 19 |
| **Bronze** | `bronze/orders` | 124 |
| **Silver** | `silver/customers` *(deduplicated)* | 20 |
| **Silver** | `silver/products` *(deduplicated)* | 18 |
| **Silver** | `silver/orders` *(cleaned & enriched)* | 120 |
| **Silver** | `silver/quarantine_orders` *(invalid rows)* | 2 |
| **Gold** | `gold/daily_revenue` | 58 |
| **Gold** | `gold/category_sales` | 15 |
| **Gold** | `gold/customer_ltv` | 20 |
