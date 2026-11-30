# Databricks & Data Engineering

[![Notebook checks](https://github.com/Arashomranpour/databricks-data-engineering/actions/workflows/notebook-checks.yml/badge.svg)](https://github.com/Arashomranpour/databricks-data-engineering/actions/workflows/notebook-checks.yml)
![Databricks](https://img.shields.io/badge/Databricks-Unity%20Catalog-FF3621?logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-Spark%20SQL-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-MERGE-00ADD4)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

A retail lakehouse on Databricks: raw multi-country sales files become a cleaned, tested star schema,
a sales dashboard, and a hands-on study of how Spark partitioning behaves.

**At a glance:** 183K order lines across 92 daily files · 300K customers · 50K products · 7 currencies

## What this project demonstrates

| Skill | Where to look |
|---|---|
| Medallion architecture (Bronze, Silver, Gold) on Delta Lake | [Pipeline](notebooks/01_medallion_pipeline.ipynb) |
| Data cleaning with safe casts and a quarantine table | [Pipeline, section 2](notebooks/01_medallion_pipeline.ipynb) |
| Backfill plus idempotent incremental load with `MERGE INTO` | [Pipeline, section 2.6](notebooks/01_medallion_pipeline.ipynb) |
| Dimensional modelling and feature engineering | [Pipeline, section 3](notebooks/01_medallion_pipeline.ipynb) |
| Window functions, CTEs and RFM customer segmentation | [Pipeline, section 3.4](notebooks/01_medallion_pipeline.ipynb) |
| Data quality assertions that stop the run on failure | [Pipeline, section 4](notebooks/01_medallion_pipeline.ipynb) |
| Dashboard with filters, KPI tiles and charts | [Dashboard](notebooks/02_sales_dashboard.ipynb) |
| `repartition`, `coalesce`, query plans, small files, skew and salting | [Partitions](notebooks/03_partitions_and_coalesce.ipynb) |

## Architecture

```mermaid
flowchart LR
    A[("CSV files<br/>Unity Catalog volume")] --> B["Bronze<br/>raw text + lineage"]
    B --> C["Silver<br/>typed, cleaned, de-duplicated"]
    B -. "rejected rows + reason" .-> Q["Quarantine"]
    C --> D["Gold<br/>star schema + features"]
    D --> E["Sales dashboard"]
```

## Gold data model

```mermaid
erDiagram
    DIM_PRODUCT  ||--o{ FACT_SALES : product_id
    DIM_CUSTOMER |o--o{ FACT_SALES : customer_id
    DIM_DATE     ||--o{ FACT_SALES : date_key
    FX_RATES     ||--o{ FACT_SALES : currency
    DIM_CUSTOMER ||--o| CUSTOMER_FEATURES : customer_id

    FACT_SALES {
        string order_id
        int item_seq
        decimal net_amount_usd
        string channel
        boolean has_coupon
        int customer_order_number
    }
    DIM_PRODUCT {
        string product_id
        string category_name
        string brand_name
        string weight_class
    }
    DIM_CUSTOMER {
        string customer_id
        string country
        string region
    }
    DIM_DATE {
        int date_key
        date full_date
        boolean is_weekend
    }
    FX_RATES {
        string currency
        decimal usd_rate
    }
    CUSTOMER_FEATURES {
        string customer_id
        int recency_days
        int order_count
        string segment
    }
```

Column-level details are in the [data dictionary](docs/data_dictionary.md).

## Data quality problems handled

| Source | Problem in the raw files | Rows | Treatment |
|---|---|---:|---|
| Products | Unit inside the number (`305g`) | 50,000 | Strip and cast |
| Products | Decimal comma (`22,2`) | 50,000 | Replace and cast |
| Products | Misspelt materials (`Coton`, `Ruber`, `Alumium`) | 15,026 | Lookup map |
| Products | Missing colour | 4,126 | `Unspecified` |
| Products | Negative rating count | 659 | Absolute value, plus a flag |
| Customers | Phone stored as a decimal (`...0.0`) | 270,000 | Regex cleanup |
| Customers | Missing phone | 30,000 | Kept as NULL, plus a flag |
| Customers | Missing customer ID | 300 | Removed |
| Order items | Quantity written as `Two` | 33,138 | Converted to 2 |
| Order items | `$` inside the price | 22,123 | Strip and cast |
| Order items | Customer not in the customer file | 207 | Kept and flagged |
| Order items | Zero unit price | 2 | Quarantined |
| Brands | Symbols inside brand codes | 10 | Regex cleanup |
| Brands | Padded brand names | 15 | Trim |
| Calendar | Repeated dates, some contradicting themselves | 3 | Attributes recalculated from the date |

## Design decisions

- **Bronze is all text.** A bad value can never be silently turned into NULL during ingestion.
- **Rejected rows are kept.** Each one is stored with its reason and original record, ready to replay.
- **The calendar trusts only the date.** `dropDuplicates` could keep a row with the wrong weekday.
- **Region joins on country and state.** State codes such as `WA` exist in more than one country.
- **Unknown customers stay in the facts.** Their revenue is real, so the dashboard labels them `Unknown`.
- **No RDD calls.** The partition study also works on serverless compute.

## Getting started

You need a Databricks workspace with Unity Catalog. The data files are not distributed with this
repository; the expected files and columns are listed in the [data dictionary](docs/data_dictionary.md).

1. Clone the repository into Databricks (**Workspace → Create → Git folder**).
2. In `01_medallion_pipeline`, run the first code cell under **Setup** to create the catalog and volume.
3. Upload the data into `/Volumes/retail_lakehouse/landing/files/`:

   ```
   brands/brands.csv
   category/category.csv
   customers/customers.csv
   date/date.csv
   products/products.csv
   order_items/landing/order_items_2025-*.csv
   employees/employees_dataset_large.csv      (used by notebook 03)
   ```

4. Run `01_medallion_pipeline`, then `02_sales_dashboard`.
5. `03_partitions_and_coalesce` runs on its own once its files are uploaded.

Exchange rates are fixed, illustrative values used to report revenue in USD.

## Repository layout

```
.
├── notebooks/
│   ├── 01_medallion_pipeline.ipynb
│   ├── 02_sales_dashboard.ipynb
│   └── 03_partitions_and_coalesce.ipynb
├── docs/data_dictionary.md
├── tools/check_notebooks.py
├── .github/workflows/notebook-checks.yml
├── LICENSE
└── README.md
```

## Continuous integration

Every push checks that each notebook is valid, that its Python cells parse, and that no cell output is
committed. Run the same check locally:

```bash
python tools/check_notebooks.py
```

The check is static: it does not execute Spark.

## License

Code is released under the [MIT License](LICENSE).
