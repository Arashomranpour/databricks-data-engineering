# Databricks & Data Engineering

[![Notebook checks](https://github.com/Arashomranpour/databricks-data-engineering/actions/workflows/notebook-checks.yml/badge.svg)](https://github.com/Arashomranpour/databricks-data-engineering/actions/workflows/notebook-checks.yml)
![Databricks](https://img.shields.io/badge/Databricks-Unity%20Catalog-FF3621?logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-Spark%20SQL-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-MERGE-00ADD4)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

A retail lakehouse on Databricks: raw multi-country sales files become a cleaned star schema with data
quality checks, a sales dashboard, and a hands-on study of how Spark partitioning behaves.

**At a glance:** 183K order lines across 92 daily files · 300K customers · 50K products · 7 currencies

**Contents:** [The problem](#the-problem) · [Skills](#what-this-project-demonstrates) ·
[Architecture](#architecture) · [Pipeline](#notebook-01--medallion-pipeline) ·
[Dashboard](#notebook-02--sales-dashboard) · [Partitioning](#notebook-03--partitions-and-coalesce) ·
[Data model](#gold-data-model) · [Getting started](#getting-started) ·
[Troubleshooting](#troubleshooting) · [Next steps](#next-steps)

## The problem

Sales data arrives as CSV files: one folder of daily order lines and a handful of reference files for
products, brands, categories, customers and dates. It cannot be reported on as it is. Numbers carry
units and currency symbols, one quantity is spelled out as a word, codes are written in several ways,
and orders are priced in seven currencies.

This project turns those files into tables an analyst can trust, answers business questions from them,
and then looks under the hood at how Spark divides the work.

| Business question | Where it is answered |
|---|---|
| How much do we sell, and how is it trending? | KPI tiles and daily revenue with a 7-day average |
| Which categories, brands and products drive revenue? | Category and brand charts, top products per category |
| When do customers buy? | Orders by weekday and hour |
| Do the mobile app and website perform differently? | Monthly revenue by channel |
| What do coupons change? | Order value and effective discount per coupon |
| Who are our most valuable customers? | Country and region breakdown, RFM segments |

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

| Layer | Purpose | Rule it follows | Main tables |
|---|---|---|---|
| **Bronze** | Keep what arrived | No cleaning; every column is text | `brands`, `categories`, `customers`, `calendar`, `products`, `order_items` |
| **Silver** | Make it correct | Typed, standardised, one row per key | The same entities, plus `order_items_quarantine` |
| **Gold** | Make it useful | Modelled for reporting | `fact_sales`, dimensions, `fx_rates`, `customer_features` |

Keeping the layers separate means a cleaning rule can be changed and replayed from Bronze without
loading the source files again.

## Notebook 01 · Medallion pipeline

[`01_medallion_pipeline.ipynb`](notebooks/01_medallion_pipeline.ipynb)

### Bronze: ingestion

- A configuration dictionary describes the reference sources, and one `read_raw` function loads every file type.
- An explicit all-text schema prevents values from silently becoming NULL.
- `_source_file` and `_ingested_at` record the lineage of every row.
- A reusable `profile` function counts missing and distinct values before any cleaning decision is made.

### Silver: cleaning

Reference data is cleaned with a mix of **Spark SQL** (brands, categories, customers) and **PySpark**
(products, calendar), to show both styles on real problems.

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

The row counts describe the raw files.

### Quarantine: rejected rows stay visible

```mermaid
flowchart LR
    R["Raw order line"] --> T["Safe type casts"]
    T --> V{"Passes all rules?"}
    V -->|Yes| U["Keep latest version<br/>per order line"]
    U --> S[("silver.order_items")]
    V -->|No| Q[("silver.order_items_quarantine<br/>reason + original record")]
```

An order line is rejected for a missing key, an unreadable timestamp, an invalid quantity, price,
discount or tax, or a product that does not exist. All reasons that apply are recorded together.

### Incremental loading

1. **Backfill:** August and September are loaded into Bronze and cleaned into Silver.
2. **Increment:** October is appended to Bronze and cleaned by the same function.
3. **Upsert:** `MERGE INTO` matches on `order_id` and `item_seq`, updating existing lines and inserting new ones.
4. **Replay:** the merge runs a second time to show that repeating a batch adds no duplicates.
5. **Audit:** `DESCRIBE HISTORY` shows what each Delta operation changed.

### Gold: modelling and features

Every order line is priced, converted to USD and enriched:

| Feature group | Columns | Definition |
|---|---|---|
| Money | `gross_amount` | Quantity × unit price |
| | `discount_amount` | Gross × discount percentage |
| | `net_amount` | Gross − discount + tax |
| | `*_usd` | Each amount × the currency's USD rate |
| Time | `order_hour`, `day_part` | Night (0–5), Morning (6–11), Afternoon (12–17), Evening (18–23) |
| Basket | `lines_in_order`, `has_coupon` | Order size and coupon use |
| Behaviour | `customer_order_number`, `is_repeat_order` | Position of the order in the customer's history |
| Product | `weight_class`, `volume_cm3` | Light (under 200 g), Medium (under 500 g), Heavy; box volume |

Exchange rates are fixed, illustrative values used to report revenue in USD.

### Customer segmentation (RFM)

Each known customer is scored on **recency** and **monetary value** (quartiles from 1 to 4, where 4 is
best) and on **frequency** (1, 2, or 3 for three or more orders). Rules are applied from top to bottom:

| Segment | Rule | Suggested use |
|---|---|---|
| Champions | Recent, repeat and high spending | Reward and retain |
| Loyal | Recent and repeat | Grow basket size |
| Recent one-time | Recent, one order | Encourage a second order |
| At risk | Repeat, not recent | Win back |
| Lapsed one-time | One order, not recent | Low-cost reactivation |

### Data quality checks

The run stops with an error if any of these fails:

- Order lines, products and customers each have a unique key.
- Every sale has a product, a calendar date and a USD amount.
- Every customer maps to a sales region.
- Every Bronze order line ends up in either Silver or quarantine.

## Notebook 02 · Sales dashboard

[`02_sales_dashboard.ipynb`](notebooks/02_sales_dashboard.ipynb)

A **serving view**, `gold.v_sales`, joins the fact table to its dimensions once, so every query stays
short and consistent. Month and channel **widgets** filter the whole notebook.

| Section | Content |
|---|---|
| Headline KPIs | Net revenue, orders, units, average order value, active customers, coupon share |
| Revenue trend | Daily revenue with a 7-day rolling average from a window function |
| What sells | Revenue by category, top 10 brands, top 3 products in each category |
| When people buy | Heatmap of orders by weekday and hour |
| Channels and coupons | Monthly revenue by channel, order value and discount per coupon |
| Who buys | Revenue by country and region, customers by RFM segment |

Aggregations are written in both SQL and the DataFrame API, and charts are drawn with matplotlib. The
same view can also feed a Databricks AI/BI dashboard.

## Notebook 03 · Partitions and coalesce

[`03_partitions_and_coalesce.ipynb`](notebooks/03_partitions_and_coalesce.ipynb)

A **partition** is the piece of data one task processes. Too few leave the cluster idle; too many add
overhead and create tiny files. The notebook measures partition sizes with `spark_partition_id()`
instead of assuming them.

| Experiment | What to observe |
|---|---|
| Reading one file and 92 files | How file layout sets the starting partition count |
| `repartition(n)` | A shuffle that spreads rows evenly |
| `repartition(n, column)` | Equal keys stay together, but balance is not guaranteed |
| `repartitionByRange` | Each partition holds a continuous range of values |
| `coalesce(n)` | Merges partitions without a shuffle and cannot increase them |
| Physical plans | `Exchange` compared with `Coalesce` |
| SQL hints | The same controls inside a query |
| `coalesce(1)` and `repartition(1)` | How the choice affects the parallelism of earlier steps |
| Writing files | Partition count, `partitionBy` and `maxRecordsPerFile` determine file output |
| Partition pruning | `PartitionFilters` skipping whole folders |
| Compaction | 92 small CSV files rewritten as a few Parquet files |
| Shuffle partitions | The setting and the effect of Adaptive Query Execution |
| Skew and salting | Spreading a dominant key across several partitions |

### Quick reference

| Need | Use | Shuffle? |
|---|---|---|
| More partitions, or an even spread | `repartition(n)` | Yes |
| Co-locate rows by key | `repartition(n, col)` | Yes |
| Ordered ranges | `repartitionByRange(n, col)` | Yes |
| Fewer partitions, cheaply | `coalesce(n)` | No |
| One output file after heavy work | `repartition(1)` | Yes |
| Folders for pruning | `write.partitionBy(col)` on a low-cardinality column | No |
| Limit file size | `maxRecordsPerFile` | No |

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

The **grain** of `fact_sales` is one row per order line. Column-level details are in the
[data dictionary](docs/data_dictionary.md).

## Design decisions

| Decision | Reason |
|---|---|
| Bronze is all text | A bad value cannot silently turn into NULL during ingestion |
| Rejected rows are kept | Each has its reason and original record, ready to investigate and replay |
| One cleaning function for backfill and increment | Both batches follow identical rules |
| The calendar trusts only the date | `dropDuplicates` could keep a row with the wrong weekday |
| Regions join on country and state | State codes such as `WA` exist in more than one country |
| Unknown customers stay in the facts | Their revenue is real, so the dashboard labels them `Unknown` |
| Money uses `DECIMAL` | Avoids floating-point rounding in financial columns |
| No RDD calls | The partition study uses APIs available on serverless compute |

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

Running the whole pipeline notebook again rebuilds the tables from the start.

## Troubleshooting

| Symptom | What to do |
|---|---|
| `Upload the CSV files first` | Check the folder names under the volume against the list above |
| No permission to create a catalog | Set `CATALOG` to an existing catalog in all three notebooks |
| Dashboard cannot find a table | Run notebook 01 to the end first |
| Region check fails with new data | Add the country and state pair to `region_map` |
| USD check fails with new data | Add the currency to `USD_RATES` |
| Notebook 03 cannot find a file | Upload the employee file and the order files |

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

## Next steps

- Ingest new files automatically with Auto Loader.
- Schedule the pipeline and dashboard refresh as a Databricks job.
- Join daily exchange rates on the order date.
- Keep customer history with slowly changing dimensions.
- Turn the quality checks into pipeline expectations with monitoring.

## Continuous integration

Every push checks that each notebook is valid, that its Python cells parse, and that no cell output is
committed. Run the same check locally:

```bash
python tools/check_notebooks.py
```

The check is static: it does not execute Spark.

## License

Code is released under the [MIT License](LICENSE).
