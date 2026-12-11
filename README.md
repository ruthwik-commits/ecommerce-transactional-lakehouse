# E-commerce Order and Inventory Lakehouse Management

## 1. Project Overview

This project implements a transactional Lakehouse solution for an e-commerce platform using Apache Spark, PySpark and Apache Hudi.

The solution manages order lifecycle changes, payment updates and inventory movements while addressing data quality issues, duplicate records and late-arriving events. It supports initial data ingestion, incremental processing, transactional UPSERT operations, historical data retrieval and analytical reporting.

The implementation follows a Medallion Architecture consisting of Bronze, Silver and Gold layers, with a separate Quarantine zone for rejected and superseded records.

## 2. Project Objectives

- Ingest and validate the four supplied e-commerce datasets.
- Preserve the original source files without modification.
- Perform schema validation, data profiling, cleaning and deduplication using PySpark.
- Maintain invalid records in a separate Quarantine zone with appropriate failure reasons.
- Implement transactional order and inventory tables using Apache Hudi.
- Handle incremental updates, duplicate events and late-arriving records.
- Retrieve historical table versions using native Hudi time travel.
- Generate analytical reports for business reporting and inventory management.

## 3. Technology Stack

| Technology                | Version / Configuration |
| ------------------------- | ----------------------- |
| Operating System          | Ubuntu 24.04 (WSL2)     |
| Programming Language      | Python 3.12             |
| Java                      | OpenJDK 17              |
| Processing Engine         | Apache Spark 3.5.5      |
| Python API                | PySpark                 |
| Lakehouse Format          | Apache Hudi 1.0.2       |
| Scala Binary Version      | 2.12                    |
| Configuration             | YAML                    |
| Storage                   | Local filesystem        |
| Bronze Storage Format     | Parquet                 |
| Silver Storage Format     | Hudi Copy-on-Write      |
| Quarantine Storage Format | Parquet                 |
| Gold Storage Format       | CSV                     |

## 4. Input Datasets

The project uses the four original CSV files supplied with the assignment.

| Dataset                 |  Records | Columns | Business Key |
| ----------------------- | -------: | ------: | ------------ |
| orders_initial.csv      |     1000 |      10 | order_id     |
| orders_updates.csv      |      220 |      10 | order_id     |
| inventory_initial.csv   |      150 |       7 | product_id   |
| inventory_movements.csv |      320 |       7 | movement_id  |
| **Total**               | **1690** |         |              |

All original source files are preserved in the raw directory. SHA-256 checksums are used to verify source data integrity before and after processing.

## 5. System Architecture

```text
Original CSV Datasets
          |
          v
    Bronze Layer
    Raw Parquet Data
          |
          v
   PySpark Data Quality
   - Schema validation
   - Type conversion
   - String standardization
   - Business validation
   - Deduplication
          |
          +----------------------+
          |                      |
          v                      v
    Silver Layer           Quarantine Layer
    Apache Hudi            Rejected Records
    - Orders               Failure Reasons
    - Inventory
    - Inventory Movements
          |
          +----------------------+
          |                      |
          v                      v
    Hudi Time Travel         Gold Layer
    Historical Analysis      Analytical Reports
```

### Bronze Layer

The Bronze layer contains the ingested source datasets stored in Parquet format. All source columns are initially read as strings to preserve malformed values before validation.

Initial profiling includes record counts, missing-value counts, duplicate counts and schema verification.

### Silver Layer

The Silver layer contains validated, standardized and deduplicated transactional data stored in Apache Hudi Copy-on-Write tables.

The order and inventory tables support incremental UPSERT operations, while the inventory movement table maintains the applied unique transactions.

### Quarantine Layer

The Quarantine layer stores invalid, duplicate, superseded and unapplicable records separately from the valid transactional data.

Rejected records retain their original source field values, source information and `dq_failure_reason`, allowing failures to be investigated without silently discarding data.

### Gold Layer

The Gold layer contains analytical CSV reports generated from the final processed Hudi tables. All analytical reports are written using overwrite mode.

## 6. Project Directory Structure

```text
ecommerce_lakehouse/
├── configs/
│   ├── ecommerce_prod.yml
│   ├── raw_manifest.json
│   └── raw_checksums.sha256
├── raw/
│   ├── orders_initial.csv
│   ├── orders_updates.csv
│   ├── inventory_initial.csv
│   ├── inventory_movements.csv
│   └── README.txt
├── src/
│   ├── common.py
│   ├── data_ingestion.py
│   ├── data_quality.py
│   ├── lakehouse_implementation.py
│   ├── time_travel.py
│   ├── consumption_analytics.py
│   └── reference_checks.py
├── scripts/
│   ├── spark_common.sh
│   ├── ingestion_spark_submit.sh
│   ├── lakehouse_spark_submit.sh
│   └── analytics_spark_submit.sh
├── processed/
│   ├── bronze/
│   ├── silver/
│   ├── quarantine/
│   ├── gold/
│   └── run_manifest.json
├── screenshots/
├── requirements.txt
└── README.md
```

## 7. Configuration Management

The `configs/ecommerce_prod.yml` file centrally manages input paths, output paths, Spark settings, Hudi settings, record keys, event ordering fields, validation rules and analytical thresholds.

Relative filesystem paths are resolved against the project directory to improve portability and avoid machine-specific hardcoded paths.

## 8. Data Quality and Validation

### Order Validation Rules

| Attribute      | Validation                             |
| -------------- | -------------------------------------- |
| order_id       | Must not be null or blank              |
| customer_id    | Must not be null or blank              |
| product_id     | Must not be null or blank              |
| quantity       | Must be a positive integer             |
| unit_price     | Must be finite and nonnegative         |
| order_status   | Must contain an allowed order status   |
| payment_status | Must contain an allowed payment status |
| order_date     | Must be a valid timestamp              |
| updated_at     | Must be a valid timestamp              |
| event_sequence | Must be a positive integer             |

### Inventory Validation Rules

| Attribute          | Validation                                 |
| ------------------ | ------------------------------------------ |
| product_id         | Must not be null or blank                  |
| available_quantity | Must be a nonnegative integer              |
| category           | Must belong to an allowed product category |
| updated_at         | Must be a valid timestamp                  |
| event_sequence     | Must be a positive integer                 |

### Inventory Movement Validation Rules

| Attribute      | Validation                            |
| -------------- | ------------------------------------- |
| movement_id    | Must not be null or blank             |
| product_id     | Must not be null or blank             |
| quantity       | Must be a positive integer            |
| movement_type  | Must contain an allowed movement type |
| movement_date  | Must be a valid timestamp             |
| updated_at     | Must be a valid timestamp             |
| event_sequence | Must be a positive integer            |

String values are trimmed, and identifiers, statuses and categories are standardized to uppercase. Invalid values are routed to the Quarantine layer with appropriate failure reasons.

The original CSV files are not manually modified during any stage of processing.

## 9. Apache Hudi Lakehouse Implementation

Apache Hudi Copy-on-Write tables are used to maintain transactional order and inventory records.

### 9.1 Order Processing

The initial valid order records are inserted into the Hudi orders table. Incremental order events are subsequently processed using UPSERT operations.

The `order_id` attribute is used as the Hudi record key.

The implementation uses `event_sequence` as the primary business ordering field, as specified in the supplied dataset documentation.

Within an incoming batch, records with the same event sequence are ordered using `updated_at`, followed by deterministic conflict resolution where necessary. Events tied with the stored state are treated as replays.

### 9.2 Duplicate and Late-Arriving Events

Duplicate events are identified and handled before transactional processing.

A late-arriving event with a lower event sequence cannot overwrite a record representing a newer business state, even when the incoming event has a later `updated_at` timestamp.

For example:

| Attribute      | Superseded Event    | Retained Event      |
| -------------- | ------------------- | ------------------- |
| event_sequence | 1                   | 2                   |
| updated_at     | 2026-10-21 08:00:00 | 2026-10-20 10:00:00 |

The record with event sequence 2 is retained because the business event sequence takes precedence over the update timestamp.

All 15 stale events in the supplied order update dataset were successfully superseded.

### 9.3 Inventory Movement Processing

Inventory quantities are updated using unique inventory movement transactions.

| Movement Type | Stock Effect      |
| ------------- | ----------------- |
| PURCHASE      | Subtract quantity |
| RETURN        | Add quantity      |
| RESTOCK       | Add quantity      |
| DAMAGE        | Subtract quantity |

The `product_id` attribute identifies inventory records, while `movement_id` uniquely identifies movement transactions.

Movements are processed per product using movement date, event sequence, update timestamp and movement ID to establish deterministic ordering.

Duplicate movements are prevented from affecting stock more than once. Transactions that would produce negative running stock are rejected.

Movements referencing products without valid opening inventory are quarantined rather than assigning an artificial opening balance.

The inventory revision is derived from the opening event sequence and the number of applied movements. The latest relevant update timestamp is used for inventory Hudi record ordering.

Inventory balances are calculated from opening stock and unique applied movements rather than repeatedly subtracting movements from an already updated balance.

## 10. Execution Results

The complete pipeline was executed successfully using PySpark and Apache Hudi on a local filesystem.

### 10.1 Data Quality and Deduplication Results

| Dataset             | Raw Records | Invalid Records | Duplicates Removed | Accepted Records |
| ------------------- | ----------: | --------------: | -----------------: | ---------------: |
| Initial Orders      |        1000 |               5 |                  0 |              995 |
| Order Updates       |         220 |              10 |                 15 |              195 |
| Initial Inventory   |         150 |               3 |                  1 |              146 |
| Inventory Movements |         320 |               8 |                 12 |              300 |
| **Total**           |    **1690** |          **26** |             **28** |         **1636** |

Accepted records represent the records remaining after dataset-level validation and deduplication, before subsequent event-ordering and inventory relationship checks.

### 10.2 Order UPSERT Results

| Metric                  | Result |
| ----------------------- | -----: |
| Initial valid orders    |    995 |
| Existing orders updated |    120 |
| New orders inserted     |     60 |
| Superseded stale events |     15 |
| Final order records     |   1055 |

### 10.3 Inventory Processing Results

| Metric                                    | Result |
| ----------------------------------------- | -----: |
| Valid unique movements                    |    300 |
| Successfully applied movements            |    295 |
| Movements without valid opening inventory |      5 |
| Negative stock rejections                 |      0 |
| Final inventory products                  |    146 |
| Updated inventory products                |    126 |

The execution results were reconciled against independently calculated reference results.

## 11. Time Travel and Historical Analysis

Apache Hudi's native `as.of.instant` functionality is used to retrieve historical table versions from the transaction timeline.

Two committed order table versions were generated during execution.

| Table Version       | Hudi Commit ID    | Records |
| ------------------- | ----------------- | ------: |
| Initial Version     | 20261201103758452 |     995 |
| Incremental Version | 20261201103910385 |    1055 |

Historical and current records are compared using `order_id` to identify changes in order status and payment status.

### Historical Comparison Results

| Metric                                | Result |
| ------------------------------------- | -----: |
| Historical order records              |    995 |
| Current order records                 |   1055 |
| Orders with changed status or payment |    113 |

Examples of historical changes observed during execution:

| Order ID | Previous Order Status | Current Order Status | Previous Payment | Current Payment |
| -------- | --------------------- | -------------------- | ---------------- | --------------- |
| O00023   | PLACED                | CONFIRMED            | PENDING          | REFUNDED        |
| O00038   | CONFIRMED             | SHIPPED              | PAID             | FAILED          |
| O00050   | SHIPPED               | CANCELLED            | FAILED           | PAID            |

These changes represent the supplied source events and demonstrate the ability to retrieve and compare historical transactional states.

The historical comparison uses native Hudi table versions rather than separate manually maintained CSV snapshots. An additional historical order changes report is generated for analysis.

## 12. Consumption Layer and Business Analytics

Six mandatory analytical reports are generated from the final Hudi snapshots.

### 12.1 Total Orders by Order Status

| Order Status | Total Orders |
| ------------ | -----------: |
| CANCELLED    |          120 |
| CONFIRMED    |          229 |
| DELIVERED    |          283 |
| PLACED       |          199 |
| SHIPPED      |          224 |
| **Total**    |     **1055** |

**Business application:** Supports order lifecycle monitoring, cancellation analysis and fulfilment planning.

### 12.2 Total Revenue from Successfully Paid Orders

Revenue is calculated as:

Total Paid Revenue = SUM(quantity × unit_price)

Only records with payment status PAID are included.

**Total paid order value: 1,183,552.69**

The dataset does not specify a currency. This metric represents paid order value rather than accounting-recognized revenue.

**Business application:** Supports payment monitoring, revenue reporting and financial reconciliation.

### 12.3 Products with Highest Order Quantities

| Rank | Product ID | Total Order Quantity |
| ---: | ---------- | -------------------: |
|    1 | P0022      |                   48 |
|    2 | P0115      |                   47 |
|    3 | P0078      |                   43 |
|    4 | P0091      |                   41 |
|    5 | P0148      |                   41 |
|    6 | P0143      |                   39 |
|    7 | P0004      |                   38 |
|    8 | P0104      |                   38 |
|    9 | P0114      |                   38 |
|   10 | P0041      |                   35 |

**Business application:** Identifies products with high gross order demand and supports purchasing and inventory planning.

### 12.4 Products with Low Available Inventory

A configurable threshold of fewer than 10 available units is used to identify low-stock products.

| Product ID | Category    | Warehouse | Available Quantity |
| ---------- | ----------- | --------- | -----------------: |
| P0025      | ELECTRONICS | WH03      |                  0 |
| P0017      | BOOKS       | WH02      |                  3 |
| P0057      | HOME        | WH02      |                  5 |
| P0118      | APPAREL     | WH02      |                  6 |

**Business application:** Supports replenishment decisions and stockout prevention. Product P0025 is currently out of stock in the processed dataset.

### 12.5 Paid Orders Where Shipping Has Not Started

Orders with payment status PAID and order status PLACED or CONFIRMED are identified.

**Total qualifying orders: 269**

Cancelled orders are excluded because they are not pending shipments.

**Business application:** Helps fulfilment teams identify paid orders requiring shipping preparation and follow-up.

### 12.6 Inventory Movement Summary

| Movement Type | Movement Count | Total Quantity |
| ------------- | -------------: | -------------: |
| DAMAGE        |             46 |            453 |
| PURCHASE      |            157 |           1637 |
| RESTOCK       |             49 |            516 |
| RETURN        |             43 |            458 |
| **Total**     |        **295** |       **3064** |

**Business application:** Supports inventory reconciliation, replenishment planning, returns monitoring and damaged-stock analysis.

## 13. Analytical Output Files

The analytical reports are stored under `processed/gold/`.

| Report Directory           | Description                             |
| -------------------------- | --------------------------------------- |
| orders_by_status           | Order status distribution               |
| total_revenue              | Total paid order value                  |
| top_products               | Products ranked by order quantity       |
| low_stock_products         | Products below the inventory threshold  |
| paid_unshipped_orders      | Paid orders awaiting shipping           |
| inventory_movement_summary | Applied inventory movements by type     |
| historical_order_changes   | Additional historical comparison report |

Each report is written as a CSV data part within its corresponding Spark output directory using overwrite mode.

## 14. Instructions to Execute

### Prerequisites

- Python 3.12
- Java 17
- Internet connectivity for initial Hudi dependency resolution
- Local filesystem access

### Environment Setup

```bash
python3 -m venv .venv
source .venv/bin/activate

python -m pip install -r requirements.txt

export JAVA_HOME=$(dirname "$(dirname "$(readlink -f "$(which javac)")")")
export PATH="$JAVA_HOME/bin:$PATH"

mkdir -p logs
set -o pipefail
```

### Step 1: Verify Raw Dataset Integrity

```bash
sha256sum -c configs/raw_checksums.sha256
```

### Step 2: Execute Bronze Ingestion

```bash
bash scripts/ingestion_spark_submit.sh \
    2>&1 | tee logs/01_ingestion.log
```

### Step 3: Execute Data Quality and Lakehouse Processing

```bash
bash scripts/lakehouse_spark_submit.sh \
    2>&1 | tee logs/02_lakehouse.log
```

### Step 4: Execute Time Travel and Analytics

```bash
bash scripts/analytics_spark_submit.sh \
    2>&1 | tee logs/03_analytics.log
```

### Step 5: Validate Results

```bash
python src/reference_checks.py
sha256sum -c configs/raw_checksums.sha256
```

Each execution stage should complete successfully before proceeding to the next.

The reference checker uses an independent standard-library implementation to validate expected results. The actual data processing pipeline is implemented using PySpark.

## 15. Execution Evidence

The screenshots directory contains execution evidence for the assignment.

| Screenshot                        | Description                                  |
| --------------------------------- | -------------------------------------------- |
| 01_raw_data_verification.png      | Raw record counts and integrity verification |
| 02_bronze_ingestion.png           | Successful Bronze ingestion                  |
| 03_data_profiling.png             | Initial data profiling                       |
| 04_data_quality_deduplication.png | Validation and deduplication results         |
| 05_quarantine_failure_reasons.png | Data quality failure reasons                 |
| 06_hudi_order_upsert.png          | Initial and incremental order commits        |
| 07_late_arriving_events.png       | Stale event protection                       |
| 08_inventory_upsert.png           | Inventory movement application               |
| 09_hudi_metadata_timeline.png     | Hudi metadata and transaction timeline       |
| 10_time_travel_comparison.png     | Historical and current order comparison      |
| 11_orders_by_status.png           | Order status report                          |
| 12_total_revenue.png              | Paid revenue report                          |
| 13_top_products.png               | Highest order quantity products              |
| 14_low_stock_products.png         | Low-stock products report                    |
| 15_paid_unshipped_orders.png      | Paid orders awaiting shipping                |
| 16_inventory_movement_summary.png | Inventory movement summary                   |

## 16. Implementation Assumptions and Limitations

- The low-stock threshold is configured as fewer than 10 units.
- The highest order quantity report displays the top 10 products.
- Source timestamp timezone information is unspecified; timestamps are interpreted consistently as UTC.
- Event sequence is the primary ordering field for order updates.
- Paid revenue includes records with PAID payment status regardless of order status.
- Gross order demand includes cancelled orders.
- Inventory movements without valid opening inventory are quarantined.
- Otherwise valid orders referencing invalid inventory records are retained because order and inventory feeds are processed independently.
- The Hudi cleaner retains 10 commits to support historical retrieval in this assignment.
- The implementation uses a bounded initial and incremental batch-processing workflow rather than continuous streaming.
- Re-executing the complete Lakehouse script rebuilds the initial tables and generates a new transaction history. Previously captured commit IDs and execution screenshots may therefore change.
- Concurrent writes and production-scale distributed storage are outside the scope of this local implementation.

## 17. Assignment Requirement Coverage

| Evaluation Component                                   | Implementation                                                                                                |
| ------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------- |
| ETL, Data Cleaning, DQ and Lakehouse UPSERT — 10 Marks | Bronze ingestion, validation, quarantine, deduplication, transactional Hudi tables and incremental processing |
| Time Travel and Historical Analysis — 5 Marks          | Native Hudi historical retrieval and comparison of committed table versions                                   |
| Consumption Layer and Analytical Queries — 5 Marks     | Six analytical CSV reports and business interpretation                                                        |

## 18. Conclusion

The project successfully demonstrates an end-to-end transactional Lakehouse for e-commerce order and inventory management.

The implementation preserves original input datasets, performs data quality validation, handles duplicate and late-arriving events, maintains transactional records using Apache Hudi and retrieves historical table versions through native time travel.

The final analytical reports provide actionable insights into order fulfilment, paid revenue, product demand, inventory availability and stock movements.

The completed solution demonstrates the application of modern Lakehouse technologies to transactional data engineering and business reporting.

## 19. References

- Apache Spark Documentation: https://spark.apache.org/docs/3.5.5/
- Apache Hudi Documentation: https://hudi.apache.org/docs/1.0.2/
- Apache Hudi Configuration Reference: https://hudi.apache.org/docs/1.0.2/configurations/
- Apache Hudi Table Types: https://hudi.apache.org/docs/1.0.2/table_types/
- Assignment #1: E-commerce Order and Inventory Lakehouse Management — Instructions and Evaluation Rubric.
- Original assignment dataset README.txt.
