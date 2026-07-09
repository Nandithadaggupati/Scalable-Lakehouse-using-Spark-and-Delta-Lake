# Scalable Lakehouse using Apache Spark & Delta Lake

A modern data lakehouse platform implemented in PySpark and Delta Lake, using a containerized multi-layered Medallion Architecture (Bronze, Silver, Gold). This system is designed to handle large-scale data engineering workloads, featuring ACID transactions, schema evolution, incremental upserts (MERGE), file-tracking idempotency, and storage optimizations.

## Architecture Overview

The system implements the **Medallion Architecture**, progressing raw data through three distinct stages of quality:

```
                  +--------------------------------+
                  |  External NYC Taxi & Food Data |
                  +--------------------------------+
                                  |
                                  v
                  +--------------------------------+
                  |  Bronze Layer (Raw Archive)    |
                  |  - Partitioned by Date         |
                  |  - Appended Metadata           |
                  +--------------------------------+
                                  |
                                  v
                  +--------------------------------+
                  |  Silver Layer (Cleaned Source) |
                  |  - Strict Schemas & Deduplication|
                  |  - Incremental Upserts (MERGE) |
                  |  - Schema Evolution Support    |
                  +--------------------------------+
                                  |
                                  v
                  +--------------------------------+
                  |  Gold Layer (Business Views)   |
                  |  - Aggregated Metrics          |
                  |  - OPTIMIZE & Z-ORDER clustering|
                  +--------------------------------+
```

1. **Bronze Layer (Raw landing & Archive)**: Ingests raw NYC Taxi (Parquet) and OpenFoodFacts (JSONL) data in append mode. Preserves raw fidelity and appends metadata (`ingestion_timestamp` and `source_file_path`). The tables are partitioned by `ingestion_date`.
2. **Silver Layer (Conformed, Typed, Cleaned)**: Restructures and cleanses data. Enforces static schemas on known columns while allowing new columns to evolve. Generates a unique cryptographic surrogate key (`trip_id` for taxi trips). Eliminates duplicates using windowing, keeping only the latest records. Performs an incremental `MERGE INTO` operation to update or insert records without duplicates.
3. **Gold Layer (Aggregated Business Views)**: Aggregates metrics exclusively from the Silver layer.
   - *Taxi Aggregation*: Groups trips by `Borough` (joined from static zone lookups) and Pickup Hour to compute total trips, average fare, and average trip duration.
   - *Food Aggregation*: Groups products by `main_category` to compute average nutritional scores and identify the top 10 categories with the highest average sugar content.
4. **Physical Optimization**: Invokes Delta Lake's `OPTIMIZE` command on Silver and Gold tables to compact small files and applies `ZORDER BY` on frequently filtered columns to enable Delta's metadata-based data skipping.

---

## Directory Structure

```
scalable-lakehouse/
├── Dockerfile                  # custom Spark image with pytest & delta-spark
├── docker-compose.yml          # registers master & worker nodes, mounts data volume
├── submission.yml              # automated execution & testing hooks
├── README.md                   # project documentation
├── data/                       # mapped local volume (mock data lake)
│   └── raw/                    # raw landing zone (Parquet, JSONL, CSV lookups)
├── src/                        # pipeline application source code
│   ├── config.py               # environment paths and Spark session variables
│   ├── mock_data_generator.py  # generates realistic test datasets if empty
│   ├── ingestion.py            # raw -> bronze ingestion & file tracking
│   ├── transformation.py       # bronze -> silver data cleaning & merges
│   ├── aggregation.py          # silver -> gold aggregations & physical optimize
│   └── main.py                 # pipeline DAG orchestrator
└── tests/                      # pytest test suite
    ├── conftest.py             # Delta-enabled spark session pytest fixture
    ├── test_ingestion.py       # test ingestion and file watermark tracking
    ├── test_transformation.py  # test upserts (MERGE) and schema evolution
    └── test_aggregation.py     # test gold aggregations
```

---

## Key Design Implementations

### 1. File-Tracking Watermarking (Idempotency)
Ingesting the same static file multiple times into the Bronze layer would normally cause duplication. To prevent this, our ingestion module scans the Bronze Delta table (if it exists) to query all distinct `source_file_path`s. It compares basenames to filter out raw files that have already been ingested. This guarantees **100% ingestion idempotency**.

### 2. Schema Evolution
When external upstream schemas change, Delta Lake allows columns to be added dynamically. We configure the Spark session with `spark.databricks.delta.schema.autoMerge.enabled = true` and use `.option("mergeSchema", "true")` during writes. Our type casting logic applies constraints strictly to *known* columns, while dynamically passing through *unknown* columns, ensuring that new columns successfully evolve without breaking downstream tasks.

### 3. Storage Optimization (Z-Ordering)
To combat the "small file problem" and accelerate search times, we run:
- `OPTIMIZE ... ZORDER BY (tpep_pickup_datetime, PULocationID)` for Taxi Silver.
- `OPTIMIZE ... ZORDER BY (code, main_category)` for Food Silver.
- `OPTIMIZE ... ZORDER BY (Borough)` for Taxi Gold.
- `OPTIMIZE ... ZORDER BY (main_category)` for Food Gold.
This organizes data physically in a multi-dimensional space, allowing Spark to skip reading whole files that do not contain relevant keys.

---

## Getting Started & Execution

### Prerequisites
- Docker & Docker Compose installed.

### Setup and Build
Run the following command to build the custom Spark image and spin up the Spark cluster (master and one worker):
```bash
docker-compose build && docker-compose up -d
```

### Run the Pipeline
Submit the main orchestrator to run the ingestion, transformation, aggregation, and physical optimization tasks end-to-end:
```bash
docker exec spark-master spark-submit /opt/spark/src/main.py
```
*(Note: If raw datasets are missing, the pipeline will automatically generate realistic mock datasets inside the `./data/raw` volume to ensure successful out-of-the-box execution.)*

### Run Tests
Execute the pytest suite within the master container to verify upserts, schema evolution, and aggregations:
```bash
docker exec spark-master pytest /opt/spark/tests/
```
