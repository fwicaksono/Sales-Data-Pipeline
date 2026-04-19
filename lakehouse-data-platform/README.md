# 🌊 Modern Medallion Lakehouse Data Platform

## 1. 📌 Project Overview
This project is a production-grade, fully containerized Data Engineering platform built on the **Medallion Lakehouse Architecture**. 

The primary objective of this pipeline is to ingest raw, monthly commercial data (Customers, Orders, Products, and Locations), clean and deduplicate the records, and transform them into a standardized Star Schema ready for Business Intelligence (BI) and analytics. 

By utilizing a Lakehouse architecture, this platform combines the immense scalability and flexibility of a Data Lake (MinIO) with the ACID transactional reliability and performance of a traditional Data Warehouse (Apache Iceberg).

---

## 2. 🧱 Architecture
The pipeline strictly adheres to the **Medallion Architecture**, progressing data through three distinct layers of refinement:

*   🥉 **Bronze (Raw Ingestion):** Acts as a pure landing zone. Data is extracted from raw local CSV files and dumped directly into the data lake without any structural changes. This ensures we always have an immutable core history to revert to if downstream logic fails.
*   🥈 **Silver (Refinement & Cleaning):** Data is refined. We handle data type casting (e.g., converting European comma-decimals to standard floats), filter out bad records, and perform intelligent Upserts (`MERGE INTO`) to guarantee zero duplicates even if the pipeline is run multiple times.
*   🥇 **Gold (Business-Ready):** Data is logically aggregated and modeled into a classic Star Schema (Fact and Dimension tables). This layer is heavily optimized for fast analytical read queries and reporting.

**Data Flow:** Local CSVs ➡️ PySpark (Bronze) ➡️ MinIO (Iceberg) ➡️ PySpark (Silver) ➡️ MinIO (Iceberg) ➡️ dbt (Gold) ➡️ PostgreSQL (Serving).

---

## 3. ⚙️ Tech Stack & Its Critical Rules

Every tool in this platform plays an explicit role. Here are the exact tools used, their purpose, and the rules applied to them in this project:

*   **🌪️ Apache Airflow (Orchestration Engine):** 
    *   **Usage:** Orchestrates all tasks across the 4 Medallion layers (`bronze_dag`, `silver_dag`, `gold_dag`, `serving_dag`).
    *   **Rule - Schedules & Incremental Processing:** Jobs are strictly scheduled to run `@monthly` with `catchup=True` starting from `2023-01-01`. Airflow iteratively generates historical DAG runs and watches for exact filenames (`*_2023_{month}.csv`) to safely partition data chronologically.
    *   **Rule - Inter-Layer Dependencies:** DAGs wait for each other exactly via `ExternalTaskSensor`. Silver will not run its month until Bronze is verified complete, eliminating race conditions.
*   **⚡ Apache Spark (Compute Engine):**
    *   **Usage:** Uses PySpark deployed across a distributed Master/Worker node architecture to read huge CSVs, apply transformations (like deduplication and String-to-Double parsing), and write parquets.
    *   **Rule - Logic Abstraction:** Airflow only triggers Spark; it NEVER transforms data itself. Heavy lifting is exclusively pushed down to the `spark/jobs/` container logic.
*   **🧊 Apache Iceberg (Table Format):**
    *   **Usage:** Deployed via Spark Catalog to physically format our raw and refined data on top of MinIO storage.
    *   **Rule - ACID & Idempotency:** Gives us the ability to use native SQL `MERGE INTO` operations at the Silver level. Iceberg guarantees that if a Spark job crashes halfway, or if a user drops updated CSV rows, the database will never corrupt or duplicate records. 
*   **✅ Great Expectations (Data Quality):** 
    *   **Usage:** Runs declarative, JSON-based validations immediately during the Bronze PySpark ingestion execution. 
    *   **Rule - Gatekeeping:** If a CSV drops containing completely unexpected `null` headers or corrupted data types, Great Expectations instantly fails the Bronze Spark job *before* corrupted bytes hit the Data Lake.
*   **🪣 MinIO (Data Lake Storage):**
    *   **Usage:** Runs an S3-compatible high-performance object storage server. 
    *   **Rule - Namespacing:** Houses exactly 1 bucket (`lakehouse`), strictly partitioned into three namespaces (`bronze`, `silver`, `gold`) representing the Medallion layer boundaries.
*   **🏗️ dbt (Dimensional Modeling):**
    *   **Usage:** Generates the Star Schema models (Fact tables and Dimension tables) out of the cleaned Silver data.
    *   **Rule - SQL Only:** All business aggregations and foreign-key dimensional shaping happen strictly via simple, software-engineered `.sql` templates dynamically rendered down to Spark SQL execution.
*   **� Docker & Docker Compose (Infrastructure):** 
    *   **Usage:** Containerizes the exact operating system, dependencies, and network space for Airflow, MinIO, Spark, and Postgres.
    *   **Rule - Immutability:** Eliminates "it works on my machine" issues by standardizing Python versions and avoiding root user conflict via official Docker Hub images.
*   **🐘 PostgreSQL (Dual-Use Relational Database):**
    *   **Usage 1 (Metadata):** Acts as Airflow's internal heartbeat database tracking which logs, tasks, and DAG runs have fired.
    *   **Usage 2 (Serving Layer):** Acts as the final output destination. Gold analytical records are synchronized from MinIO into Postgres so generic BI analytical tools (Tableau, PowerBI) can connect effortlessly via standard JDBC without needing to understand Spark or Iceberg.

---

## 4. 🚀 How to Run the Project

Follow these steps to deploy the platform on your local machine.

### Prerequisites
*   Docker installed (Docker Desktop for Mac/Windows, or Docker Engine for Linux)
*   Docker Compose installed
*   At least 8GB of RAM allocated to Docker

### Run the Pipeline

1. Clone this repository and navigate to the root folder.
2. Ensure no conflicting services are running on ports `8080`, `8081`, `9000`, `9001`, or `5432`.
3. Start the containers in detached mode:
   ```bash
   docker-compose down
   docker-compose up -d
   ```
   *(Note: The first startup will pull the official images and build the PySpark environment, which may take ~2 minutes).*

### Access Airflow
*   **Open your browser:** Navigate to http://localhost:8080
*   **Login credentials:**
    *   **Username:** admin
    *   **Password:** admin

### Trigger DAG & Upload CSV Data
1. In the Airflow UI, locate the 4 primary DAGs: `bronze_dag`, `silver_dag`, `gold_dag`, and `serving_dag`.
2. Toggle all 4 switches on the left to **Enable (Unpause)** them. Airflow will immediately begin listening and generate a DAG run for the targeted month.
3. **Upload the actual CSV files:**
   Since Docker is running a local volume mount, any file you paste into the `data/` folder on your laptop instantly appears inside the Airflow container. No command-line uploads required!
   * Open your Mac **Finder** (or VSCode file explorer).
   * Navigate to the nested directories inside this project: `lakehouse-data-platform/data/dataset/`.
   * Drag, drop, or copy your incoming CSV files directly into their respective entity folders exactly like this:
     * `lakehouse-data-platform/data/dataset/customers/customers_2023_01.csv`
     * `lakehouse-data-platform/data/dataset/orders/orders_2023_01.csv`
     * `lakehouse-data-platform/data/dataset/products/products_2023_01.csv`
     * `lakehouse-data-platform/data/dataset/location/Location.csv`
4. The exact second those physical files land in the folders, the Airflow `FileSensors` actively detect them, turn green, and seamlessly cascade the pipeline from Bronze out to Serving!

---

## 5. ✅ How to Check the Pipeline Works

To validate that your data successfully traveled from raw files to the Serving layer:

### Output Locations
*   **MinIO (Data Lake):** Go to http://localhost:9001 (admin / password123). Open the `lakehouse` bucket. You should see three distinct folders: `bronze/`, `silver/`, and `gold/`, containing Iceberg metadata and Parquet data files.
*   **Spark Master UI:** Go to http://localhost:8081 to verify that your Spark compute jobs succeeded without memory errors.

### Validation Checks
To ensure data integrity, connect to the PostgreSQL Serving database:
```bash
docker exec -it lakehouse-data-platform-postgres-1 psql -U data_engineer -d lakehouse
```
Run validation queries:
*   **Row Counts Match:** `SELECT COUNT(*) FROM fact_orders;` (Ensure this aligns with your raw CSV row counts).
*   **Schema is Correct:** `\d fact_orders` (Verify columns like `sales` and `profit` are correctly cast as numeric types).
*   **No Unexpected Nulls:** `SELECT COUNT(*) FROM fact_orders WHERE order_id IS NULL;` (Should return 0).
*   **Data is Up-to-Date:** The `year` and `month` columns in `fact_orders` should match the latest batch you uploaded.

---

## 6. 📏 Project Rules & Conventions

To maintain a pristine and scalable repository, strictly adhere to the following rules:

*   **📁 Folder Structure Conventions:**
    *   `airflow/dags/` → strictly for orchestration logic (Airflow DAG definitions). No heavy processing code here.
    *   `spark/jobs/` → the PySpark transformation scripts doing the actual heavy lifting.
    *   `dbt/` → dimensional SQL modeling.
    *   `data/` → physical mount point for raw incoming datasets.
*   **📝 Naming Conventions:**
    *   DAGs: `<layer>_dag.py` (e.g., `bronze_dag.py`).
    *   MinIO Tables: prefixed by layer (e.g., `raw_orders`, `refined_orders`).
*   **🛡️ Idempotency (Safe to Re-run):** Every single script and DAG is designed to be idempotent. If a pipeline fails midway, or if you upload an updated file for an existing month, you can safely "Clear" the task in Airflow. The pipeline uses `MERGE INTO` table operations—it will intelligently update existing rows and insert new ones without EVER creating duplicates.
*   **⚙️ Data Contract Expectations:** Incoming files must adhere to the `_YYYY_MM` naming convention (e.g., `customers_2023_01.csv`) so Airflow sensors can accurately partition the temporal batches.

---

## 7. 🔄 Pipeline Workflow (DETAILED)

This section dissects exactly what happens under the hood during a pipeline run.

### Step 1: Data Ingestion (Bronze Layer)
*   **Purpose:** Securely ingest raw data from local disk into the scalable Data Lake.
*   **Input:** Source CSV files (Customers, Orders, Products, Location).
*   **Output:** Raw Iceberg Parquet tables stored in the `bronze` namespace in MinIO.
*   **Tools:** Python, Airflow FileSensors, PySpark.
*   **Process:**
    *   Airflow senses the arrival of a new monthly file.
    *   It triggers a parameterized PySpark task.
    *   **Data Validation:** Before anything is written, PySpark triggers **Great Expectations**. It validates the DataFrame against the `bronze_validation_suite.json` rules to guarantee schema conformity (e.g., ensuring column names and types are exactly what we expect).
    *   Finally, Spark reads the CSV, sanitizes column headers to remove spaces, and writes the exact raw history to MinIO.

### Step 2: Data Cleaning (Silver Layer)
*   **Purpose:** Cleanse, standardize, and enforce data quality onto the raw data.
*   **Input:** Bronze Iceberg tables.
*   **Output:** Clean, structured Iceberg tables stored in the `silver` namespace.
*   **Tools:** PySpark.
*   **Process:**
    *   Airflow's `ExternalTaskSensor` waits for the Bronze layer's month to complete.
    *   Spark reads the Bronze tables.
    *   **Transformations:**
        *   Regex is used to replace European comma decimals with standard machine dots (e.g. `207,846` -> `207.846`).
        *   Fields are cast to strict types (e.g. Double, Integer).
        *   Duplicates are purged based on primary keys.
    *   Data is written back natively using an Upsert (`MERGE INTO`) to guarantee Idempotency.

### Step 3: Data Aggregation & Modeling (Gold Layer)
*   **Purpose:** Restructure the normalized Silver data into a denormalized Star Schema optimized for analytics and reporting.
*   **Input:** Silver Iceberg tables.
*   **Output:** Analytics-ready Star Schema facts and dimensions.
*   **Tools:** dbt (Data Build Tool), executing via Spark SQL.
*   **Process:**
    *   dbt connects to the Spark cluster.
    *   It executes declarative `.sql` files to generate `dim_customers`, `dim_products`, `dim_location`, and incrementally merges new transactional data into `fact_orders`.
    *   Complex date strings (`DD/MM/YYYY`) are structurally cast into native Spark Date formats optimized for partitioning.

### Step 4: Serving Export
*   **Purpose:** Move the heavy analytical data to a low-latency relational database for dashboard connectivity.
*   **Process:** A final Spark job takes the fast-read Gold tables and writes them directly into the PostgreSQL transactional database, where BI tools connect to serve business intelligence dashboards to stakeholders.
