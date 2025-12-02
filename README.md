# Supply-Chain Streaming + Batch Pipeline

**Kafka → PySpark Structured Streaming → Parquet (bronze/silver) → Airflow batch KPIs**
A self-contained, Dockerized intermediate data-engineering project demonstrating a supply-chain pipeline (events generator → real-time ETL → daily batch KPI). Implements joins, windowing, UDFs, watermarking, checkpointing, AQE, DPP, skew handling techniques and many other production patterns.

---

## Table of contents

* [What this repo contains](#what-this-repo-contains)
* [Architecture overview](#architecture-overview)
* [Prerequisites](#prerequisites)
* [Quick start — build & run](#quick-start--build--run)
* [How to test & verify outputs](#how-to-test--verify-outputs)
* [Important env vars & file layout](#important-env-vars--file-layout)
* [Key files explained (quick map)](#key-files-explained-quick-map)
* [Where each requested feature is implemented](#where-each-requested-feature-is-implemented)
* [Common troubleshooting & debugging tips](#common-troubleshooting--debugging-tips)
* [Development notes & production considerations](#development-notes--production-considerations)
* [License & contributors](#license--contributors)

---

## What this repo contains

* `docker-compose.yml` — orchestrates Zookeeper, Kafka, Spark (master/worker/streaming), producer, and Airflow.
* `producer/` — Dockerfile + `producer.py` that generates synthetic supply-chain events into Kafka.
* `spark/app.py` — PySpark Structured Streaming job that reads Kafka, cleans/enriches, aggregates (windowed), and writes parquet with durable checkpointing.
* `spark/data/` — static dimension CSVs used for broadcast joins (`dim_lanes.csv`, `dim_carriers.csv`).
* `airflow/` — Dockerfile and DAGs:

  * `airflow/dags/supply_chain_kpi_dag.py` — DAG that orchestrates daily KPI job and validation.
  * `airflow/dags/daily_kpi_job.py` — PySpark batch job reading parquet and producing daily KPIs.
* `data/output/` (host) — shared mount where streaming parquet and KPI outputs land.
* `.env` — basic environment variables (topic name, messages per second).

---

## Architecture overview

1. **Producer** publishes JSON shipment events to Kafka topic `events`.
2. **Spark Structured Streaming** (`spark-streaming` container) consumes Kafka:

   * parses JSON → casts time columns → data cleaning & deduplication → broadcast joins with small dimensions → windowed aggregation (10m windows, 5m slide) → writes micro-batches to Parquet using `foreachBatch`.
   * Checkpoint stored under the same host-mounted output path for durability.
3. **Airflow DAG** runs daily:

   * decides process date (XCom) → calls `daily_kpi_job.run_daily_kpi(process_date)` which reads the parquet base folder (so partition columns are inferred), aggregates daily KPIs, writes partitioned results, then validates them.

This design demonstrates streaming + batch interplay (bronze → silver/gold pattern), with robust checkpointing and orchestration.

---

## Prerequisites

* Docker & Docker Compose (Compose V2) installed and running.
* Linux/macOS/Windows WSL: ensure Docker has at least 4GB memory for Spark containers.
* Ports used: `2181` (zookeeper), `9092/9094` (kafka), `7077/8080/8081` (Spark), `8082` (Airflow UI).

---

## Quick start — build & run

From project root:

1. ensure `./data/output` exists and is writable:

```bash
mkdir -p ./data/output
chmod -R 777 ./data/output
```

2. bring up the stack:

```bash
docker compose build
docker compose up -d
```

3. watch important UIs:

* Spark Master UI: `http://localhost:8080`
* Spark Worker UI: `http://localhost:8081`
* Airflow web UI: `http://localhost:8082` (login: `admin` / `admin`)

4. follow logs:

```bash
# streaming app logs
docker compose logs -f spark-streaming

# producer logs
docker compose logs -f producer

# airflow logs
docker compose logs -f airflow
```

5. trigger DAG (optional): from Airflow UI trigger `supply_chain_daily_kpi` manually, or:

```bash
docker compose exec airflow bash -lc "airflow dags trigger supply_chain_daily_kpi"
```

---

## How to test & verify outputs

* Streaming parquet root: `./data/output/parquet` (inside container `/opt/spark-output/parquet`).
* KPI output path: `./data/output/daily_kpi/dt=YYYY-MM-DD` (Airflow writes here).

Commands to inspect files:

```bash
# list parquet partitions
ls -R ./data/output/parquet | sed -n '1,120p'

# show files created
find ./data/output -type f -name "*.parquet" -print | head

# quick inspect of parquet metadata (if you have pyarrow)
python - <<'PY'
import pyarrow.parquet as pq
print(pq.ParquetFile("data/output/parquet/part-00000-*.parquet"))
PY
```

You should also see log messages from `spark-streaming` like `[foreachBatch] batch_id=... written ok` and console prints of aggregated windows.

---

## Important env vars & file layout

Important envs (can be set in `.env` or docker-compose environment):

* `KAFKA_TOPIC` — default: `events`
* `MSGS_PER_SEC` — producer rate (default: `5`)
* `KAFKA_BOOTSTRAP_SERVERS` — inside containers `kafka:9092`
* `OUTPUT_PATH` — set inside `spark-streaming` container to `/opt/spark-output/parquet`

Key folders:

```
./producer/producer.py
./spark/app.py
./spark/data/dim_lanes.csv
./spark/data/dim_carriers.csv
./airflow/dags/supply_chain_kpi_dag.py
./airflow/dags/daily_kpi_job.py
./data/output/               # host mount for parquet, KPIs & checkpoints
```

---

## Key files explained (quick map)

* `docker-compose.yml` — boots the entire stack and wires volumes / environment between containers.
* `producer/producer.py` — creates KafkaProducer with retry, sends JSON events with `shipment_id` as key.
* `spark/app.py` — streaming job:

  * Kafka source (`readStream.format("kafka")`)
  * `from_json(..., schema)` for parsing
  * timestamp conversions (`to_timestamp`), watermarking (`withWatermark`) and `dropDuplicates`
  * broadcast joins to static dims (`F.broadcast(dim_lanes)` etc.)
  * windowed aggregation using `F.window(...)`
  * micro-batch writes using `foreachBatch` and durable checkpoint in output path
* `airflow/dags/supply_chain_kpi_dag.py` — Airflow DAG using XComs to pass `process_date`, running the batch job and validating output.
* `airflow/dags/daily_kpi_job.py` — batch PySpark job reading parquet base folder, computing daily KPIs and writing partitioned KPI parquet.

---

## Where each requested feature is implemented

You requested many capabilities — here’s where each is present:

1. **Joins** — `spark/app.py`:

   * `enriched = deduped.join(F.broadcast(dim_lanes), on="lane_id", how="left")...`
   * `daily_kpi_job.py` uses `join` for fact/forecast (batch).

2. **Aggregations & groupby** — `spark/app.py`:

   * `groupBy(window(...), region, carrier_id, ...)` with `.agg(...)`.
   * `daily_kpi_job.py` again groups for daily KPIs.

3. **Window functions** — `spark/app.py`:

   * uses `F.window("event_ts", "10 minutes", "5 minutes")` for time windows.

4. **UDFs & SQL functions** — `spark/app.py`:

   * `@F.udf('string') delay_bucket_udf(...)` and `to_timestamp`, `coalesce`, arithmetic.

5. **Partitions & Shuffling** — `spark/app.py`:

   * `repartition("region")` before writes; `partitionBy(...)` on parquet writes.

6. **Broadcast Joins & Skew Handling** — `spark/app.py`:

   * `F.broadcast(dim_lanes)` / `dim_carriers` and AQE configs: `spark.sql.adaptive.skewJoin.enabled = true`.

7. **Caching & Persistence** — `spark/app.py`:

   * `dim_lanes.persist(StorageLevel.MEMORY_ONLY)` (static dims).
   * `batch_df.persist(...)` inside `foreachBatch` for per-batch reuse.

8. **Checkpointing & Fault Tolerance** — `spark/app.py`:

   * `.option("checkpointLocation", CHECKPOINT_PATH)` in streaming query; checkpoint path placed under host-mounted `OUTPUT_PATH/_chk`.

9. **Advanced Joins (Bucketing, Sort Merge Join)** — `daily_kpi_job.py`:

   * In extended versions you can add bucketing; sample batch job uses `spark.sql.join.preferSortMergeJoin`.

10. **Watermarking & Late Data Handling** — `spark/app.py`:

    * `cleaned.withWatermark("event_ts", "15 minutes")` + dropDuplicates.

11. **Job Optimization (Resource tuning, parallelism, partitions)** — `spark/app.py` and compose:

    * `spark.sql.shuffle.partitions=8`/4; Spark worker cores/memory set in compose; AQE settings.

12. **Passing parameters to PySpark jobs from Airflow** — `supply_chain_kpi_dag.py`:

    * DAG pushes `process_date` via XCom and calls `run_daily_kpi(process_date)`.

13. **Using XComs to exchange data between tasks** — `supply_chain_kpi_dag.py`:

    * `ti.xcom_push`/`ti.xcom_pull` for `process_date`, `kpi_output_path`, and `kpi_row_count`.

14. **Orchestrating a multi-step ETL pipeline** — Airflow DAG:

    * `decide_processing_date >> run_pyspark_daily_kpi >> validate_kpi_output`.

15. **Adaptive Query Execution** — both Spark jobs:

    * `.config("spark.sql.adaptive.enabled", "true")`.

16. **Dynamic Partition Pruning (DPP)** — `spark/app.py`:

    * `.config("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true")` (batch/join benefit).

17. **Dynamic Coalescing of Shuffle Partitions** — `spark/app.py`:

    * `.config("spark.sql.adaptive.coalescePartitions.enabled", "true")`.

18. **Skew Join Handling** — `spark/app.py`:

    * `.config("spark.sql.adaptive.skewJoin.enabled", "true")` and option to use salting or AQE.

19. **Data cleaning, filling missing values, handling duplicate data** — `spark/app.py`:

    * `dropna(subset=[...])`, `fillna({...})`, `dropDuplicates([...])`.
---

## Useful commands cheat-sheet

```bash
# Build and start
docker compose build
docker compose up -d

# Follow streaming logs
docker compose logs -f spark-streaming

# Check kafka topics
docker compose exec kafka /usr/bin/kafka-topics --bootstrap-server localhost:9092 --list

# View Spark UI (master): http://localhost:8080
# View Airflow UI: http://localhost:8082 (admin/admin)

# List parquet files
find ./data/output -type f -name "*.parquet" -print | head

# Trigger DAG
docker compose exec airflow bash -lc "airflow dags trigger supply_chain_daily_kpi"
```

---

## Example expected output

* `./data/output/parquet/region=West/service_level=STANDARD/delay_bucket=ON_TIME/part-*.parquet` (streaming micro-batch parquet files).
* `./data/output/daily_kpi/dt=2025-12-02/part-*.parquet` (daily KPI output for a date).

---