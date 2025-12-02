# docker-compose.yml — orchestration & services

This file defines the multi-container environment and how services talk to each other.

```yaml
# docker-compose.yml  (Compose V2 — no top-level "version")
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.9.3.arm64
    container_name: zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"
    healthcheck:
      test: ["CMD-SHELL","/usr/bin/zookeeper-shell localhost:2181 ls / >/dev/null 2>&1 || exit 1"]
      interval: 10s
      timeout: 5s
      retries: 20
```

Explanations (zookeeper block)

* `image: confluentinc/cp-zookeeper:7.9.3.arm64` — uses Confluent Zookeeper image (version/tag includes arm64). Zookeeper is needed by Kafka for broker coordination.
* `container_name: zookeeper` — name of the running container.
* `environment: ZOOKEEPER_CLIENT_PORT / ZOOKEEPER_TICK_TIME` — environment variables passed to the container to configure Zookeeper (client port and tick time).
* `ports: - "2181:2181"` — maps container port 2181 to host 2181 so host/other containers can reach Zookeeper via localhost:2181.
* `healthcheck` section — tells Docker how to determine if the service is healthy. It runs `zookeeper-shell` and checks result; retry/interval/timeouts control behavior.

```yaml
  kafka:
    image: confluentinc/cp-kafka:7.9.3.arm64
    container_name: kafka
    depends_on:
      zookeeper:
        condition: service_healthy
    ports:
      - "9092:9092"
      - "9094:9094"
    environment:
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_BROKER_ID: 1
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_LISTENERS: PLAINTEXT://:9092,PLAINTEXT_HOST://:9094
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,PLAINTEXT_HOST://localhost:9094
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_LOG_DIRS: /var/lib/kafka/data
    volumes:
      - kafka-data:/var/lib/kafka/data
    healthcheck:
      test: ["CMD-SHELL","/usr/bin/kafka-topics --bootstrap-server localhost:9092 --list >/dev/null 2>&1"]
      interval: 10s
      timeout: 5s
      retries: 30
```

Explanations (kafka block)

* `image` and `container_name` — runs Confluent Kafka.
* `depends_on` with `condition: service_healthy` — ensures Kafka starts after Zookeeper is healthy.
* `ports` — maps Kafka broker ports to host. 9092 standard client port; 9094 used for advertised listener to host.
* `environment`:

  * `KAFKA_ZOOKEEPER_CONNECT` — where to find Zookeeper.
  * `KAFKA_BROKER_ID` — broker id (1).
  * Replication and transaction settings set to 1 for single-node dev cluster.
  * `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0` — reduces consumer group rebalancing delays for quicker consumer startup (dev-friendly).
  * `KAFKA_LISTENERS` — binds broker to internal listeners.
  * `KAFKA_ADVERTISED_LISTENERS` — what the broker advertises to clients: `kafka:9092` for containers, `localhost:9094` for host access.
  * `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP` — maps listener names to protocols.
  * `KAFKA_LOG_DIRS` — where broker stores data.
* `volumes` — `kafka-data` persists broker data to host filesystem so topic data survives restarts.
* `healthcheck` — checks topics listing to know broker is up.

```yaml
  kafka-init:
    image: confluentinc/cp-kafka:7.9.3.arm64
    depends_on:
      kafka:
        condition: service_healthy
    entrypoint: [ "/bin/bash","-lc" ]
    command: >
      set -euo pipefail;
      echo "Waiting for Kafka at kafka:9092 to accept admin ops...";
      for i in {1..30}; do
        if /usr/bin/kafka-topics --bootstrap-server kafka:9092 --list >/dev/null 2>&1; then
          echo "Kafka is responding (attempt $$i).";
          break;
        fi;
        echo "Still waiting (attempt $$i).";
        sleep 2;
      done;
      echo "Creating topic '${KAFKA_TOPIC:-events}' if it doesn't exist...";
      /usr/bin/kafka-topics --bootstrap-server kafka:9092 \
        --create --if-not-exists \
        --topic "${KAFKA_TOPIC:-events}" \
        --partitions 3 \
        --replication-factor 1;
      echo "Current topics:";
      /usr/bin/kafka-topics --bootstrap-server kafka:9092 --list
```

Explanations (kafka-init)

* This is a one-shot container to create a topic if it doesn’t exist.
* `entrypoint` + `command` form runs a bash script:

  * `set -euo pipefail;` — strict bash mode (fail fast).
  * Loops to wait for Kafka to respond (useful because Kafka may take a few seconds).
  * Uses `KAFKA_TOPIC` env var or default `events`.
  * Creates topic with 3 partitions (important for parallelism) and replication 1 (single-node).
  * This ensures the topic exists before producers/consumers start.

```yaml
  spark-master:
    image: spark:3.5.1-python3
    container_name: spark-master
    command: ["/opt/spark/bin/spark-class","org.apache.spark.deploy.master.Master","--host","spark-master"]
    ports:
      - "7077:7077"
      - "8080:8080"
    volumes:
      - ./data/output:/opt/spark-output
      - ./spark:/opt/spark-app       # mount app code for reference
```

Explanations (spark-master)

* Runs Spark master process.
* `command` launches the Spark Master.
* `ports`:

  * 7077 Spark standalone cluster manager port.
  * 8080 Spark Master web UI.
* `volumes` mount your `./data/output` to `/opt/spark-output` (shared storage) and `./spark` app code inside.

```yaml
  spark-worker:
    image: spark:3.5.1-python3
    container_name: spark-worker
    depends_on: [spark-master]
    command: ["/opt/spark/bin/spark-class","org.apache.spark.deploy.worker.Worker","spark://spark-master:7077"]
    environment:
      - SPARK_WORKER_CORES=2
      - SPARK_WORKER_MEMORY=2g
    ports:
      - "8081:8081"
    volumes:
      - ./data/output:/opt/spark-output
      - ./spark:/opt/spark-app
```

Explanations (spark-worker)

* Spark worker that registers with the master.
* `SPARK_WORKER_CORES` and `SPARK_WORKER_MEMORY` give resource limits for the containerized worker.
* `8081` is the worker UI.

```yaml
  spark-streaming:
    image: spark:3.5.1-python3
    container_name: spark-streaming
    restart: unless-stopped
    depends_on:
      kafka:
        condition: service_healthy
      kafka-init:
        condition: service_completed_successfully
      spark-master:
        condition: service_started
    volumes:
      - ./spark:/opt/spark-app
      - ./data/output:/opt/spark-output
      - ./cache/ivy:/tmp/.ivy2
    entrypoint:
      - /bin/bash
      - -lc
      - >
        RUN_ID=$(date +%s);
        export RUN_ID;
        rm -rf /opt/spark-output/parquet/_chk || true;
        mkdir -p /tmp/.ivy2 && mkdir -p /opt/spark-output && chmod -R 777 /opt/spark-output;
        exec /opt/spark/bin/spark-submit
        --master spark://spark-master:7077
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1
        --conf spark.sql.shuffle.partitions=4
        --conf spark.jars.ivy=/tmp/.ivy2
        /opt/spark-app/app.py
    environment:
      - KAFKA_BOOTSTRAP_SERVERS=kafka:9092
      - KAFKA_TOPIC=${KAFKA_TOPIC:-events}
      - OUTPUT_PATH=/opt/spark-output/parquet
      - HOME=/tmp
```

Explanations (spark-streaming)

* This container runs your streaming Spark job via `spark-submit`.
* `volumes` mount app code, output folder, and an Ivy cache to avoid repeated remote dependency downloads.
* `entrypoint` bash script:

  * Sets `RUN_ID` (for logs).
  * Removes old `_chk` (checkpoint) in the output path on container start — easier for dev but note this wipes checkpoint state (so avoid in prod).
  * Ensures directories exist and sets permissive permissions.
  * `exec /opt/spark/bin/spark-submit ... /opt/spark-app/app.py` — runs `app.py` with the Kafka connector package. `--conf spark.sql.shuffle.partitions=4` sets default shuffle partitions.
* `environment` passes Kafka settings and `OUTPUT_PATH` to the Spark app.

```yaml
  producer:
    build:
      context: ./producer
    container_name: producer
    restart: unless-stopped
    depends_on:
      kafka:
        condition: service_healthy
      kafka-init:
        condition: service_completed_successfully
    environment:
      - KAFKA_BOOTSTRAP_SERVERS=kafka:9092
      - KAFKA_TOPIC=${KAFKA_TOPIC:-events}
      - MSGS_PER_SEC=${MSGS_PER_SEC:-5}
    # 👇 make Python unbuffered
    command: [ "python","-u","producer.py" ]
```

Explanations (producer)

* Builds your Python producer container from `./producer`.
* `depends_on` waits for Kafka and topic init.
* `environment` passes bootstrap server, topic, and message rate.
* `command: ["python","-u","producer.py"]` runs `producer.py` with unbuffered stdout so logs show up immediately.

```yaml
  airflow:
    build:
      context: ./airflow
      dockerfile: Dockerfile
    container_name: airflow
    restart: unless-stopped
    depends_on:
      spark-streaming:
        condition: service_started
    environment:
      AIRFLOW__CORE__EXECUTOR: SequentialExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: sqlite:////opt/airflow/airflow.db
      AIRFLOW__CORE__LOAD_EXAMPLES: "False"
      AIRFLOW__WEBSERVER__RBAC: "True"
      AIRFLOW__WEBSERVER__DEFAULT_USER_ROLE: Admin
      AIRFLOW__CORE__DEFAULT_TIMEZONE: "Asia/Kolkata"
      AIRFLOW__CORE__DAGS_FOLDER: /opt/airflow/dags
    ports:
      - "8082:8080"
    volumes:
      - ./airflow/dags:/opt/airflow/dags
      - ./data/output:/opt/airflow/data
    command:
      - bash
      - -lc
      - |
        set -euo pipefail
        
        echo "=== [AIRFLOW] DB connection:"
        airflow config get-value database sql_alchemy_conn || true
        
        echo "=== [AIRFLOW] Initializing DB ==="
        airflow db init
        
        echo "=== [AIRFLOW] Pools BEFORE ==="
        airflow pools list || true
        
        echo "=== [AIRFLOW] Ensuring default_pool exists ==="
        airflow pools set default_pool "Default pool" 128 || true
        
        echo "=== [AIRFLOW] Pools AFTER ==="
        airflow pools list || true
        
        echo "=== [AIRFLOW] Creating admin user (if needed) ==="
        airflow users create \
          --username admin \
          --password admin \
          --firstname Admin \
          --lastname User \
          --role Admin \
          --email admin@example.com || true
        
        echo "=== [AIRFLOW] Starting webserver & scheduler ==="
        airflow webserver &
        airflow scheduler
```

Explanations (airflow)

* Builds Airflow image from `./airflow` Dockerfile.
* Uses `SequentialExecutor` (simple single-process executor, ok for dev).
* `SQL_ALCHEMY_CONN` uses SQLite file under `/opt/airflow/airflow.db`.
* `DAGS_FOLDER` pointed to `/opt/airflow/dags` (mounted from host).
* `ports` maps Airflow webserver to host port 8082.
* Mounts `./data/output` so Airflow can access the parquet output and write daily KPIs to the same host folder.
* `command` runs initialization script:

  * `airflow db init` sets up DB.
  * Ensures default pool exists (helpful for concurrency tuning).
  * Creates admin user (username/password admin/admin).
  * Starts webserver and scheduler.

```yaml
volumes:
  kafka-data:
    driver: local
```

* Declares a named Docker volume `kafka-data` to persist Kafka logs.

---

# .env

```
# .env
KAFKA_TOPIC=events
MSGS_PER_SEC=5
```

* Simple environment file that docker-compose can load: Topic name and messages per second for producer.

---

# producer/Dockerfile

```dockerfile
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY producer.py .

CMD ["python", "producer.py"]
```

Explanations

* `FROM python:3.11-slim` — base image with Python.
* `ENV PYTHONUNBUFFERED=1` — makes Python print logs immediately (no buffering).
* `WORKDIR /app` — sets working directory.
* `COPY requirements.txt .` & `RUN pip install` — installs dependencies (`kafka-python`).
* `COPY producer.py .` — copy the producer script into container.
* `CMD ["python", "producer.py"]` — default command to run.

---

# producer/requirements.txt

```
kafka-python==2.0.2
```

* Pin kafka-python library for producing messages.

---

# producer/producer.py — event generator

I'll explain the file line-by-line in blocks.

```python
import json
import os
import random
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
```

* Import standard libraries and Kafka client classes. `NoBrokersAvailable` used to retry on startup.

```python
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "events")
MSGS_PER_SEC = int(os.getenv("MSGS_PER_SEC", "5"))
```

* Read environment variables for Kafka bootstrap server, topic name and messages/second (with defaults).

```python
LANES = [
    ("L1", "BLR_FC", "MUM_DC"),
    ("L2", "BLR_FC", "DEL_DC"),
    ("L3", "CHE_FC", "HYD_DC"),
]
CARRIERS = ["CARR_A", "CARR_B", "CARR_C"]
SERVICE_LEVELS = ["STANDARD", "EXPRESS"]
```

* Test domain values: lanes, carriers, service levels used to synthesize events.

```python
def random_event(seq):
    now = datetime.now(timezone.utc)

    lane_id, origin, destination = random.choice(LANES)
    carrier = random.choice(CARRIERS)
    service_level = random.choice(SERVICE_LEVELS)

    planned_departure = now - timedelta(hours=random.randint(1, 12))
    planned_arrival = planned_departure + timedelta(hours=random.randint(12, 72))
    delay_minutes = random.choice([0, 0, 0, 15, 30, 60])
    actual_departure = planned_departure + timedelta(minutes=delay_minutes)
    actual_arrival = planned_arrival + timedelta(minutes=delay_minutes)

    status = random.choice(["CREATED", "IN_TRANSIT", "DELIVERED"])

    shipment_id = f"SHP-{seq:010d}"

    return {
        "shipment_id": shipment_id,
        "lane_id": lane_id,
        "origin_node": origin,
        "destination_node": destination,
        "carrier_id": carrier,
        "service_level": service_level,
        "planned_departure_ts": planned_departure.isoformat(),
        "planned_arrival_ts": planned_arrival.isoformat(),
        "actual_departure_ts": actual_departure.isoformat(),
        "actual_arrival_ts": actual_arrival.isoformat(),
        "status": status,
        "event_ts": now.isoformat(),
        "quantity_cases": random.randint(1, 200),
        "transport_cost": round(random.uniform(1000, 10000), 2),
    }
```

* `random_event(seq)` builds a plausible shipment event dict:

  * uses utc `now`
  * random lane/carrier/service
  * simulated planned/actual departure/arrival with optional delay values
  * `shipment_id` is unique based on sequence number
  * returns a JSON-serializable dict with fields used by Spark schema.

```python
def create_producer_with_retry():
    attempt = 0
    while True:
        attempt += 1
        try:
            print(f"[PRODUCER] Creating KafkaProducer (attempt {attempt}) to {BOOTSTRAP_SERVERS}")
            p = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda v: str(v).encode("utf-8") if v is not None else None,
            )
            print("[PRODUCER] KafkaProducer created successfully")
            return p
        except NoBrokersAvailable as e:
            print(f"[PRODUCER] No brokers available yet: {e}. Retrying in 5s...")
            time.sleep(5)
```

* Creates a `KafkaProducer` with a retry loop if Kafka isn't up yet.
* `value_serializer` transforms dict->json->bytes for Kafka payload; `key_serializer` encodes key strings.
* Keeps retrying until producer is created.

```python
def main():
    producer = create_producer_with_retry()
    seq = 1
    while True:
        for _ in range(MSGS_PER_SEC):
            event = random_event(seq)
            key = event["shipment_id"]
            producer.send(TOPIC, key=key, value=event)
            seq += 1
        producer.flush()
        print(f"[PRODUCER] Sent batch, seq={seq}")
        time.sleep(1)
```

* Main loop:

  * creates producer
  * in each second, sends `MSGS_PER_SEC` events to Kafka with `shipment_id` as key (helps keyed partitions).
  * `producer.flush()` ensures messages are pushed to the broker before sleeping.

```python
if __name__ == "__main__":
    main()
```

* Standard entry point.

---

# spark/app.py — Structured Streaming job

This is the biggest file — I’ll explain it section-by-section and line-by-line for important lines.

### Top imports and config

```python
import os
import shutil
import time
import traceback
from datetime import datetime

from pyspark.sql import SparkSession, functions as F, types as T
from pyspark import StorageLevel
```

* OS utilities and shutil for file operations.
* `SparkSession`, `functions` (aliased `F`), `types` (aliased `T`) — standard PySpark imports.
* `StorageLevel` used for DataFrame caching in batch contexts.

```python
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "events")

OUTPUT_PATH = os.getenv("OUTPUT_PATH", "/opt/spark-output/parquet")

DEFAULT_CHECKPOINT = os.getenv("CHECKPOINT_PATH", "/tmp/supply_chain_chk")
CHECKPOINT_PATH = os.path.join(OUTPUT_PATH, "_chk") if OUTPUT_PATH else DEFAULT_CHECKPOINT
```

* Read env vars for Kafka, topic and output path.
* Ensure `CHECKPOINT_PATH` points to a durable folder under the mounted `OUTPUT_PATH` to avoid ephemeral container-only checkpoint issues.

```python
print("=== RUNNING app.py (streaming-safe) ===")
print(f"KAFKA_BOOTSTRAP_SERVERS={KAFKA_BOOTSTRAP_SERVERS}")
print(f"KAFKA_TOPIC={KAFKA_TOPIC}")
print(f"OUTPUT_PATH={OUTPUT_PATH}")
print(f"CHECKPOINT_PATH={CHECKPOINT_PATH}")
```

* Prints runtime config — useful for debugging in container logs.

```python
os.makedirs(OUTPUT_PATH, exist_ok=True)
os.makedirs(CHECKPOINT_PATH, exist_ok=True)
try:
    os.chmod(OUTPUT_PATH, 0o777)
    os.chmod(CHECKPOINT_PATH, 0o777)
except Exception:
    pass
```

* Ensure directories exist and attempt permissive permissions so Spark can write. `exist_ok=True` avoids errors when already present.

### SparkSession

```python
spark = (
    SparkSession.builder.appName("supply_chain_streaming")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    .config("spark.sql.adaptive.skewJoin.enabled", "true")
    .config("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
```

* Build SparkSession:

  * `appName` identifies the Spark application.
  * `spark.sql.shuffle.partitions=8` sets default number of reducers in shuffle — tuned for dev cluster small scale.
  * `spark.sql.adaptive.enabled` turns on Adaptive Query Execution (AQE) for dynamic shuffle/coalesce and skew handling (helps performance).
  * `coalescePartitions` and `skewJoin.enabled` are AQE features to coalesce small shuffle partitions and automatically detect skewed joins.
  * `dynamicPartitionPruning` helps joins where a small dimension filters a much larger fact.
* `setLogLevel("WARN")` reduces log noise.

### Schema & UDF

```python
schema = T.StructType([...])
```

* Defines the expected schema for JSON messages coming from Kafka; important so Spark can parse strings into typed columns.

```python
@F.udf("string")
def delay_bucket_udf(delay_minutes: int):
    ...
```

* User-defined function (UDF) that maps numeric delay minutes to human-readable buckets: ON_TIME, DELAY_0_30, etc.
* Declared with string return type.

### Static dimensions

```python
dim_lanes = (
    spark.read.option("header", True)
    .csv("/opt/spark-app/data/dim_lanes.csv")
    .select("lane_id", "origin_node", "destination_node", "region", "mode")
)
dim_carriers = (
    spark.read.option("header", True)
    .csv("/opt/spark-app/data/dim_carriers.csv")
    .select("carrier_id", "carrier_name", "preferred", "lead_time_hours")
)
dim_lanes = dim_lanes.persist(StorageLevel.MEMORY_ONLY)
dim_carriers = dim_carriers.persist(StorageLevel.MEMORY_ONLY)
```

* Reads dimension csv files from the container-mounted `./spark/data` directory.
* Selects only necessary columns.
* Persists them in memory (safe because they are small static tables); broadcast joins later will use them to avoid shuffle.

```python
print("=== DIM_LANES SCHEMA ===")
dim_lanes.printSchema()
print("=== DIM_CARRIERS SCHEMA ===")
dim_carriers.printSchema()
```

* Print schemas to logs for debugging.

### Read stream from Kafka

```python
raw_kafka = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)
```

* `readStream.format("kafka")` sets up a streaming DataFrame reading from Kafka using the spark-sql-kafka connector.
* `startingOffsets=earliest` starts from earliest offsets (useful for replaying dev data).
* `load()` returns a streaming DataFrame (unbounded).

```python
parsed = raw_kafka.select(
    F.col("key").cast("string").alias("kafka_key"),
    F.col("value").cast("string").alias("json_str"),
    F.col("timestamp").alias("kafka_ts"),
)
json_df = parsed.select(
    F.from_json("json_str", schema).alias("data"),
    "kafka_ts",
).select("data.*", "kafka_ts")
```

* Selects `key`, `value`, and Kafka `timestamp` fields from the Kafka record; cast them to strings.
* `from_json` parses the JSON string into a struct according to `schema`.
* Finally select `data.*` to flatten the struct into top-level columns plus the `kafka_ts`.

### Data cleaning & enrichment

```python
with_ts = (
    json_df
    .withColumn(
        "event_ts",
        F.coalesce(
            F.to_timestamp("event_ts"),
            F.col("kafka_ts"),
        ),
    )
    .withColumn("planned_departure_ts", F.to_timestamp("planned_departure_ts"))
    .withColumn("planned_arrival_ts", F.to_timestamp("planned_arrival_ts"))
    .withColumn("actual_departure_ts", F.to_timestamp("actual_departure_ts"))
    .withColumn("actual_arrival_ts", F.to_timestamp("actual_arrival_ts"))
)
```

* Converts timestamp string fields to Spark `TimestampType`. Uses `coalesce` to fallback to Kafka's timestamp if `event_ts` is absent.
* Ensures typed timestamp columns for time calculations and watermarking.

```python
cleaned = (
    with_ts
    .dropna(subset=["shipment_id", "lane_id", "carrier_id", "event_ts"])
    .fillna({"quantity_cases": 0, "transport_cost": 0.0, "status": "UNKNOWN"})
    .withColumn("event_date", F.to_date("event_ts"))
)
```

* Data quality:

  * `dropna` removes records missing critical keys (id and time).
  * `fillna` sets default numeric/categorical values to avoid nulls in aggregations.
  * `event_date` extracts date from event_ts for partitioning or easier filtering.

```python
deduped = (
    cleaned.withWatermark("event_ts", "15 minutes")
    .dropDuplicates(["shipment_id", "event_ts"])
)
```

* Watermarking: `withWatermark("event_ts","15 minutes")` tells Spark how long to wait for late data for aggregations and state eviction.
* `dropDuplicates` uses watermark info to deduplicate events by `shipment_id` and `event_ts` within the watermark window.

### Joins with dimensions

```python
enriched = (
    deduped
    .join(F.broadcast(dim_lanes), on="lane_id", how="left")
    .join(F.broadcast(dim_carriers), on="carrier_id", how="left")
)
```

* Broadcast joins with small dimension tables:

  * `F.broadcast()` instructs Spark to broadcast the smaller table to all executors to avoid expensive shuffles.
  * `left` join preserves fact rows even if dim lookup missing.

### Aggregations & windowed metrics

```python
agg_base = enriched.withColumn(
    "delay_minutes",
    (
        F.col("actual_arrival_ts").cast("long") -
        F.col("planned_arrival_ts").cast("long")
    ) / 60.0,
)
agg_with_bucket = agg_base.withColumn(
    "delay_bucket",
    delay_bucket_udf(F.col("delay_minutes").cast("int")),
)
```

* Calculates `delay_minutes` as difference between arrival timestamps (seconds -> /60 -> minutes).
* Uses the UDF to create `delay_bucket`.

```python
windowed_metrics = (
    agg_with_bucket
    .groupBy(
        F.window("event_ts", "10 minutes", "5 minutes").alias("event_window"),
        "region",
        "carrier_id",
        "service_level",
        "delay_bucket",
    )
    .agg(
        F.count("shipment_id").alias("shipments"),
        F.sum("quantity_cases").alias("total_cases"),
        F.sum("transport_cost").alias("total_cost"),
        F.avg("delay_minutes").alias("avg_delay_minutes"),
    )
)
```

* Time-windowed aggregation:

  * `F.window("event_ts", "10 minutes", "5 minutes")` creates tumbling/sliding windows (here window duration 10 min, slide 5 min).
  * Group by window + dimensions: region, carrier, service_level, delay_bucket.
  * Aggregations: distinct counts, sums, averages used as KPIs.

```python
windowed_metrics_repart = windowed_metrics.repartition("region")
```

* Repartition by `region` to control shuffles and produce partitioned output files grouped by region (benefits write locality and downstream reads). Note: repartition on a streaming DF is allowed as Spark will plan micro-batch tasks accordingly.

### ForeachBatch writer

```python
def write_batch_to_parquet(batch_df, batch_id):
    ts = datetime.utcnow().isoformat(timespec="seconds")
    try:
        print(f"[foreachBatch] batch_id={batch_id} ts={ts} - starting")
        if batch_df.rdd.isEmpty():
            print(f"[foreachBatch] batch_id={batch_id} empty - skipping")
            return

        batch_df = batch_df.persist(StorageLevel.MEMORY_AND_DISK)

        stats = batch_df.groupBy("region").agg(F.sum("shipments").alias("s")).collect()
        print("region stats:", stats)

        batch_df.coalesce(1).write.mode("append") \
            .partitionBy("region", "service_level", "delay_bucket") \
            .parquet(OUTPUT_PATH)

        batch_df.unpersist()

        print(f"[foreachBatch] batch_id={batch_id} ts={ts} - written ok")
    except Exception as e:
        print(f"[foreachBatch] batch_id={batch_id} ts={ts} - FAILED: {e}")
        raise
```

Line-by-line behavior:

* `write_batch_to_parquet(batch_df, batch_id)` is called for each micro-batch by Spark. `batch_df` here is a *regular* (bounded) DataFrame, not streaming.
* Writes are done driver-side per micro-batch; this pattern gives clearer error traces and better control in Docker.
* `batch_df.rdd.isEmpty()` — quick check to skip empty batches and avoid generating empty files.
* `persist` caches the batch DataFrame in memory/disk to reuse it for multiple actions inside the function (safe because this is a bounded DF).
* `stats = batch_df.groupBy("region").agg(...).collect()` — example of reusing batch for additional computations (collected to driver for logging).
* `coalesce(1)` makes a smaller number of files for the dev environment. **Note:** coalescing to 1 is acceptable for dev but not for production since it hurts parallelism.
* `partitionBy("region", "service_level", "delay_bucket")` writes parquet files partitioned by these columns (makes downstream reads and DPP effective).
* `unpersist()` releases cached batch DF memory.
* Exception handling prints stack trace and re-raises to let the streaming query fail/restart as configured.

```python
if CHECKPOINT_PATH.startswith("/tmp") and OUTPUT_PATH:
    CHECKPOINT_PATH = os.path.join(OUTPUT_PATH, "_chk")
    os.makedirs(CHECKPOINT_PATH, exist_ok=True)
    try:
        os.chmod(CHECKPOINT_PATH, 0o777)
    except Exception:
        pass
print(f"Using durable CHECKPOINT_PATH = {CHECKPOINT_PATH}")
```

* Ensures checkpoint is inside the host-mounted `OUTPUT_PATH` to avoid missing `.delta` files and state issues we saw earlier.

```python
if os.getenv("RESET_CHECKPOINT", "false").lower() in ("1", "true", "yes"):
    ...
```

* Development helper: if env flag `RESET_CHECKPOINT=true`, it removes the checkpoint and restarts fresh (not for production).

### Starting streaming queries

```python
query = (
    windowed_metrics_repart.writeStream
    .outputMode("update")
    .foreachBatch(write_batch_to_parquet)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="10 seconds")
    .start()
)
```

* `writeStream` creates a streaming query:

  * `outputMode("update")` — updates existing aggregation rows (appropriate for windowed aggregations). Use `append` for append-only outputs.
  * `.foreachBatch(write_batch_to_parquet)` — register the micro-batch handler defined earlier.
  * `.option("checkpointLocation", CHECKPOINT_PATH)` — must set checkpoint so Spark can maintain offsets and state.
  * `.trigger(processingTime="10 seconds")` — micro-batch trigger every 10 seconds (controls latency).
  * `.start()` starts the query.

```python
console_q = (
    windowed_metrics_repart.writeStream
    .format("console")
    .option("truncate", False)
    .outputMode("update")
    .trigger(processingTime="15 seconds")
    .start()
)
```

* Secondary console query prints the aggregated rows to stdout (container logs) periodically — helpful to confirm stream is active.

```python
print("Streaming queries started. Waiting for termination...")
query.awaitTermination()
```

* Blocks the process waiting for stream termination (which typically happens only on failure or manual stop).

---

# airflow/ files

## airflow/requirements.txt

```
pandas==2.2.3
pyarrow==17.0.0
pyspark==3.5.1
```

* Python dependencies installed into the Airflow image; PySpark enables the DAG to import and run Spark jobs inline (note: running Spark from inside Airflow container uses `SparkSession.builder.master(local[*])` to run in local mode for batch tasks).

## airflow/Dockerfile

```dockerfile
FROM apache/airflow:2.9.3-python3.11

USER root
RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

USER airflow

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
```

* Uses the official Airflow image.
* Installs `openjdk-17-jre-headless` because PySpark needs Java runtime.
* installs python requirements (`pyspark`, `pandas`, etc.) for DAG tasks.

---

# airflow/dag/daily_kpi_job.py (the batch job)

I’ll explain major blocks and key statements.

```python
import os
import glob
from datetime import datetime

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.utils import AnalysisException
```

* Standard imports + Spark.

```python
DATA_PATH = os.getenv("SC_DATA_PATH", "/opt/airflow/data/parquet")
OUTPUT_PATH = os.getenv("SC_DAILY_KPI_PATH", "/opt/airflow/data/daily_kpi")
SPARK_MASTER_URL = os.getenv("SPARK_MASTER_URL", "local[*]")
```

* Input and output paths: Airflow reads streaming parquet written under `/opt/airflow/data/parquet` (host mount of `./data/output/parquet`).
* `SPARK_MASTER_URL` defaults to `local[*]` for running Spark locally from Airflow container (good for simple dev runs).

```python
def _list_parquet_files(base_path: str):
    ...
```

* Helper to list parquet files (used initially to quick-check whether parquet files exist).

```python
def run_daily_kpi(process_date: str):
    ...
```

* Main function used by Airflow `PythonOperator`. `process_date` is the date to compute KPIs for.

Key steps inside:

1. **Filesystem checks**:

   * Ensures DATA_PATH exists and holds parquets; if none, exit early. Good defensive pattern to avoid unnecessary Spark startup.

2. **SparkSession builder**:

```python
spark = (
    SparkSession.builder.appName(f"supply_chain_daily_kpi_{process_date}")
    .master(SPARK_MASTER_URL)
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.join.preferSortMergeJoin", "true")
    .getOrCreate()
)
```

* AQE again turned on to benefit from runtime optimizations; prefer sort-merge join for large batch joins.

3. **Reading parquet**:

```python
df_all = (
    spark.read
    .option("mergeSchema", "true")
    .parquet(DATA_PATH)
)
```

* Reads the base directory (not a list of files) so Spark can infer partition columns like `region` from folder names (e.g., `region=West/...`).
* `mergeSchema=true` helps if schema evolved and some files have different column sets.

4. **Check for `event_window`**:

```python
if "event_window" not in df_all.columns:
    ...
df = df_all.withColumn("window_start", F.col("event_window").getField("start"))
df = df.filter(F.to_date("window_start") == F.lit(process_date))
```

* Ensures the streaming aggregate window column exists, extracts `start` time, and filters to the process date.

5. **Check for empty result**:

```python
if df.rdd.isEmpty():
    print("... No rows ...")
    return
```

* Avoids writing empty KPI files.

6. **Aggregate**:

```python
fact = (
    df.groupBy("region", "carrier_id", "service_level")
    .agg(
        F.sum("shipments").alias("shipments"),
        F.sum("total_cases").alias("total_cases"),
        F.sum("total_cost").alias("total_cost"),
        F.avg("avg_delay_minutes").alias("avg_delay_minutes"),
    )
)
```

* Summarizes windowed metrics into daily KPIs per region-carrier-service level.

7. **Forecast & join**:

```python
forecast = fact.select(... forecast_shipments ...)
joined = fact.join(forecast, on=[...], how="inner").withColumn(... forecast_error ...)
```

* Creates a small forecast as a demonstration and joins back to compute forecast errors. In real projects, this join might be with external forecast tables.

8. **Write output**:

```python
output_dir = os.path.join(OUTPUT_PATH, f"dt={process_date}")
joined.write.mode("overwrite").partitionBy("region").parquet(output_dir)
```

* Writes KPIs partitioned by `region`, stored under `dt={process_date}` for partitioned date layout.

9. **spark.stop() in finally** — ensures Spark cleans up resources when job finishes.

---

# airflow/dag/supply_chain_kpi_dag.py (Airflow DAG)

```python
from datetime import timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

from daily_kpi_job import run_daily_kpi
```

* Imports DAG utilities and the `run_daily_kpi` function (so Airflow will call it).

```python
DEFAULT_ARGS = {
    "owner": "data-eng",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}
```

* Defaults for tasks: owner and retry policy.

DAG definition:

```python
with DAG(
    dag_id="supply_chain_daily_kpi",
    default_args=DEFAULT_ARGS,
    description="Daily supply-chain KPI pipeline (Spark + Airflow)",
    schedule_interval="@daily",
    start_date=days_ago(1),
    catchup=False,
    tags=["supply_chain", "spark", "kafka"],
) as dag:
```

* DAG runs daily; `start_date=days_ago(1)` makes it runnable immediately in dev; `catchup=False` prevents backfilling historical runs.

Task 1 — decide processing date:

```python
def _decide_processing_date(**context):
    logical_date = context["logical_date"].date()
    process_date = logical_date.strftime("%Y-%m-%d")
    ti = context["ti"]
    ti.xcom_push(key="process_date", value=process_date)
```

* Uses Airflow `logical_date` to decide which `process_date` to compute (good pattern when using scheduled DAGs).
* Pushes the `process_date` into XCom to share with downstream tasks.

Task creation:

```python
decide_processing_date = PythonOperator(
    task_id="decide_processing_date",
    python_callable=_decide_processing_date,
    provide_context=True,
)
```

* PythonOperator runs the function inside Airflow worker (here inside the single Airflow container).

Task 2 — run pyspark daily KPI:

```python
def _run_pyspark_daily_kpi(**context):
    ti = context["ti"]
    process_date = ti.xcom_pull(task_ids="decide_processing_date", key="process_date")
    if not process_date:
        raise ValueError("process_date missing from XCom")

    run_daily_kpi(process_date)

    output_path = f"/opt/airflow/data/daily_kpi/dt={process_date}"
    ti.xcom_push(key="kpi_output_path", value=output_path)
```

* Pulls `process_date` from XCom and calls the Python function `run_daily_kpi` (which internally starts a SparkSession and runs the batch).
* After job completes, pushes the path of KPI output as XCom for validation task.

Task creation:

```python
run_pyspark_daily_kpi = PythonOperator(
    task_id="run_pyspark_daily_kpi",
    python_callable=_run_pyspark_daily_kpi,
    provide_context=True,
)
```

* Runs the above function as an Airflow task.

Task 3 — validate kpi output:

```python
def _validate_kpi_output(**context):
    import os
    import pyarrow.parquet as pq

    ti = context["ti"]
    output_path = ti.xcom_pull(task_ids="run_pyspark_daily_kpi", key="kpi_output_path")
    if not output_path:
        raise ValueError("kpi_output_path missing from XCom")

    if not os.path.exists(output_path):
        print(f"[VALIDATE] {output_path} does not exist, probably no data for this date.")
        return

    dataset = pq.ParquetDataset(output_path)
    table = dataset.read()
    rows = table.num_rows
    if rows == 0:
        raise ValueError("Daily KPI dataset is empty!")
    ti.xcom_push(key="kpi_row_count", value=rows)
```

* Uses `pyarrow` to inspect written parquet files.
* If files exist, reads them and computes row count as a basic data quality check.
* Pushes `kpi_row_count` into XCom so other tasks (or humans watching the DAG) can see how many rows were produced.

Task creation:

```python
validate_kpi_output = PythonOperator(
    task_id="validate_kpi_output",
    python_callable=_validate_kpi_output,
    provide_context=True,
)
```

Finally orchestrate:

```python
decide_processing_date >> run_pyspark_daily_kpi >> validate_kpi_output
```

* Sequential dependency chain ensures correct order.

---

# Summary of how the pieces work together

* `producer` writes JSON events to Kafka topic `events`.
* `kafka-init` ensures the topic exists.
* `spark-streaming` container runs `spark/app.py`:

  * Reads from Kafka using structured streaming.
  * Parses messages, cleans data, joins with small static dimension tables (broadcasted).
  * Performs windowed aggregations and buckets delays.
  * Writes aggregated micro-batches to host-mounted parquet directory using `foreachBatch`.
  * Checkpointing is stored under the same mounted output directory for durability.
* Airflow runs a daily DAG:

  * Decides processing date, calls a PySpark batch job (`daily_kpi_job.run_daily_kpi`) that reads the parquet files (base folder), computes daily KPIs using batch optimizations (AQE, sort-merge join), writes KPI output partitioned by date and region, and validates the results.