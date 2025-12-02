import os
import shutil
import time
import traceback
from datetime import datetime

from pyspark.sql import SparkSession, functions as F, types as T
from pyspark import StorageLevel

# =========================
# Config / Paths
# =========================

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "events")

# Output parquet data lives on shared volume (host ./data/output -> container /opt/spark-output)
OUTPUT_PATH = os.getenv("OUTPUT_PATH", "/opt/spark-output/parquet")

# Default fallback checkpoint; we'll place it inside OUTPUT_PATH so it's durable in Docker
DEFAULT_CHECKPOINT = os.getenv("CHECKPOINT_PATH", "/tmp/supply_chain_chk")
CHECKPOINT_PATH = os.path.join(OUTPUT_PATH, "_chk") if OUTPUT_PATH else DEFAULT_CHECKPOINT

print("=== RUNNING app.py (streaming-safe) ===")
print(f"KAFKA_BOOTSTRAP_SERVERS={KAFKA_BOOTSTRAP_SERVERS}")
print(f"KAFKA_TOPIC={KAFKA_TOPIC}")
print(f"OUTPUT_PATH={OUTPUT_PATH}")
print(f"CHECKPOINT_PATH={CHECKPOINT_PATH}")

# Create output & checkpoint directories (ensure permissions)
os.makedirs(OUTPUT_PATH, exist_ok=True)
os.makedirs(CHECKPOINT_PATH, exist_ok=True)
try:
    # try to set permissive rights inside container (host also must allow)
    os.chmod(OUTPUT_PATH, 0o777)
    os.chmod(CHECKPOINT_PATH, 0o777)
except Exception:
    pass

# =========================
# Spark Session
# =========================

spark = (
    SparkSession.builder.appName("supply_chain_streaming")
    # master is set by spark-submit in docker-compose entrypoint; safe to not set here
    .config("spark.sql.shuffle.partitions", "8")  # [11] tuning
    # AQE is mostly for batch; leaving enabled for non-problematic settings
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    .config("spark.sql.adaptive.skewJoin.enabled", "true")
    .config("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# =========================
# Schema for Kafka JSON
# =========================

schema = T.StructType(
    [
        T.StructField("shipment_id", T.StringType(), False),
        T.StructField("lane_id", T.StringType(), True),
        T.StructField("origin_node", T.StringType(), True),
        T.StructField("destination_node", T.StringType(), True),
        T.StructField("carrier_id", T.StringType(), True),
        T.StructField("service_level", T.StringType(), True),
        T.StructField("planned_departure_ts", T.StringType(), True),
        T.StructField("planned_arrival_ts", T.StringType(), True),
        T.StructField("actual_departure_ts", T.StringType(), True),
        T.StructField("actual_arrival_ts", T.StringType(), True),
        T.StructField("status", T.StringType(), True),
        T.StructField("event_ts", T.StringType(), True),
        T.StructField("quantity_cases", T.IntegerType(), True),
        T.StructField("transport_cost", T.DoubleType(), True),
    ]
)

# =========================
# UDF – delay bucket
# =========================

@F.udf("string")
def delay_bucket_udf(delay_minutes: int):
    if delay_minutes is None:
        return "UNKNOWN"
    if delay_minutes <= 0:
        return "ON_TIME"
    if delay_minutes <= 30:
        return "DELAY_0_30"
    if delay_minutes <= 60:
        return "DELAY_31_60"
    return "DELAY_60_PLUS"


# =========================
# Static Dimensions (Broadcast + Cache)
# =========================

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

# [7] caching for static tables only
dim_lanes = dim_lanes.persist(StorageLevel.MEMORY_ONLY)
dim_carriers = dim_carriers.persist(StorageLevel.MEMORY_ONLY)

print("=== DIM_LANES SCHEMA ===")
dim_lanes.printSchema()
print("=== DIM_CARRIERS SCHEMA ===")
dim_carriers.printSchema()

# =========================
# Read stream from Kafka
# =========================

raw_kafka = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

parsed = raw_kafka.select(
    F.col("key").cast("string").alias("kafka_key"),
    F.col("value").cast("string").alias("json_str"),
    F.col("timestamp").alias("kafka_ts"),
)

json_df = parsed.select(
    F.from_json("json_str", schema).alias("data"),
    "kafka_ts",
).select("data.*", "kafka_ts")

# =========================
# Data Cleaning & Enrichment
# =========================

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

cleaned = (
    with_ts
    # [19] drop records missing critical keys
    .dropna(subset=["shipment_id", "lane_id", "carrier_id", "event_ts"])
    # fill missing numeric / categorical
    .fillna({"quantity_cases": 0, "transport_cost": 0.0, "status": "UNKNOWN"})
    .withColumn("event_date", F.to_date("event_ts"))
)

# [10] watermark + dedup on (shipment_id, event_ts)
deduped = (
    cleaned.withWatermark("event_ts", "15 minutes")
    .dropDuplicates(["shipment_id", "event_ts"])
)

# =========================
# Joins with dimensions
# =========================

enriched = (
    deduped
    # [1] joins
    # [6] broadcast joins
    .join(F.broadcast(dim_lanes), on="lane_id", how="left")
    .join(F.broadcast(dim_carriers), on="carrier_id", how="left")
)

# =========================
# Aggregations & Time Windows
# =========================

# derive delay_minutes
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

# [2] Aggregation + [3] time window function + [10] watermark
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

# [5] Partitioning & shuffling – prepare by region
windowed_metrics_repart = windowed_metrics.repartition("region")

# Persist the aggregated DF for reuse
# windowed_metrics_repart = windowed_metrics_repart.persist(StorageLevel.MEMORY_AND_DISK)

# =========================
# Robust foreachBatch writer (safer in Docker)
# =========================

def write_batch_to_parquet(batch_df, batch_id):
    ts = datetime.utcnow().isoformat(timespec="seconds")
    try:
        print(f"[foreachBatch] batch_id={batch_id} ts={ts} - starting")
        if batch_df.rdd.isEmpty():
            print(f"[foreachBatch] batch_id={batch_id} empty - skipping")
            return

        # Persist the batch (block-local caching) if you perform multiple actions/transforms
        batch_df = batch_df.persist(StorageLevel.MEMORY_AND_DISK)

        # Example: compute two things reusing the cached DF
        stats = batch_df.groupBy("region").agg(F.sum("shipments").alias("s")).collect()
        print("region stats:", stats)

        # write to parquet (coalescing for dev)
        batch_df.coalesce(1).write.mode("append") \
            .partitionBy("region", "service_level", "delay_bucket") \
            .parquet(OUTPUT_PATH)

        # unpersist when done
        batch_df.unpersist()

        print(f"[foreachBatch] batch_id={batch_id} ts={ts} - written ok")
    except Exception as e:
        print(f"[foreachBatch] batch_id={batch_id} ts={ts} - FAILED: {e}")
        raise

# ensure CHECKPOINT_PATH is inside shared OUTPUT_PATH for durability (very important)
if CHECKPOINT_PATH.startswith("/tmp") and OUTPUT_PATH:
    # prefer persistent path
    CHECKPOINT_PATH = os.path.join(OUTPUT_PATH, "_chk")
    os.makedirs(CHECKPOINT_PATH, exist_ok=True)
    try:
        os.chmod(CHECKPOINT_PATH, 0o777)
    except Exception:
        pass

print(f"Using durable CHECKPOINT_PATH = {CHECKPOINT_PATH}")

# Remove corrupt checkpoint if flagged by env var (useful for dev). Dangerous in prod.
if os.getenv("RESET_CHECKPOINT", "false").lower() in ("1", "true", "yes"):
    print("RESET_CHECKPOINT=true -> removing existing checkpoint (dev only)")
    try:
        shutil.rmtree(CHECKPOINT_PATH)
    except Exception:
        pass
    os.makedirs(CHECKPOINT_PATH, exist_ok=True)

# Start the stream using foreachBatch for reliable writes
query = (
    windowed_metrics_repart.writeStream
    .outputMode("update")  # 'update' is fine for windowed aggregates; use 'append' where appropriate
    .foreachBatch(write_batch_to_parquet)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="10 seconds")
    .start()
)

# Additionally attach a short-lived console query for visibility (prints to logs)
console_q = (
    windowed_metrics_repart.writeStream
    .format("console")
    .option("truncate", False)
    .outputMode("update")
    .trigger(processingTime="15 seconds")
    .start()
)

print("Streaming queries started. Waiting for termination...")
query.awaitTermination()
