import os
import glob
from datetime import datetime

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.utils import AnalysisException

# Where streaming job writes parquet (mapped from ./data/output/parquet)
DATA_PATH = os.getenv("SC_DATA_PATH", "/opt/airflow/data/parquet")
# Where this job writes daily KPIs
OUTPUT_PATH = os.getenv("SC_DAILY_KPI_PATH", "/opt/airflow/data/daily_kpi")

# Configurable Spark master
SPARK_MASTER_URL = os.getenv("SPARK_MASTER_URL", "local[*]")


def _list_parquet_files(base_path: str):
    """
    Recursively list parquet files under base_path.
    Returns a list of file paths.
    """
    if not base_path:
        return []
    if not os.path.isdir(base_path):
        return []
    # look for *.parquet anywhere under base_path
    pattern = os.path.join(base_path, "**", "*.parquet")
    return glob.glob(pattern, recursive=True)


def run_daily_kpi(process_date: str):
    """
    process_date: 'YYYY-MM-DD'
    """

    print("=== [DAILY KPI] START ===")
    print(f"process_date={process_date}")
    print(f"DATA_PATH={DATA_PATH}")
    print(f"OUTPUT_PATH={OUTPUT_PATH}")
    print(f"SPARK_MASTER_URL={SPARK_MASTER_URL}")

    # 1) Quick filesystem check BEFORE touching Spark
    if not os.path.isdir(DATA_PATH):
        print(f"=== [DAILY KPI] DATA_PATH {DATA_PATH} does not exist or is not a directory. Nothing to process. ===")
        return

    parquet_files = _list_parquet_files(DATA_PATH)
    if not parquet_files:
        print(f"=== [DAILY KPI] No parquet files found under {DATA_PATH}. Nothing to process. ===")
        return

    print(f"=== [DAILY KPI] Found {len(parquet_files)} parquet file(s) under {DATA_PATH} ===")

    spark = (
        SparkSession.builder.appName(f"supply_chain_daily_kpi_{process_date}")
        .master(SPARK_MASTER_URL)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.join.preferSortMergeJoin", "true")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        # 2) Read only the files we know exist (avoid “infer schema at .” issues)
        # 2) Read parquet from the base directory so Spark infers partition columns
        try:
            # prefer reading from the folder (Spark will infer partition columns like 'region')
            df_all = (
                spark.read
                .option("mergeSchema", "true")  # optional: safe if schema evolved
                .parquet(DATA_PATH)
            )
        except AnalysisException as e:
            print(f"=== [DAILY KPI] AnalysisException while reading parquet: {e} ===")
            return

        # 3) Ensure event_window.start exists
        if "event_window" not in df_all.columns:
            print("=== [DAILY KPI] Column 'event_window' not found in data. Nothing to process. ===")
            return

        # Filter by date on the window.start
        df = df_all.withColumn("window_start", F.col("event_window").getField("start"))
        df = df.filter(F.to_date("window_start") == F.lit(process_date))

        if df.rdd.isEmpty():
            print(f"=== [DAILY KPI] No rows found for {process_date}, exiting ===")
            return

        # Aggregate further – e.g., daily by region & carrier
        fact = (
            df.groupBy("region", "carrier_id", "service_level")
            .agg(
                F.sum("shipments").alias("shipments"),
                F.sum("total_cases").alias("total_cases"),
                F.sum("total_cost").alias("total_cost"),
                F.avg("avg_delay_minutes").alias("avg_delay_minutes"),
            )
        )

        # Simple “forecast” join to demonstrate batch optimizations
        forecast = fact.select(
            "region",
            "carrier_id",
            "service_level",
            (F.col("shipments") * 1.05).alias("forecast_shipments"),
            (F.col("total_cases") * 1.05).alias("forecast_cases"),
        )

        joined = (
            fact.join(
                forecast,
                on=["region", "carrier_id", "service_level"],
                how="inner",
            )
            .withColumn(
                "forecast_error_shipments",
                F.col("shipments") - F.col("forecast_shipments"),
            )
            .withColumn(
                "forecast_error_cases",
                F.col("total_cases") - F.col("forecast_cases"),
            )
        )

        output_dir = os.path.join(OUTPUT_PATH, f"dt={process_date}")
        print(f"=== [DAILY KPI] writing to {output_dir} ===")

        (
            joined.write.mode("overwrite")
            .partitionBy("region")
            .parquet(output_dir)
        )

        print("=== [DAILY KPI] DONE ===")

    finally:
        spark.stop()


if __name__ == "__main__":
    today = datetime.now().strftime("%Y-%m-%d")
    run_daily_kpi(today)
