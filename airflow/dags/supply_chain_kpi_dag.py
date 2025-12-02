from datetime import timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

from daily_kpi_job import run_daily_kpi


DEFAULT_ARGS = {
    "owner": "data-eng",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="supply_chain_daily_kpi",
    default_args=DEFAULT_ARGS,
    description="Daily supply-chain KPI pipeline (Spark + Airflow)",
    schedule_interval="@daily",
    start_date=days_ago(1),
    catchup=False,
    tags=["supply_chain", "spark", "kafka"],
) as dag:

    def _decide_processing_date(**context):
        logical_date = context["logical_date"].date()
        process_date = logical_date.strftime("%Y-%m-%d")
        ti = context["ti"]
        ti.xcom_push(key="process_date", value=process_date)

    decide_processing_date = PythonOperator(
        task_id="decide_processing_date",
        python_callable=_decide_processing_date,
        provide_context=True,
    )

    def _run_pyspark_daily_kpi(**context):
        ti = context["ti"]
        process_date = ti.xcom_pull(
            task_ids="decide_processing_date", key="process_date"
        )
        if not process_date:
            raise ValueError("process_date missing from XCom")

        run_daily_kpi(process_date)

        output_path = f"/opt/airflow/data/daily_kpi/dt={process_date}"
        ti.xcom_push(key="kpi_output_path", value=output_path)

    run_pyspark_daily_kpi = PythonOperator(
        task_id="run_pyspark_daily_kpi",
        python_callable=_run_pyspark_daily_kpi,
        provide_context=True,
    )

    def _validate_kpi_output(**context):
        import os
        import pyarrow.parquet as pq

        ti = context["ti"]
        output_path = ti.xcom_pull(
            task_ids="run_pyspark_daily_kpi", key="kpi_output_path"
        )
        if not output_path:
            raise ValueError("kpi_output_path missing from XCom")

        if not os.path.exists(output_path):
            # If there was simply no data, we can treat it as a soft success
            print(f"[VALIDATE] {output_path} does not exist, probably no data for this date.")
            return

        dataset = pq.ParquetDataset(output_path)
        table = dataset.read()
        rows = table.num_rows
        if rows == 0:
            raise ValueError("Daily KPI dataset is empty!")
        ti.xcom_push(key="kpi_row_count", value=rows)

    validate_kpi_output = PythonOperator(
        task_id="validate_kpi_output",
        python_callable=_validate_kpi_output,
        provide_context=True,
    )

    decide_processing_date >> run_pyspark_daily_kpi >> validate_kpi_output
