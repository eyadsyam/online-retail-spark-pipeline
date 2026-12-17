"""
### Online Retail pipeline

One connected pipeline, run every day by Airflow:

`prepare_data` -> `batch_spark_sql` -> `train_ml_segments` -> `streaming_live_orders` -> `report_and_checks`

* **prepare_data**: download the dataset, split it into history and live December orders
* **batch_spark_sql**: clean the data and answer the business questions with Spark SQL
* **train_ml_segments**: KMeans customer segments on RFM features (Spark ML)
* **streaming_live_orders**: Structured Streaming on the live orders, joined with the ML segments
* **report_and_checks**: fail the run if an output is missing, then write the report
"""
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

SRC = "/opt/project/src"   # the project folder is mounted here by docker-compose.yml


def on_failure(context):
    """Monitoring hook: Airflow calls this when a task fails (after its retries)."""
    ti = context["task_instance"]
    print(f"ALERT: task {ti.task_id} failed in run {context['run_id']}. Check the task log.")


default_args = {
    "owner": "eyad-syam-team",
    "retries": 1,                              # try a failed task once more
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": on_failure,
}

with DAG(
    dag_id="online_retail_pipeline",
    description="Batch (Spark SQL) -> ML (KMeans) -> Streaming -> Report",
    schedule="@daily",                         # run once a day
    start_date=datetime(2026, 12, 1),
    catchup=False,                             # do not run the missed past days
    max_active_runs=1,                         # never two runs at the same time
    default_args=default_args,
    tags=["big-data", "spark", "online-retail"],
    doc_md=__doc__,
) as dag:

    prepare_data = BashOperator(
        task_id="prepare_data",
        bash_command=f"cd {SRC} && python step1_prepare_data.py",
    )

    batch_spark_sql = BashOperator(
        task_id="batch_spark_sql",
        bash_command=f"cd {SRC} && python step2_batch_sparksql.py",
    )

    train_ml_segments = BashOperator(
        task_id="train_ml_segments",
        bash_command=f"cd {SRC} && python step3_ml_segments.py",
    )

    streaming_live_orders = BashOperator(
        task_id="streaming_live_orders",
        bash_command=f"cd {SRC} && python step4_streaming.py",
    )

    report_and_checks = BashOperator(
        task_id="report_and_checks",
        bash_command=f"cd {SRC} && python step5_report.py",
    )

    # The order of the pipeline: each task uses the output of the one before it
    prepare_data >> batch_spark_sql >> train_ml_segments >> streaming_live_orders >> report_and_checks
