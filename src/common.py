"""Shared helpers used by every step of the pipeline.

Keeping paths and the SparkSession in one place means every script
reads and writes the same folders, so the four tasks stay connected.
"""
import argparse
import os
import sys
from pathlib import Path

# ---------------------------------------------------------------------------
# Folders (all relative to the project folder, so it works on any PC)
# ---------------------------------------------------------------------------
PROJECT_DIR = Path(os.environ.get("PROJECT_DIR", Path(__file__).resolve().parents[1]))

DATA_DIR = PROJECT_DIR / "data"
RAW_XLSX = DATA_DIR / "raw" / "Online Retail.xlsx"           # original file from UCI
HISTORY_CSV = DATA_DIR / "history" / "online_retail_history.csv"  # orders before 2011-12-01 (batch input)
STREAM_STAGING = DATA_DIR / "stream_staging"                # December 2011 orders, one CSV per day
STREAM_INPUT = DATA_DIR / "stream_input"                    # the folder Structured Streaming watches

OUTPUT_DIR = PROJECT_DIR / "output"
CLEAN_PARQUET = OUTPUT_DIR / "batch" / "clean_sales"        # cleaned history, partitioned by month
ANSWERS_DIR = OUTPUT_DIR / "batch" / "answers"              # one CSV per business question
RFM_PARQUET = OUTPUT_DIR / "batch" / "customer_rfm"         # Recency / Frequency / Monetary per customer
MODEL_DIR = OUTPUT_DIR / "ml" / "kmeans_rfm_model"          # saved Spark ML PipelineModel
SEGMENTS_PARQUET = OUTPUT_DIR / "ml" / "customer_segments"  # model output: segment of every customer
ML_METRICS_CSV = OUTPUT_DIR / "ml" / "silhouette_by_k.csv"
STREAM_OUT_DIR = OUTPUT_DIR / "stream"
STREAM_HOURLY = STREAM_OUT_DIR / "hourly_country_sales"     # query 1 result (append mode, file sink)
STREAM_SEGMENTS = STREAM_OUT_DIR / "live_segment_sales"     # query 2 result (complete mode, foreachBatch)
CHECKPOINT_DIR = STREAM_OUT_DIR / "_checkpoints"
REPORT_MD = OUTPUT_DIR / "report" / "pipeline_report.md"

# The 8 columns of the Online Retail dataset (UCI id 352)
CSV_COLUMNS = ["InvoiceNo", "StockCode", "Description", "Quantity",
               "InvoiceDate", "UnitPrice", "CustomerID", "Country"]


def get_spark(app_name: str):
    """Create (or reuse) a SparkSession in local mode.

    local[*] = driver and executors live in this one machine and use all CPU cores.
    """
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder
        .appName(app_name)                               # the name you see in the Spark UI
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "8")     # small data: 8 instead of the default 200
        .config("spark.sql.adaptive.enabled", "true")    # AQE (Lab 4) is on by default, we keep it on
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")  # no progress bars in the logs
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print(f"[spark] {app_name} started, Spark {spark.version}, Spark UI: {spark.sparkContext.uiWebUrl}")
    return spark


def job_name(spark, text: str):
    """Name the next jobs: this text is what the Jobs tab of the Spark UI shows."""
    spark.sparkContext.setJobDescription(text)


def parse_args(description: str):
    """Every Spark step accepts --keep-ui so you can show the Spark UI in the discussion."""
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--keep-ui", action="store_true",
                        help="keep Spark (and the Spark UI on http://localhost:4040) alive until you press Enter")
    return parser.parse_args()


def finish(spark, keep_ui: bool):
    """Optionally keep the Spark UI open, then stop Spark."""
    if keep_ui:
        port = spark.sparkContext.uiWebUrl.rsplit(":", 1)[-1]   # 4040, or 4041 if 4040 was busy
        print(f"\n[spark] Spark UI is open at http://localhost:{port}  (Jobs, Stages, Storage, SQL tabs)")
        input("[spark] Press Enter to stop Spark ... ")
    spark.stop()


def write_single_csv(df, path: Path):
    """Write a small result as ONE csv file (coalesce(1) puts all rows in one partition)."""
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(str(path))
