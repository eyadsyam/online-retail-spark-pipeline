"""STEP 4 - Real-time processing with Structured Streaming.

The "live" events are the December 2011 orders: one CSV file per day.
A small producer drops the files, one by one, into data/stream_input/
(the folder Spark watches), like orders arriving from the web shop.

Two streaming queries run at the same time:
  Query 1  hourly_country_sales : revenue per country in 1-hour TUMBLING windows on event time,
                                  with a WATERMARK of 1 hour, output mode APPEND, Parquet file sink.
  Query 2  live_segment_sales   : every live order is JOINED with the customer segment found by the
                                  ML model (stream-static join), revenue per segment so far,
                                  output mode COMPLETE, written with foreachBatch.

Run modes:
  python step4_streaming.py          -> all files at once, trigger availableNow, stops by itself (used by Airflow)
  python step4_streaming.py --demo   -> one file every 6 seconds, trigger every 5 seconds (for the live demo)
"""
import argparse
import shutil
import threading
import time

from pyspark.sql import functions as F

from common import (CHECKPOINT_DIR, SEGMENTS_PARQUET, STREAM_HOURLY, STREAM_INPUT,
                    STREAM_OUT_DIR, STREAM_SEGMENTS, STREAM_STAGING, finish, get_spark)
from step2_batch_sparksql import SALES_SCHEMA

SECONDS_BETWEEN_FILES = 6


def drop_file(src):
    """Move a file in ATOMICALLY: copy under a hidden name, then rename.
    Spark ignores files that start with '.', so it never reads a half-written file."""
    tmp = STREAM_INPUT / f".{src.name}.tmp"
    shutil.copy(src, tmp)
    tmp.replace(STREAM_INPUT / src.name)
    print(f"[producer] new orders file arrived: {src.name}")


def producer(files):
    for f in files:
        drop_file(f)
        time.sleep(SECONDS_BETWEEN_FILES)


def write_segment_snapshot(batch_df, batch_id):
    """foreachBatch: runs once per micro-batch with a normal (static) DataFrame.
    In COMPLETE mode batch_df is the whole up-to-date result, so we overwrite the file."""
    print(f"\n[stream] micro-batch {batch_id}: live revenue per customer segment")
    batch_df.orderBy(F.desc("revenue")).show(truncate=False)
    batch_df.write.mode("overwrite").parquet(str(STREAM_SEGMENTS))


def main():
    parser = argparse.ArgumentParser(description="Structured Streaming on live orders")
    parser.add_argument("--demo", action="store_true", help="drop one file every few seconds")
    parser.add_argument("--keep-ui", action="store_true", help="keep the Spark UI open at the end")
    args = parser.parse_args()

    # Fresh start every run: the pipeline replays the same December days each time
    shutil.rmtree(STREAM_OUT_DIR, ignore_errors=True)
    shutil.rmtree(STREAM_INPUT, ignore_errors=True)
    STREAM_INPUT.mkdir(parents=True)
    files = sorted(STREAM_STAGING.glob("orders_*.csv"))
    if not files:
        raise SystemExit("No files in data/stream_staging. Run step1_prepare_data.py first.")

    spark = get_spark("OnlineRetail-3-StructuredStreaming")

    # ---------------- Source: a folder of CSV files ----------------
    # A file source needs the schema up front (Spark cannot scan an endless stream to guess it).
    orders = (spark.readStream
              .schema(SALES_SCHEMA)
              .option("header", False)
              .option("escape", '"')
              .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
              .option("maxFilesPerTrigger", 1)          # one day-file per micro-batch
              .csv(str(STREAM_INPUT)))

    # Same cleaning rules as the batch step
    live = (orders
            .filter(~F.col("InvoiceNo").startswith("C"))
            .filter((F.col("Quantity") > 0) & (F.col("UnitPrice") > 0))
            .withColumn("Revenue", F.round(F.col("Quantity") * F.col("UnitPrice"), 2)))

    # ---------------- Query 1: windows + watermark, APPEND mode, file sink ----------------
    hourly = (live
              .withWatermark("InvoiceDate", "1 hour")      # accept orders up to 1 hour late
              .groupBy(F.window("InvoiceDate", "1 hour"), "Country")
              .agg(F.round(F.sum("Revenue"), 2).alias("revenue"),
                   F.count("*").alias("order_lines"))
              .select(F.col("window.start").alias("window_start"),
                      F.col("window.end").alias("window_end"),
                      "Country", "revenue", "order_lines"))

    # ---------------- Query 2: stream-static join with the ML output, COMPLETE mode ----------------
    segments = spark.read.parquet(str(SEGMENTS_PARQUET)).select("CustomerID", "segment_name")
    by_segment = (live
                  .join(segments, "CustomerID", "left")     # stream (left) joined with a static table
                  .withColumn("segment_name",
                              F.when(F.col("CustomerID").isNull(), "Guest (no customer id)")
                               .otherwise(F.coalesce("segment_name", F.lit("New customer"))))
                  .groupBy("segment_name")
                  .agg(F.round(F.sum("Revenue"), 2).alias("revenue"),
                       F.count("*").alias("order_lines"),
                       F.sum("Quantity").alias("units")))

    if args.demo:
        trigger = {"processingTime": "5 seconds"}
        threading.Thread(target=producer, args=(files,), daemon=True).start()
    else:
        trigger = {"availableNow": True}                  # process what is there, then stop
        for f in files:
            drop_file(f)

    q1 = (hourly.writeStream
          .queryName("hourly_country_sales")
          .outputMode("append")                             # a window is written once, when it is final
          .format("parquet")
          .option("path", str(STREAM_HOURLY))
          .option("checkpointLocation", str(CHECKPOINT_DIR / "hourly_country_sales"))
          .trigger(**trigger)
          .start())

    q2 = (by_segment.writeStream
          .queryName("live_segment_sales")
          .outputMode("complete")                           # the whole result table every time
          .foreachBatch(write_segment_snapshot)
          .option("checkpointLocation", str(CHECKPOINT_DIR / "live_segment_sales"))
          .trigger(**trigger)
          .start())

    if args.demo:
        time.sleep(SECONDS_BETWEEN_FILES * len(files) + 2)  # wait for the producer to finish
        q1.processAllAvailable()
        q2.processAllAvailable()
        q1.stop()
        q2.stop()
    else:
        q1.awaitTermination()
        q2.awaitTermination()

    result = spark.read.parquet(str(STREAM_HOURLY))
    print(f"[stream] finished hourly windows written: {result.count():,}")
    result.orderBy(F.desc("revenue")).show(10, truncate=False)
    finish(spark, args.keep_ui)


if __name__ == "__main__":
    main()
