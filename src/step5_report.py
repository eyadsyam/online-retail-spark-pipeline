"""STEP 5 - Check every output and write one short report.

If an output of an earlier step is missing or empty, this step FAILS on purpose,
so Airflow marks the run as failed (that is part of monitoring the pipeline).
"""
from datetime import datetime, timezone

from pyspark.sql import functions as F

from common import (ANSWERS_DIR, CLEAN_PARQUET, ML_METRICS_CSV, REPORT_MD, SEGMENTS_PARQUET,
                    STREAM_HOURLY, STREAM_SEGMENTS, finish, get_spark, parse_args)


def to_markdown(df, limit=10):
    rows = df.limit(limit).collect()
    cols = df.columns
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    lines += ["| " + " | ".join(str(r[c]) for c in cols) + " |" for r in rows]
    return "\n".join(lines)


def main():
    args = parse_args("Pipeline report and output checks")
    spark = get_spark("OnlineRetail-4-Report")
    # all columns read as text: we only display them (and "2011-01" stays a month, not a date)
    read_csv = lambda p: spark.read.option("header", True).csv(str(p))

    outputs = {
        "Batch: clean sales (Parquet)": spark.read.parquet(str(CLEAN_PARQUET)),
        "ML: customer segments": spark.read.parquet(str(SEGMENTS_PARQUET)),
        "Streaming: hourly country sales": spark.read.parquet(str(STREAM_HOURLY)),
        "Streaming: live sales per segment": spark.read.parquet(str(STREAM_SEGMENTS)),
    }
    counts = {name: df.count() for name, df in outputs.items()}
    empty = [name for name, n in counts.items() if n == 0]
    if empty:
        raise RuntimeError(f"Empty outputs: {empty}")

    parts = [
        "# Online Retail Pipeline - run report",
        f"Generated: {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC",
        "## Output checks",
        "| Output | Rows |\n|---|---|\n" + "\n".join(f"| {k} | {v:,} |" for k, v in counts.items()),
        "## Batch: revenue per month", to_markdown(read_csv(ANSWERS_DIR / "q1_monthly_revenue"), 20),
        "## Batch: top 10 countries", to_markdown(read_csv(ANSWERS_DIR / "q2_top_countries")),
        "## Batch: top 10 products", to_markdown(read_csv(ANSWERS_DIR / "q3_top_products")),
        "## ML: silhouette for each k", to_markdown(read_csv(ML_METRICS_CSV)),
        "## ML: segment profile", to_markdown(read_csv(SEGMENTS_PARQUET.parent / "segment_profile")),
        "## Streaming: live December revenue per segment",
        to_markdown(outputs["Streaming: live sales per segment"].orderBy(F.desc("revenue"))),
        "## Streaming: best hourly windows",
        to_markdown(outputs["Streaming: hourly country sales"].orderBy(F.desc("revenue"))),
    ]
    REPORT_MD.parent.mkdir(parents=True, exist_ok=True)
    REPORT_MD.write_text("\n\n".join(parts) + "\n", encoding="utf-8")
    for name, n in counts.items():
        print(f"[report] {name}: {n:,} rows")
    print(f"[report] report written: {REPORT_MD}")
    finish(spark, args.keep_ui)


if __name__ == "__main__":
    main()
