"""STEP 2 - Batch processing with Spark SQL.

Input : data/history/online_retail_history.csv   (orders before 2011-12-01)
Output: output/batch/clean_sales     cleaned data (cancelled orders removed) as Parquet, partitioned by month
        output/batch/answers/*       one CSV per business question
        output/batch/customer_rfm    Recency/Frequency/Monetary per customer (input of the ML step)
"""
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common import (ANSWERS_DIR, CLEAN_PARQUET, HISTORY_CSV, RFM_PARQUET, finish,
                    get_spark, job_name, parse_args, write_single_csv)

# We give the schema ourselves instead of inferSchema=True:
# it is faster (no extra pass over the file) and the types are exactly what we want.
SALES_SCHEMA = T.StructType([
    T.StructField("InvoiceNo", T.StringType()),
    T.StructField("StockCode", T.StringType()),
    T.StructField("Description", T.StringType()),
    T.StructField("Quantity", T.IntegerType()),
    T.StructField("InvoiceDate", T.TimestampType()),
    T.StructField("UnitPrice", T.DoubleType()),
    T.StructField("CustomerID", T.IntegerType()),
    T.StructField("Country", T.StringType()),
])

# The business questions, written in Spark SQL against the view "sales"
QUESTIONS = {
    "q1_monthly_revenue": """
        SELECT year_month,
               ROUND(SUM(Revenue), 2)         AS revenue,
               COUNT(DISTINCT InvoiceNo)      AS orders,
               COUNT(DISTINCT CustomerID)     AS customers
        FROM sales
        GROUP BY year_month
        ORDER BY year_month""",

    "q2_top_countries": """
        SELECT Country,
               ROUND(SUM(Revenue), 2)                              AS revenue,
               COUNT(DISTINCT InvoiceNo)                           AS orders,
               ROUND(SUM(Revenue) / COUNT(DISTINCT InvoiceNo), 2)  AS avg_order_value
        FROM sales
        GROUP BY Country
        ORDER BY revenue DESC
        LIMIT 10""",

    "q3_top_products": """
        SELECT StockCode,
               FIRST(Description)        AS description,
               SUM(Quantity)             AS units_sold,
               ROUND(SUM(Revenue), 2)    AS revenue
        FROM sales
        GROUP BY StockCode
        ORDER BY revenue DESC
        LIMIT 10""",

    "q4_sales_by_weekday_hour": """
        SELECT DATE_FORMAT(InvoiceDate, 'EEEE')   AS weekday,
               HOUR(InvoiceDate)                  AS hour,
               COUNT(DISTINCT InvoiceNo)          AS orders,
               ROUND(SUM(Revenue), 2)             AS revenue
        FROM sales
        GROUP BY weekday, hour
        ORDER BY revenue DESC
        LIMIT 10""",

    "q5_top_customers": """
        SELECT CustomerID, Country,
               COUNT(DISTINCT InvoiceNo)  AS orders,
               ROUND(SUM(Revenue), 2)     AS revenue
        FROM sales
        GROUP BY CustomerID, Country
        ORDER BY revenue DESC
        LIMIT 10""",

    # q6 counts cancellations on the RAW data (cancellation lines are not in "sales")
    "q6_cancellation_rate_by_country": """
        SELECT Country,
               COUNT(DISTINCT InvoiceNo)                                                AS invoices,
               COUNT(DISTINCT CASE WHEN InvoiceNo LIKE 'C%' THEN InvoiceNo END)          AS cancelled,
               ROUND(100 * COUNT(DISTINCT CASE WHEN InvoiceNo LIKE 'C%' THEN InvoiceNo END)
                         / COUNT(DISTINCT InvoiceNo), 2)                                AS cancel_rate_pct
        FROM raw_sales
        GROUP BY Country
        HAVING invoices >= 100
        ORDER BY cancel_rate_pct DESC
        LIMIT 10""",
}


def main():
    args = parse_args("Batch processing with Spark SQL")
    spark = get_spark("OnlineRetail-1-Batch-SparkSQL")

    # ---------------- 1. Read ----------------
    raw = (spark.read
           .option("header", True)
           .option("escape", '"')                      # descriptions can contain commas and quotes
           .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
           .schema(SALES_SCHEMA)
           .csv(str(HISTORY_CSV)))
    raw.createOrReplaceTempView("raw_sales")
    job_name(spark, "1. Read CSV and count raw rows")
    print(f"[batch] raw rows: {raw.count():,}")

    # ---------------- 2. Clean (each rule is one WHERE condition) ----------------
    checks = spark.sql("""
        SELECT COUNT(*)                                          AS total_rows,
               SUM(CASE WHEN CustomerID IS NULL THEN 1 ELSE 0 END) AS missing_customer,
               SUM(CASE WHEN InvoiceNo LIKE 'C%' THEN 1 ELSE 0 END) AS cancelled_lines,
               SUM(CASE WHEN Quantity <= 0 THEN 1 ELSE 0 END)     AS non_positive_quantity,
               SUM(CASE WHEN UnitPrice <= 0 THEN 1 ELSE 0 END)    AS non_positive_price
        FROM raw_sales""")
    print("[batch] data quality before cleaning:")
    job_name(spark, "2. Data quality checks")
    checks.show()

    # Each cancellation removes the latest earlier valid order line for the same
    # customer, product and quantity.
    clean = spark.sql("""
        WITH valid AS (
            SELECT DISTINCT                                   -- removes exact duplicate lines
                   InvoiceNo, StockCode, TRIM(Description) AS Description,
                   Quantity, InvoiceDate, UnitPrice, CustomerID, Country,
                   ROUND(Quantity * UnitPrice, 2)           AS Revenue,
                   DATE_FORMAT(InvoiceDate, 'yyyy-MM')      AS year_month
            FROM raw_sales
            WHERE CustomerID IS NOT NULL                      -- we need the customer for RFM and ML
              AND InvoiceNo NOT LIKE 'C%'                     -- 'C' = cancelled invoice
              AND Quantity > 0
              AND UnitPrice > 0
        ),
        cancellations AS (       -- each cancellation line, with its quantity made positive
            SELECT CustomerID, StockCode, -Quantity AS Quantity, InvoiceDate AS cancelled_at
            FROM raw_sales
            WHERE InvoiceNo LIKE 'C%' AND CustomerID IS NOT NULL AND Quantity < 0
        ),
        cancelled_lines AS (     -- the latest matching order line before each cancellation
            SELECT c.CustomerID, c.StockCode, c.Quantity, MAX(v.InvoiceDate) AS InvoiceDate
            FROM cancellations c
            JOIN valid v
              ON  v.CustomerID = c.CustomerID AND v.StockCode = c.StockCode
              AND v.Quantity = c.Quantity     AND v.InvoiceDate <= c.cancelled_at
            GROUP BY c.CustomerID, c.StockCode, c.Quantity, c.cancelled_at
        )
        SELECT v.*
        FROM valid v
        LEFT ANTI JOIN cancelled_lines x                   -- keep only lines that were never cancelled
          ON  v.CustomerID = x.CustomerID AND v.StockCode = x.StockCode
          AND v.Quantity = x.Quantity     AND v.InvoiceDate = x.InvoiceDate""")

    # cache(): the clean table is used by every question below, so keep it in memory
    clean.cache()
    job_name(spark, "3. Clean the data and fill the cache")
    print(f"[batch] clean rows: {clean.count():,}")
    clean.createOrReplaceTempView("sales")

    # ---------------- 3. Save the clean data (Parquet, partitioned by month) ----------------
    job_name(spark, "4. Write clean Parquet partitioned by month")
    (clean.write.mode("overwrite")
          .partitionBy("year_month")                      # one folder per month -> partition pruning
          .parquet(str(CLEAN_PARQUET)))
    print(f"[batch] clean data saved as Parquet: {CLEAN_PARQUET}")

    # ---------------- 4. Business questions ----------------
    for name, sql in QUESTIONS.items():
        result = spark.sql(sql)
        job_name(spark, f"5. Business question {name}")
        print(f"\n[batch] {name}")
        result.show(12, truncate=40)
        write_single_csv(result, ANSWERS_DIR / name)

    # ---------------- 5. RFM table for the ML step ----------------
    # Recency  = days since the customer's last order (measured from the day after the history ends)
    # Frequency = number of different orders
    # Monetary  = total money spent
    rfm = spark.sql("""
        SELECT CustomerID,
               DATEDIFF(DATE '2011-12-01', MAX(InvoiceDate)) AS recency_days,
               COUNT(DISTINCT InvoiceNo)                     AS frequency,
               ROUND(SUM(Revenue), 2)                        AS monetary
        FROM sales
        GROUP BY CustomerID""")
    job_name(spark, "6. Build the RFM table for ML")
    rfm.write.mode("overwrite").parquet(str(RFM_PARQUET))
    print(f"\n[batch] RFM table: {rfm.count():,} customers -> {RFM_PARQUET}")
    rfm.describe("recency_days", "frequency", "monetary").show()

    # Partition pruning demo: reading one month only touches one folder
    one_month = spark.read.parquet(str(CLEAN_PARQUET)).filter("year_month = '2011-11'")
    print("[batch] physical plan for a one-month query (look for PartitionFilters):")
    one_month.select("InvoiceNo", "Revenue").explain()

    if not args.keep_ui:      # with --keep-ui we keep the cache so the Storage tab can show it
        clean.unpersist()
    finish(spark, args.keep_ui)


if __name__ == "__main__":
    main()
