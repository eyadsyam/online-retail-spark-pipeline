# Discussion guide

This guide explains each task, gives the real numbers from our run, and answers the questions you are likely to get. Every member works on all tasks, so everyone should be able to explain all of it.

## The story in 30 seconds

> We took one year of sales from a UK online gift shop.
> - **Batch:** Spark SQL cleans the history and answers business questions.
> - **ML:** a KMeans model groups the customers into segments using RFM.
> - **Streaming:** the December orders arrive as a live stream, and Structured Streaming tags every order with its customer's segment in real time.
> - **Airflow:** runs the four steps in order every day, retries a failed task and marks the run red if an output is missing.

## Numbers from our run

| What | Value |
|---|---|
| Rows in the dataset | 541,909 |
| History (before 1 Dec 2011) | 516,384 rows |
| Live December orders | 25,525 rows in 8 daily files |
| Cancelled order lines removed | 2,760 |
| History rows after cleaning | 372,906 |
| Customers in the RFM table | 4,287 |
| Best k (silhouette) | k = 3 (0.593), with k = 4: 0.557, k = 5: 0.537, k = 6: 0.488 |
| Segments | VIP 1,256 customers; Regular 2,029; At risk (inactive) 1,002 |
| Hourly windows written by streaming | 135 |
| Whole pipeline in Airflow | about 3 minutes |

---

## Task 1: Batch processing with Spark SQL (`step2_batch_sparksql.py`)

**What it does**
1. Reads the history CSV with an **explicit schema**. That is faster than `inferSchema`, which needs an extra pass over the file.
2. Registers it as a SQL view, `raw_sales`, and counts the data problems.
3. Cleans it with one SQL query made of three CTEs and a final join:
   - `valid`: removes cancellation lines (`InvoiceNo` starts with `C`), rows with no `CustomerID`, and `Quantity <= 0` or `UnitPrice <= 0`; `DISTINCT` removes duplicate lines, `TRIM` cleans the description, and it adds `Revenue = Quantity × UnitPrice` and `year_month`;
   - `cancellations`: every cancellation line (a `C` invoice with a customer and a negative quantity), with its quantity made positive;
   - `cancelled_lines`: for each cancellation, the **latest earlier** valid order line with the same customer, product (`StockCode`) and quantity (`JOIN` + `GROUP BY` + `MAX(InvoiceDate)`);
   - final `SELECT`: `valid LEFT ANTI JOIN cancelled_lines` keeps only the order lines that were never cancelled. This removes 2,760 cancelled order lines (375,666 → 372,906 clean rows).
4. `cache()` keeps the clean table in memory (and on disk if memory is not enough), because questions 1 to 5 and the RFM table reuse it. Question 6 reads `raw_sales` directly. Without the cache, every action would re-read and re-clean the CSV.
5. Writes the clean data as **Parquet partitioned by `year_month`**. There is one folder per month, so a query for one month reads one folder only (**partition pruning**: look for `PartitionFilters` in the plan it prints). `explain()` only shows the plan and reads no data; run the filtered query and check the SQL tab to see the files it really reads.
6. Answers six business questions with `spark.sql(...)` and saves each answer as a CSV.
7. Builds the **RFM** table (Recency, Frequency, Monetary) per customer. That table is the input of the ML step.

**Likely questions**
- *Why Parquet and not CSV?* Parquet is columnar and compressed, and it keeps the schema. Spark reads only the columns it needs (column pruning) and can skip data (predicate pushdown).
- *Transformation vs action?* `filter`, `select` and `groupBy` only build the plan; they are lazy. `count`, `show` and `write` are actions: each one starts one or more jobs.
- *Where is the shuffle?* In every `GROUP BY` and `DISTINCT`. Rows with the same key must meet in one partition. In the plan it appears as `Exchange hashpartitioning`.
- *Why `spark.sql.shuffle.partitions = 8`?* The default of 200 would make 200 nearly empty tasks for our small data.
- *Why remove rows without CustomerID?* RFM and the segments are per customer, so a row with no customer cannot be used.
- *How do you handle cancelled orders?* Removing only the `C` line is not enough: the original order stays and is counted as a sale. Customer 12346 ordered 74,215 units of product 23166 (MEDIUM CERAMIC TOP STORAGE JAR) for £77,183.60 on 2011-01-18 at 10:01 and cancelled it 16 minutes later (`C541433`); before the fix he was in our top 10 customers and classed VIP. Now, for each cancellation we find the latest earlier valid order line with the same customer, product and quantity, and remove it with a `LEFT ANTI JOIN`. We take only the latest earlier line, not every match, because a customer can buy the same product and quantity several times and one cancellation undoes one order line; removing every match would remove about 1,100 lines too many. In total 2,760 cancelled order lines are removed (375,666 → 372,906 clean rows). Known limit: a partial cancellation (a different quantity) is not matched.

**Some answers**
- Revenue grows strongly at the end of the year: November 2011 is the best month, at £1.14 M.
- The UK brings most of the revenue, but the Netherlands and Australia have the largest average order (about £3,000 and £2,600), because they are wholesale buyers.

## Task 2: Spark ML (`step3_ml_segments.py`)

**What it does**
- Features: `recency_days`, `log(1 + frequency)` and `log(1 + monetary)`. The log makes the very skewed values more balanced.
- The **Pipeline** has three stages:
  1. `VectorAssembler` is a **Transformer**. It puts the 3 columns into one vector.
  2. `StandardScaler` is an **Estimator**. It gives every feature the same scale; otherwise recency in days (hundreds) would dominate the two log features (small numbers).
  3. `KMeans` is an **Estimator**. It finds k centers.
- **Evaluation:** `ClusteringEvaluator` computes the silhouette for k = 3, 4, 5 and 6. We keep the best k, which is 3.
- The model is **saved** with `PipelineModel` and **loaded back**, as a real application would do. It keeps the assembler, the fitted scaler and KMeans. The log1p step runs before the Pipeline, so new data needs `log_frequency` and `log_monetary` first.
- **Use:** each segment gets a business name and every customer's segment is saved. The streaming step reads that table.

**Likely questions**
- *Why unsupervised?* The data has no label such as "good customer". KMeans finds groups of customers that behave alike.
- *What is silhouette?* It goes from −1 to 1. Close to 1 means a customer is close to its own segment and far from the others. 0.59 is a good separation.
- *Transformer vs Estimator?* A Transformer has `transform()` and changes a DataFrame. An Estimator has `fit()`, learns from the data, and returns a Transformer, the model.
- *Why scale?* KMeans uses distances. Without scaling, the feature with the biggest numbers decides everything. In our data that is `recency_days` (up to a few hundred days), because the two log features are small numbers.
- *What do the segments mean?*
  - **VIP:** about 30 days since the last order, about 10 orders, about £5,200 spent.
  - **Regular:** about 52 days, about 2 orders, about £611.
  - **At risk:** about 248 days since the last order, so they may have stopped buying.

## Task 3: Structured Streaming (`step4_streaming.py`)

**What it does**
- **Source:** a folder of CSV files. Each file is one day of December orders. A file source needs a schema by default, so we give it.
- `maxFilesPerTrigger = 1` means one day-file per **micro-batch**, so there are 8 micro-batches that carry data. Spark may add an extra empty micro-batch to move the watermark.
- Files are moved in **atomically**: copied under a hidden name, then renamed. Spark never reads a half-written file.
- **Query 1, `hourly_country_sales`:**
  - revenue per country in **1-hour tumbling windows** on the **event time** (`InvoiceDate`);
  - **watermark** of 1 hour;
  - **append** output mode: a window is written once, when the watermark has passed it;
  - Parquet **file sink** with a **checkpoint**.
- **Query 2, `live_segment_sales`:**
  - a **stream-static join**: every live order is joined with the ML segments table, which is static;
  - unknown customers become "New customer", and rows with no ID become "Guest";
  - **complete** output mode with **foreachBatch**, which prints and saves the whole up-to-date table after every micro-batch.
- **Trigger `availableNow`** in Airflow: process everything there, then stop, so the Airflow task ends. In `--demo` mode the trigger is every 5 seconds and a file arrives every 6 seconds.

**Likely questions**
- *Event time vs processing time?* Event time is when the order happened (`InvoiceDate`). Processing time is when Spark sees it. We window on event time, so the result is right even if a file arrives late.
- *What does the watermark do?* Watermark = max event time seen − 1 hour. Orders less late than that are always accepted. A later order still counts while its window is open, and is dropped once its window is final. Windows that end before the watermark are final, so they can be written in append mode and their state can be deleted from memory.
- *Why are the last hours missing from query 1?* In append mode a window is written only after the watermark passes its end. The last event is at 12:50 on 9 Dec 2011, so the watermark stops at 11:50. The windows that start at 11:00 and 12:00 on 9 Dec never close, so their 5 country-hour rows are not written (135 rows instead of 140). That is correct append behaviour, not a bug.
- *Why a checkpoint?* It stores which files were already read and the state of the aggregations. With it, Spark can restart a crashed query where it stopped. With a replayable source and an idempotent sink, this gives **exactly-once** results. Our script deletes the output and the checkpoints at every start on purpose, so each run and each Airflow retry replays the stream from the beginning.
- *Why can't we call `show()` or `count()` on a streaming DataFrame?* A stream never ends, so you must start a query with `writeStream` to a sink.
- *Output modes:*
  - append: only new final rows;
  - update: only rows that changed;
  - complete: the whole result table every time, and only allowed with aggregations.

**An insight from the stream.** The "At risk" segment shows £180 K in December.
- Almost all of it is one order of 80,995 units on 9 Dec at 09:15.
- It was **cancelled 12 minutes later** (invoice `C581484`).
- The stream sees events as they arrive. The cancellation is a separate later event; we filter cancellation lines out, so the original order stays in the total.
- The batch step now removes cancelled orders. The stream does not yet, because the cancellation arrives later as a separate event, so removing the order would need stateful matching.

## Task 4: Airflow (`dags/online_retail_pipeline.py`)

**What it does**
- One DAG with 5 tasks, `prepare_data >> batch_spark_sql >> train_ml_segments >> streaming_live_orders >> report_and_checks`, each a `BashOperator` that runs one script.
- **Schedule:** `@daily` with `catchup=False`, so missed past days are not run. `max_active_runs=1`, so two runs never overlap.
- **Reliability:** `retries=1` with a 1-minute delay, and an `execution_timeout` of 30 minutes.
- **Monitoring:**
  - the Grid view shows every task's state (green, red, retry) and duration;
  - every task has its full log;
  - `on_failure_callback` prints an alert;
  - the last task **fails on purpose** if one of four key Parquet outputs (clean sales, segments and the two streaming outputs) is missing or empty, so a broken pipeline is red, not silently green.

**Likely questions**
- *What is a DAG?* A Directed Acyclic Graph: tasks with arrows for the order and no cycles.
- *Scheduler vs executor?* The scheduler decides **when** a task is ready. The executor **runs** it.
- *Why BashOperator?* Each step is a normal Python script. It is easy to test alone and Airflow just runs it.
- *How does Airflow monitor?* Task states, retries, logs, the failure callback and the run duration in the Grid and Gantt views.

## Integration (one pipeline)
- `step1 → data/history → step2 → output/batch/customer_rfm → step3 → output/ml/customer_segments → step4` (joined with the live stream) `→ step5` checks the four key Parquet outputs and writes the report.
- `common.py` holds all paths and the SparkSession settings, so every step uses the same folders and settings.

## Spark UI
See [SPARK_UI.md](SPARK_UI.md). Show it with:

```bash
docker compose exec -it airflow bash -c "cd /opt/project/src && python step2_batch_sparksql.py --keep-ui"
```

Then open http://localhost:4040. The Jobs tab names the jobs of every step, for example "5. Business question q2_top_countries". Step 2 runs 62 jobs in the real UI, because `show()` and AQE can start more than one job per action.
