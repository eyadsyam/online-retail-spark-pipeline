# Online Retail Big Data Pipeline

Big Data final project, team **eyad syam**.

One connected pipeline on the **Online Retail** dataset. It runs batch processing with Spark SQL, trains a Spark ML model, processes a live stream with Structured Streaming, and is scheduled and monitored by Airflow.

| Member | ID |
|---|---|
| Eyad Syam | 42310267 |
| Ahmed Ali Ahmed | 42310488 |
| Khaled Hussain | 42320015 |
| Mohamed Ali | 42310237 |

## The dataset

| | |
|---|---|
| Name | Online Retail (UCI Machine Learning Repository, id 352) |
| Link | https://archive.ics.uci.edu/dataset/352/online+retail |
| What it is | Every sale of a UK online gift shop between 01/12/2010 and 09/12/2011 |
| Size | 541,909 rows, 8 columns |

| Column | Meaning |
|---|---|
| InvoiceNo | Invoice number. Starts with `C` if the invoice was cancelled |
| StockCode | Product code |
| Description | Product name |
| Quantity | Units in this invoice line |
| InvoiceDate | Date and time of the invoice |
| UnitPrice | Price of one unit in pounds sterling |
| CustomerID | Customer number. Empty for some guest orders |
| Country | Country of the customer |

You do not download anything yourself: the first task of the pipeline downloads the data.

**The idea.** The company has one year of **history** (orders before 1 Dec 2011) and then receives **live orders** (1 to 9 Dec 2011).
- The batch job and the ML model learn from the history.
- The streaming job processes the live orders as they arrive and tags every order with the customer segment the model found.

## The pipeline

```
 prepare_data ──► batch_spark_sql ──► train_ml_segments ──► streaming_live_orders ──► report_and_checks
  (Python)          (Spark SQL)          (Spark ML)          (Structured Streaming)       (checks)
```

| # | Task | File | What it does | Output |
|---|---|---|---|---|
| 1 | prepare_data | `src/step1_prepare_data.py` | Downloads the Excel file and converts it to CSV. Splits it into history and one CSV per December day (the live orders). | `data/history`, `data/stream_staging` |
| 2 | batch_spark_sql | `src/step2_batch_sparksql.py` | Cleans the data (cancellation lines, missing customer, quantity or price ≤ 0, duplicates) and removes the order lines that were later cancelled (each cancellation removes the latest earlier order line with the same customer, product and quantity). Answers 6 business questions with Spark SQL. Builds the RFM table. | `output/batch/` (Parquet partitioned by month, answers as CSV, RFM) |
| 3 | train_ml_segments | `src/step3_ml_segments.py` | Runs the Pipeline `VectorAssembler → StandardScaler → KMeans` on Recency, Frequency and Monetary. Tries k = 3..6, picks the best Silhouette, saves the model and names the segments (VIP, Regular, At risk). | `output/ml/` |
| 4 | streaming_live_orders | `src/step4_streaming.py` | Reads the live order files as a stream. **Query 1:** revenue per country per 1-hour window with a 1-hour watermark (append mode, Parquet sink). **Query 2:** joins every live order with its ML segment (stream-static join), revenue per segment (complete mode, foreachBatch). | `output/stream/` |
| 5 | report_and_checks | `src/step5_report.py` | Counts the rows of four Parquet outputs (clean sales, customer segments and the two streaming outputs) and fails the run if one is missing or empty. Then it reads the other results and writes a short report. | `output/report/pipeline_report.md` |

**How the tasks connect:**
- The batch output (RFM) is the ML input.
- The ML output (customer segments) is joined inside the streaming job.
- The report checks four key Parquet outputs and reads the other results for the report.
- Airflow runs them in this order every day.

### Business questions (batch, Spark SQL)
1. How much revenue, how many orders and how many customers each month?
2. Which 10 countries bring the most revenue, and what is their average order value?
3. Which 10 products bring the most revenue?
4. Which weekday and hour have the most sales?
5. Who are the 10 best customers?
6. Which countries cancel the most invoices?

The answers and all other results of a real run are in [docs/RESULTS.md](docs/RESULTS.md).

## How to run

### What you need
- **Docker Desktop**, running. Nothing else: Java, Spark and Airflow are inside the image.
- About 4 GB of free RAM for Docker.

### Run with Airflow (the real way)
In this folder:

```bash
docker compose up -d --build
```

The first build takes a few minutes. Then:

1. Open **http://localhost:8080**. Airflow opens with no login, because this is a local demo.
2. Find the DAG **online_retail_pipeline**, switch it **on** and press **Trigger** (▶).
3. Open the **Grid** view to watch each task turn green. Click a task, then **Logs**, to see its output: the tables, the silhouette scores and the micro-batches.
4. When all 5 tasks are green, read `output/report/pipeline_report.md`.

To stop everything: `docker compose down`.

### Run without Airflow (quick test)
```bash
docker compose run --rm airflow bash -c "cd /opt/project/src && python run_all.py"
```

### Run one step and open the Spark UI
Every Spark step accepts `--keep-ui`. Spark stays alive at the end so you can open **http://localhost:4040**:

```bash
docker compose exec -it airflow bash -c "cd /opt/project/src && python step2_batch_sparksql.py --keep-ui"
```

### Live streaming demo
One file arrives every 6 seconds, and you watch the segment table update after every micro-batch. When the last file has arrived, the demo processes what is left (`processAllAvailable`) and stops both queries:

```bash
docker compose exec -it airflow bash -c "cd /opt/project/src && python step4_streaming.py --demo --keep-ui"
```

While it runs, the Spark UI has a **Structured Streaming** tab with the input rate and the batch durations.

> Run steps 1 to 3 once before running a later step alone, because each step needs the output of the one before it.

## Project structure
```
├── dags/online_retail_pipeline.py   Airflow DAG (schedule, retries, failure alert)
├── src/
│   ├── common.py                    paths + SparkSession used by every step
│   ├── step1_prepare_data.py
│   ├── step2_batch_sparksql.py
│   ├── step3_ml_segments.py
│   ├── step4_streaming.py
│   ├── step5_report.py
│   └── run_all.py                   runs the 5 steps without Airflow
├── docs/
│   ├── SPARK_UI.md                  what every Spark UI tab shows, for this project
│   ├── DISCUSSION_GUIDE.md          each task explained + likely questions
│   └── RESULTS.md                   the tables of a real run
├── Dockerfile                       Airflow 3.4.1 + Java + PySpark 4.0.5
├── docker-compose.yml
└── requirements.txt
```

`data/` and `output/` are created when the pipeline runs. They are not in Git.
