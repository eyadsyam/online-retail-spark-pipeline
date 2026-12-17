# The Spark UI, explained for this project

Every team member must be able to open the Spark UI and explain what it shows.

## How to open it

Run any step with `--keep-ui`:

```bash
docker compose exec -it airflow bash -c "cd /opt/project/src && python step2_batch_sparksql.py --keep-ui"
```

Then open **http://localhost:4040**.
- The UI lives only while the SparkSession lives. That is why `--keep-ui` waits for you to press Enter before it calls `spark.stop()`.
- If port 4040 is already in use, Spark takes 4041, 4042, and so on. The step prints the real link when it starts.

## Words you need first

| Word | Meaning | In this project |
|---|---|---|
| Application | The whole program: one driver plus its executors | Each step is one application, for example `OnlineRetail-1-Batch-SparkSQL` |
| Job | Created by every **action** (`count`, `show`, `write`, `collect`) | `raw.count()`, every `result.show()` and every `.write` is a job |
| Stage | A job is cut into stages at every **shuffle** | `GROUP BY` and `DISTINCT` need a shuffle, so they add a stage |
| Task | One per **partition** in a stage, and tasks run in parallel | After a shuffle there are 8 tasks, because `spark.sql.shuffle.partitions = 8` |
| Shuffle | Rows with the same key are sent to the same partition over the network | `GROUP BY Country` sends all rows of one country together |

## The tabs

### 1. Jobs
- One line per job, with its description, duration, and stages and tasks done.
- In the batch step you see a job for `count()`, then one job per business question for `show()`, then one job for every `write`.
- Click a job, then **DAG Visualization**. Each blue box is a stage, and an arrow between two boxes is a **shuffle (Exchange)**.
- **Event Timeline** shows when the executors were added and when each job ran.

### 2. Stages
- One line per stage, with **Input** (bytes read from files), **Shuffle Write** and **Shuffle Read**.
- A stage with a big Shuffle Write sits before a `GROUP BY` or `DISTINCT`. The next stage reads it as Shuffle Read.
- Click a stage to see its tasks: duration, records read, and **GC time**. A task much slower than the others means **skew**: one partition has far more data than the rest.

### 3. Storage
- Shows the **cached** DataFrames.
- The batch step calls `clean.cache()`, so here you see the cleaned table: its size in memory and how many partitions are cached.
- The ML step caches `data`, the RFM features, because KMeans reads it once for every k it tries.
- After `unpersist()` the entry disappears.

### 4. Environment
- All the settings: `spark.master = local[*]`, `spark.driver.memory = 2g`, `spark.sql.shuffle.partitions = 8`, `spark.sql.adaptive.enabled = true`, and the Java and Scala versions.

### 5. Executors
- In local mode there is a single **driver** that also works as the executor.
- **Cores** is how many tasks can run at the same time.
- You also see **Storage Memory** (cache), **Shuffle Read/Write** and the total task time.

### 6. SQL / DataFrame
- One entry per Spark SQL query. Click one to see its **physical plan** as a graph:
  - `Scan csv` / `Scan parquet`: reading the input.
  - `Filter`: our `WHERE` cleaning rules.
  - `HashAggregate` → `Exchange` → `HashAggregate`: a `GROUP BY` is done in two steps. Each partition first aggregates locally, the rows are shuffled, then the final aggregation runs.
  - `AQEShuffleRead`: Adaptive Query Execution (Lab 4) merged small shuffle partitions after seeing the real data size.
  - `BroadcastHashJoin`: in the streaming step, the small segments table is copied to every executor, so the join needs no shuffle.
- On a Parquet scan, **PartitionFilters** shows partition pruning: the one-month query reads only `year_month=2011-11`.

### 7. Structured Streaming (only for the streaming step)
- Run it with `step4_streaming.py --demo --keep-ui`.
- There is one line for each query: `hourly_country_sales` and `live_segment_sales`.
- Click a query to see charts for every micro-batch:
  - **Input Rate** and **Process Rate**: rows per second coming in, and rows per second processed.
  - **Input Rows**: one day-file per batch, because of `maxFilesPerTrigger = 1`.
  - **Batch Duration**: how long each micro-batch took.
  - **Aggregation State**: the number of window rows Spark keeps in the state store. With the **watermark** the old windows are removed, so the state does not grow forever.

## What to say in the discussion (short version)

> "Every action starts a job.
> A job is split into stages wherever data must be shuffled, for example by a GROUP BY.
> Each stage runs one task per partition, in parallel.
> In the Stages tab I can see how much data was shuffled.
> In the Storage tab I can see our cached clean table.
> In the SQL tab I can see the physical plan: the filter, the two-step aggregation and the Exchange.
> For streaming, the Structured Streaming tab shows each micro-batch, its input rows and its duration."
