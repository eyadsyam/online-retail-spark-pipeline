"""STEP 3 - Spark ML: customer segmentation with KMeans on RFM features.

Input : output/batch/customer_rfm     (made by the batch step)
Output: output/ml/kmeans_rfm_model    the trained PipelineModel (saved, re-usable)
        output/ml/customer_segments   segment of every customer (used by the streaming step)
        output/ml/silhouette_by_k.csv the evaluation of each k we tried

Why KMeans? We have no label ("good customer" is not written anywhere), so this is
UNSUPERVISED learning: KMeans groups customers that behave alike.
"""
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import functions as F

from common import (ML_METRICS_CSV, MODEL_DIR, RFM_PARQUET, SEGMENTS_PARQUET, finish,
                    get_spark, job_name, parse_args, write_single_csv)

K_VALUES = [3, 4, 5, 6]      # the business wants at least 3 segments
OTHER_NAMES = ["Regular", "Occasional", "Low value", "Very low value"]  # from best to worst


def build_pipeline(k: int) -> Pipeline:
    # 1) VectorAssembler (Transformer): puts the 3 feature columns into one "features" vector
    assembler = VectorAssembler(inputCols=["recency_days", "log_frequency", "log_monetary"],
                                outputCol="raw_features")
    # 2) StandardScaler (Estimator): same scale for every feature, otherwise money (thousands)
    #    would dominate recency (days) in the distance KMeans computes
    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True)
    # 3) KMeans (Estimator): finds k centers and gives each customer the nearest one
    kmeans = KMeans(k=k, seed=42, featuresCol="features", predictionCol="segment_id")
    return Pipeline(stages=[assembler, scaler, kmeans])


def main():
    args = parse_args("Spark ML customer segmentation")
    spark = get_spark("OnlineRetail-2-SparkML-KMeans")

    rfm = spark.read.parquet(str(RFM_PARQUET))
    # Frequency and money are very skewed (a few huge customers), log1p makes them more balanced
    data = (rfm.withColumn("log_frequency", F.log1p("frequency"))
               .withColumn("log_monetary", F.log1p("monetary"))
               .cache())
    print(f"[ml] customers: {data.count():,}")

    # ---------------- Evaluate several k with the Silhouette score ----------------
    # Silhouette is between -1 and 1: closer to 1 = customers are close to their own
    # segment and far from the other segments.
    evaluator = ClusteringEvaluator(featuresCol="features", predictionCol="segment_id",
                                    metricName="silhouette")
    scores = []
    for k in K_VALUES:
        job_name(spark, f"Train and evaluate KMeans k={k}")
        model = build_pipeline(k).fit(data)
        score = evaluator.evaluate(model.transform(data))
        scores.append((k, round(score, 4)))
        print(f"[ml] k={k}  silhouette={score:.4f}")

    best_k = max(scores, key=lambda s: s[1])[0]
    print(f"[ml] best k = {best_k}")
    write_single_csv(spark.createDataFrame(scores, ["k", "silhouette"]), ML_METRICS_CSV)

    # ---------------- Train the final model and save it ----------------
    job_name(spark, f"Train the final model k={best_k} and save it")
    model = build_pipeline(best_k).fit(data)
    model.write().overwrite().save(str(MODEL_DIR))
    print(f"[ml] model saved: {MODEL_DIR}")

    # Re-load it, exactly like a real application would use a saved model
    model = PipelineModel.load(str(MODEL_DIR))
    predicted = model.transform(data)

    # ---------------- Give each segment a business name ----------------
    # KMeans only returns numbers (0, 1, 2 ...). We look at the average R, F, M of each
    # segment and name it with simple rules (the profile has only k rows, so collect() is fine):
    #   highest average spend               -> "VIP"
    #   longest time since the last order   -> "At risk (inactive)"
    #   the others, by spend                -> "Regular", "Occasional", "Low value"
    profile = (predicted.groupBy("segment_id")
               .agg(F.count("*").alias("customers"),
                    F.round(F.avg("recency_days"), 1).alias("avg_recency_days"),
                    F.round(F.avg("frequency"), 1).alias("avg_orders"),
                    F.round(F.avg("monetary"), 1).alias("avg_spent")))
    job_name(spark, "Name the segments and save customer segments")
    rows = sorted(profile.collect(), key=lambda r: r["avg_spent"], reverse=True)
    names = {rows[0]["segment_id"]: "VIP"}
    rest = rows[1:]
    if rest:
        inactive = max(rest, key=lambda r: r["avg_recency_days"])
        names[inactive["segment_id"]] = "At risk (inactive)"
        others = [r for r in rest if r["segment_id"] != inactive["segment_id"]]
        for r, name in zip(others, OTHER_NAMES):
            names[r["segment_id"]] = name
    name_df = spark.createDataFrame(list(names.items()), ["segment_id", "segment_name"])
    profile = profile.join(name_df, "segment_id")
    print("[ml] segment profile:")
    profile.orderBy(F.desc("avg_spent")).show(truncate=False)

    segments = (predicted.join(profile.select("segment_id", "segment_name"), "segment_id")
                .select("CustomerID", "segment_id", "segment_name",
                        "recency_days", "frequency", "monetary"))
    segments.write.mode("overwrite").parquet(str(SEGMENTS_PARQUET))
    write_single_csv(profile.orderBy(F.desc("avg_spent")), SEGMENTS_PARQUET.parent / "segment_profile")
    print(f"[ml] customer segments saved: {SEGMENTS_PARQUET}")

    if not args.keep_ui:      # with --keep-ui we keep the cache so the Storage tab can show it
        data.unpersist()
    finish(spark, args.keep_ui)


if __name__ == "__main__":
    main()
