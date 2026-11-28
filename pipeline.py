"""Ingest chatbot request metrics into Delta Lake and publish hourly reports."""
import argparse
import csv
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import SparkSession, Window, functions as F

ROOT = Path(__file__).resolve().parent

FIELDS = ("request_id", "started_at", "model", "latency_ms", "outcome")
EVENT_SCHEMA = """
request_id STRING, started_at STRING, model STRING,
latency_ms LONG, outcome STRING, _corrupt_record STRING
"""
FAILURES = {"timeout": "timeouts", "connection_error": "connection_errors", "empty_reply": "empty_replies"}
OUTCOMES = ("success", *FAILURES)


def spark_session():
    builder = (
        SparkSession.builder.appName("Chatbot Reliability")
        .master(os.environ.get("CHATBOT_SPARK_MASTER", "local[2]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("CHATBOT_SHUFFLE_PARTITIONS", "8"))
        .config("spark.jars.ivy", str(Path(os.environ.get("CHATBOT_IVY_DIR", ".ivy2")).resolve()))
        .config("spark.jars.ivySettings", str(ROOT / "config" / "ivysettings.xml"))
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def candidate_rows(spark, source):
    parsed = (
        spark.read.text(str(source))
        .select(F.sha2("value", 256).alias("raw_hash"),
                F.from_json("value", EVENT_SCHEMA).alias("event"))
        .select("raw_hash", "event.*")
        .withColumn("event_time", F.try_to_timestamp("started_at"))
    )
    invalid = (
        F.when(F.col("_corrupt_record").isNotNull(), "malformed JSON or invalid field type")
        .when(F.col("request_id").isNull() | ~F.col("request_id").rlike(r"^[A-Za-z0-9_-]{1,80}$"), "invalid request ID")
        .when(F.col("event_time").isNull() | ~F.col("started_at").rlike(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$"), "expected UTC timestamp")
        .when(F.col("model").isNull() | ~F.col("model").rlike(r"^[A-Za-z0-9_.:-]{1,80}$"), "invalid model")
        .when(F.col("latency_ms").isNull() | (F.col("latency_ms") < 0), "invalid latency")
        .when(F.col("outcome").isNull() | ~F.col("outcome").isin(*OUTCOMES), "invalid outcome")
    )
    return (
        parsed.withColumn("reason", invalid)
        .withColumn("payload_hash", F.sha2(F.to_json(F.struct(*FIELDS)), 256))
        .withColumn("source", F.lit(source.name))
    )


def ingest(spark, table_path, source):
    exists = DeltaTable.isDeltaTable(spark, str(table_path))
    candidates = candidate_rows(spark, source)
    valid = candidates.filter(F.col("reason").isNull()).dropDuplicates(["request_id", "payload_hash"])
    malformed = candidates.filter(F.col("reason").isNotNull())
    if exists:
        accepted = (
            spark.read.format("delta").load(str(table_path))
            .filter(F.col("reason").isNull())
            .select("request_id", F.col("payload_hash").alias("previous_hash"))
        )
        valid = valid.join(accepted, "request_id", "left")
    else:
        valid = valid.withColumn("previous_hash", F.lit(None).cast("string"))

    # Known IDs keep their original payload. New IDs with conflicting variants are quarantined.
    versions = Window.partitionBy("request_id")
    classified = (
        valid.withColumn("variant_count", F.count("*").over(versions))
        .withColumn("reason",
            F.when(F.col("previous_hash").isNotNull() & (F.col("previous_hash") != F.col("payload_hash")),
                   "conflicts with accepted request")
            .when(F.col("previous_hash").isNull() & (F.col("variant_count") > 1),
                  "conflicting variants in batch"))
        .filter(F.col("previous_hash").isNull() | F.col("reason").isNotNull())
        .select(*candidates.columns)
        .unionByName(malformed)
    )
    receipts = (
        classified.withColumn(
            "receipt_id",
            F.when(F.col("reason").isNull(), F.concat(F.lit("event:"), F.col("request_id")))
            .otherwise(F.concat(F.lit("reject:"), F.sha2(F.to_json(F.struct(
                "source", F.when(F.col("reason").startswith("conflict"), F.col("payload_hash"))
                .otherwise(F.col("raw_hash")).alias("rejection_hash")
            )), 256))),
        )
        .select(
            "receipt_id",
            F.when(F.col("reason").isNull(), F.col("request_id")).alias("request_id"),
            "source", "reason",
            *[F.when(F.col("reason").isNull(), F.col(name)).alias(name)
              for name in ("event_time", "model", "latency_ms", "outcome", "payload_hash")],
        )
        .dropDuplicates(["receipt_id"])
    )
    if exists:
        (
            DeltaTable.forPath(spark, str(table_path)).alias("target")
            .merge(receipts.alias("source"), "target.receipt_id = source.receipt_id")
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        receipts.write.format("delta").mode("errorifexists").save(str(table_path))


def hourly_report(events, target_ms):
    success = F.col("outcome") == "success"
    return (
        events.filter(F.col("reason").isNull())
        .groupBy(F.date_trunc("hour", "event_time").alias("hour_utc"), "model")
        .agg(
            F.count("*").alias("requests"),
            F.count_if(success).alias("successes"),
            F.count_if(success & (F.col("latency_ms") <= target_ms)).alias("on_time"),
            F.percentile_approx(F.when(success, F.col("latency_ms")), 0.95).alias("p95_success_ms"),
            *[F.count_if(F.col("outcome") == outcome).alias(column)
              for outcome, column in FAILURES.items()],
        )
        .withColumn("success_rate", F.round(F.col("successes") / F.col("requests"), 4))
        .withColumn("on_time_rate", F.round(F.col("on_time") / F.col("requests"), 4))
        .withColumn("target_ms", F.lit(target_ms))
        .orderBy("hour_utc", "model")
        .withColumn("hour_utc", F.date_format("hour_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
    )


def objective_report(hourly, objective_percent):
    """Evaluate each model over all ingested hours using request-weighted counts."""
    return (
        hourly.groupBy("model")
        .agg(F.sum("requests").alias("requests"), F.sum("on_time").alias("on_time"))
        .withColumn("misses", F.col("requests") - F.col("on_time"))
        .withColumn("allowed_misses", F.expr(f"(requests * {100 - objective_percent}) DIV 100"))
        .withColumn("objective_percent", F.lit(objective_percent))
        .withColumn("objective_met", F.col("misses") <= F.col("allowed_misses"))
        .orderBy("model")
    )


def export_csv(frame, path):
    temporary = None
    try:
        with NamedTemporaryFile(mode="w", encoding="utf-8", newline="", dir=path.parent, delete=False) as stream:
            temporary = Path(stream.name)
            writer = csv.writer(stream)
            writer.writerow(frame.columns)
            writer.writerows(frame.toLocalIterator())
        temporary.replace(path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("batch", type=Path, help="one UTF-8 JSONL file")
    parser.add_argument("--output", type=Path, required=True, help="warehouse and report directory")
    parser.add_argument("--target-ms", type=int, default=10000)
    parser.add_argument("--objective-percent", type=int, default=80)
    args = parser.parse_args()
    if not args.batch.is_file() or args.target_ms <= 0:
        parser.error("provide an existing JSONL file and a positive latency target")

    if not 1 <= args.objective_percent <= 100:
        parser.error("--objective-percent must be between 1 and 100")

    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    table = output / "receipts"
    spark = spark_session()
    try:
        ingest(spark, table, args.batch.resolve())
        receipts = spark.read.format("delta").load(str(table))
        hourly = hourly_report(receipts, args.target_ms).cache()
        export_csv(hourly, output / "hourly_reliability.csv")
        export_csv(objective_report(hourly, args.objective_percent), output / "model_objectives.csv")
        rejected = receipts.filter(F.col("reason").isNotNull()).select("source", "reason")
        export_csv(rejected.groupBy("source", "reason").count().orderBy("source", "reason"),
                   output / "rejections.csv")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
