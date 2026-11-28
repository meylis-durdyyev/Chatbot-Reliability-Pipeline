"""Publish an incident walkthrough from real Delta versions and verified reports."""
import csv
import json
import shutil
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from delta import DeltaTable

from generate import generate
from pipeline import hourly_report, ingest, spark_session

ROOT = Path(__file__).resolve().parent


def snapshot(spark, table, version):
    receipts = spark.read.format("delta").option("versionAsOf", version).load(str(table))
    return {
        "version": version,
        "hours": [row.asDict() for row in hourly_report(receipts, 10000).collect()],
        "rejections": [row.asDict() for row in receipts.where("reason IS NOT NULL")
                       .groupBy("source", "reason").count().orderBy("source", "reason").collect()],
    }


def latest(spark, table):
    return DeltaTable.forPath(spark, str(table)).history(1).first().version


def write_csv(path, rows):
    with path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def build(destination):
    with TemporaryDirectory() as directory:
        root = Path(directory)
        generate(root)
        table = root / "receipts"
        spark = spark_session()
        try:
            ingest(spark, table, root / "normal.jsonl")
            baseline_version = latest(spark, table)
            ingest(spark, table, root / "incident.jsonl")
            incident = snapshot(spark, table, latest(spark, table))
            ingest(spark, table, root / "incident.jsonl")
            replay = snapshot(spark, table, latest(spark, table))
            baseline = snapshot(spark, table, baseline_version)
        finally:
            spark.stop()

        assert incident["hours"] == replay["hours"]
        assert incident["rejections"] == replay["rejections"]
        assert [sum(row["requests"] for row in stage["hours"])
                for stage in (baseline, incident, replay)] == [5, 11, 11]
        assert sum(row["count"] for row in incident["rejections"]) == 3

        destination.mkdir(parents=True, exist_ok=True)
        for name in ("index.html", "style.css", "demo.js"):
            shutil.copyfile(ROOT / name, destination / name)
        (destination / "incident.json").write_text(json.dumps({
            "baseline": baseline, "incident": incident, "replay": replay
        }), encoding="utf-8")
        write_csv(destination / "hourly_reliability.csv", incident["hours"])
        write_csv(destination / "rejections.csv", incident["rejections"])


if __name__ == "__main__":
    build(Path(sys.argv[1]))
