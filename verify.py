"""Run the demo and assert the results against hand-calculated expectations."""
from pathlib import Path
from tempfile import TemporaryDirectory

from generate import generate
from pipeline import hourly_report, ingest, objective_report, spark_session


def main():
    spark = spark_session()
    try:
        with TemporaryDirectory() as directory:
            root = Path(directory)
            generate(root)
            table = root / "receipts"

            def report():
                receipts = spark.read.format("delta").load(str(table))
                rows = hourly_report(receipts, 10000).collect()
                return {(row.hour_utc, row.model): row.asDict() for row in rows}

            ingest(spark, table, root / "normal.jsonl")
            hour = ("2026-11-28T10:00:00Z", "llama-small")
            baseline = report()[hour]
            assert (baseline["requests"], baseline["on_time"], baseline["p95_success_ms"]) == (4, 2, 12000)

            ingest(spark, table, root / "incident.jsonl")
            actual = report()
            late = actual[hour]
            assert (late["requests"], late["on_time"], late["on_time_rate"]) == (5, 3, 0.6)
            incident = actual[("2026-11-28T11:00:00Z", "llama-small")]
            assert (incident["requests"], incident["timeouts"], incident["on_time_rate"]) == (4, 2, 0.25)
            failed = actual[("2026-11-28T11:00:00Z", "llama-large")]
            assert failed["p95_success_ms"] is None and failed["empty_replies"] == 1

            for name in ("normal.jsonl", "incident.jsonl"):
                ingest(spark, table, root / name)
            assert report() == actual
            receipts = spark.read.format("delta").load(str(table))
            reasons = {row.reason for row in receipts.where("reason IS NOT NULL").collect()}
            assert reasons == {"conflicts with accepted request", "invalid latency",
                               "malformed JSON or invalid field type"}
            assert receipts.count() == 14
            objectives = {row.model: row for row in objective_report(
                hourly_report(receipts, 10000), 80
            ).collect()}
            small = objectives["llama-small"]
            assert (small.requests, small.on_time, small.misses, small.allowed_misses) == (9, 4, 5, 1)
            assert not small.objective_met
            print("Verified baseline, late arrival, incident, quarantined events, and replay.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
