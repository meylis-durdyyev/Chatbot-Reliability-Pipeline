# Chatbot Reliability Pipeline

This local PySpark and Delta Lake project measures how often a chatbot returns a reply on time. The bundled generator produces fictional request metadata. Each event has a request ID, UTC timestamp, model, latency, and outcome. Prompt and reply text are excluded.

## Run the demo

Use Python 3.10+ and Java 17. The first Spark run resolves Delta Lake's JVM dependencies from Maven Central.

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt

python generate.py runs/input
python pipeline.py runs/input/normal.jsonl --output runs/demo
python pipeline.py runs/input/incident.jsonl --output runs/demo
python pipeline.py runs/input/incident.jsonl --output runs/demo
python verify.py
```

Use a fresh output directory to reproduce the baseline. The final two runs produce the same hourly and rejection CSVs.

| Scenario | Expected result |
| --- | --- |
| Baseline, 10:00 UTC, llama-small | Four requests. Two on time (50%). Successful p95 latency is 12 seconds. |
| Late event for 10:00 UTC | Five requests. Three on time (60%). |
| Timeout spike, 11:00 UTC, llama-small | Four requests. Two timeouts. One on time (25%). |
| Incident replay | Hourly results and rejection counts stay the same. |

## Read the outputs

- `hourly_reliability.csv` contains the request count, success and on-time rates, approximate p95 latency for successful replies, and failure counts by UTC hour and model. On-time rate counts successful replies at or below the target (10 seconds by default) divided by **all** requests. A group with zero successes has a blank p95.
- `rejections.csv` counts quarantined records by source file and reason. It contains no raw log text.
- `receipts/` is a Delta Lake table. Accepted events and rejection receipts commit together. Event IDs deduplicate exact repeats. A conflicting payload for an accepted ID is quarantined. If multiple variants for a new ID arrive in one batch, all variants are quarantined.

## Scale and recovery

Run `python generate.py runs/large-input --extra 100000` to create a larger, repeatable batch. Point the pipeline at `runs/large-input/normal.jsonl` and use a separate output directory. Tune Spark parallelism using `CHATBOT_SPARK_MASTER` and `CHATBOT_SHUFFLE_PARTITIONS`.

This version uses one writer per output directory. Ingestion is incremental, while the CSV summaries are rebuilt from the Delta table on every run. This updates older hours when late events arrive and makes interrupted exports recoverable through replay. Each CSV is replaced atomically on its own. For a larger recurring feed, the next design step would be an hourly Delta summary updated only for affected hours.
