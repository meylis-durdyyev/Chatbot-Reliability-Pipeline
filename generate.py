"""Write repeatable JSONL batches without prompt or response text."""
import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

START = datetime(2026, 11, 28, 10, tzinfo=timezone.utc)
MODELS = ("llama-small", "llama-large")


def event(request_id, minute, model, latency, outcome="success"):
    return {
        "request_id": request_id,
        "started_at": (START + timedelta(minutes=minute)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "model": model,
        "latency_ms": latency,
        "outcome": outcome,
    }


def generate(directory, extra=0):
    directory.mkdir(parents=True, exist_ok=True)
    normal = [
        event("r1", 1, "llama-small", 1000),
        event("r2", 2, "llama-small", 4000),
        event("r3", 3, "llama-small", 12000),
        event("r4", 4, "llama-small", 15000, "timeout"),
        event("r5", 5, "llama-large", 8000),
    ]
    incident = [
        normal[0],
        event("r2", 2, "llama-small", 6000),
        event("r6", 6, "llama-small", 3000),  # Late arrival for the preceding hour.
        event("r7", 61, "llama-small", 15000, "timeout"),
        event("r8", 62, "llama-small", 15000, "timeout"),
        event("r9", 63, "llama-small", 150, "connection_error"),
        event("r10", 64, "llama-small", 2000),
        event("r11", 65, "llama-large", 7000, "empty_reply"),
        event("r12", 66, "llama-large", -1),
    ]
    rng = random.Random(42)
    with (directory / "normal.jsonl").open("w", encoding="utf-8") as stream:
        for row in normal:
            stream.write(json.dumps(row) + "\n")
        for index in range(extra):
            minute = rng.randrange(1440)
            model = rng.choice(MODELS)
            outcome = "timeout" if rng.randrange(20) == 0 else "success"
            latency = 15000 if outcome == "timeout" else rng.randrange(300, 14000)
            stream.write(json.dumps(event(f"generated-{index}", minute, model, latency, outcome)) + "\n")
    with (directory / "incident.jsonl").open("w", encoding="utf-8") as stream:
        for row in incident:
            stream.write(json.dumps(row) + "\n")
        stream.write("{broken json\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--extra", type=int, default=0, help="additional synthetic requests")
    args = parser.parse_args()
    if args.extra < 0:
        parser.error("--extra must be nonnegative")
    generate(args.directory, args.extra)
