"""Generate the reproducible, synthetic portfolio report."""
import argparse
import csv
import hashlib
import json
import os
import platform
import statistics
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path

from dataflow.engine import run


def generate(path, count):
    regions = ["MY", "BD", "GB", "US"]
    with path.open("w", newline="", encoding="utf-8") as stream:
        out = csv.writer(stream)
        out.writerow(["order_id", "region", "amount"])
        for i in range(count):
            out.writerow([f"O{i:07}", regions[i % 4], f"{i % 101}.{i % 100:02}"])


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--rows", type=int, default=80_000)
    p.add_argument("--output", type=Path, default=Path("demo/results.json"))
    args = p.parse_args()
    if args.rows < 12_000:
        p.error("Use at least 12,000 rows for the checkpoint demonstration")
    chunk = 2000
    with tempfile.TemporaryDirectory(prefix="dataflow-bench-") as tmp:
        root = Path(tmp)
        sample = root / "orders.csv"
        generate(sample, args.rows)
        timings = {}
        hashes = set()
        for workers in (1, 4):
            elapsed = []
            for iteration in range(3):
                prefix = root / f"fresh-{workers}-{iteration}"
                output = prefix.with_suffix(".jsonl")
                start = time.perf_counter()
                result = run(sample, output, prefix.with_suffix(".sqlite"), chunk_size=chunk, workers=workers)
                elapsed.append(time.perf_counter() - start)
                assert result.rows == args.rows and result.reused == 0
                hashes.add(sha(output))
            timings[str(workers)] = {"seconds": [round(t, 4) for t in elapsed], "median_seconds": round(statistics.median(elapsed), 4)}
        paused = run(sample, root/"resumed.jsonl", root/"resume.sqlite", workers=1, chunk_size=chunk, stop_after=5)
        assert not (root/"resumed.jsonl").exists()
        resumed = run(sample, root/"resumed.jsonl", root/"resume.sqlite", workers=4, chunk_size=chunk)
        assert paused.computed == resumed.reused == 5
        hashes.add(sha(root/"resumed.jsonl"))
        assert len(hashes) == 1
    report = {"generated_utc":datetime.now(UTC).isoformat(), "fixture":"synthetic orders CSV", "rows":args.rows,
              "chunk_size":chunk, "python":platform.python_version(), "platform":platform.system() + " " + platform.machine(),
              "visible_cores":os.cpu_count(), "fresh_runs":timings, "paused":paused.as_dict(), "resumed":resumed.as_dict(),
              "output_sha256":hashes.pop()}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2)+"\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
