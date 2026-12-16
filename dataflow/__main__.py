import argparse
import csv
import json
import sqlite3
from pathlib import Path

from .engine import run


def main():
    parser = argparse.ArgumentParser(description="Normalize an orders CSV into resumable JSONL")
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--checkpoint", type=Path, default=Path(".dataflow/checkpoints.sqlite"))
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--chunk-size", type=int, default=2000)
    parser.add_argument("--stop-after", type=int, help="Pause after this many new chunks (serial demonstration)")
    args = parser.parse_args()
    try:
        result = run(args.source, args.output, args.checkpoint, workers=args.workers, chunk_size=args.chunk_size, stop_after=args.stop_after)
    except KeyboardInterrupt:
        print("Interrupted. Re-run with the same CSV, chunk size and checkpoint to resume.")
        return 130
    except (ValueError, OSError, sqlite3.Error, csv.Error) as exc:
        parser.exit(1, f"DataFlow: {exc}\n")
    print(json.dumps(result.as_dict(), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
