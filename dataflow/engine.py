"""Bounded, restartable processing for immutable CSV input snapshots."""
from __future__ import annotations

import csv
import hashlib
import itertools
import json
import os
import re
import sqlite3
import tempfile
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, wait
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path

VERSION = "orders-v1"
HEADER = ["order_id", "region", "amount"]
MAX_CHUNK = 20_000


@dataclass(frozen=True)
class Result:
    run_id: str
    status: str
    rows: int
    chunks: int
    reused: int
    computed: int
    amount_cents: int

    def as_dict(self) -> dict:
        return asdict(self)


@contextmanager
def snapshot(source: Path):
    # Hash the exact bytes we will process, not a mutable original file.
    with tempfile.TemporaryDirectory(prefix="dataflow-source-") as folder:
        copied = Path(folder) / "snapshot.csv"
        digest = hashlib.sha256()
        with source.open("rb") as original, copied.open("wb") as output:
            while block := original.read(1024 * 1024):
                digest.update(block)
                output.write(block)
        yield copied, digest.hexdigest()


def batches(source: Path, size: int):
    with source.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        if next(reader, None) != HEADER:
            raise ValueError("CSV header must be order_id,region,amount")
        rows = enumerate(reader, start=1)
        number = 0
        while batch := list(itertools.islice(rows, size)):
            yield number, batch
            number += 1


def transform(batch):
    lines, total = [], 0
    for number, row in batch:
        if len(row) != 3:
            raise ValueError(f"Record {number}: expected three columns")
        order_id, region, amount = (value.strip() for value in row)
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", order_id):
            raise ValueError(f"Record {number}: invalid order ID")
        if not re.fullmatch(r"[A-Z]{2}", region.upper()):
            raise ValueError(f"Record {number}: region must use two letters")
        if not re.fullmatch(r"[0-9]{1,9}(?:\.[0-9]{1,2})?", amount):
            raise ValueError(f"Record {number}: invalid nonnegative amount")
        whole, _, fractional = amount.partition(".")
        cents = 100 * int(whole) + int(fractional.ljust(2, "0"))
        total += cents
        lines.append(json.dumps({"order_id": order_id, "region": region.upper(), "amount_cents": cents}, separators=(",", ":")) + "\n")
    return "".join(lines), len(lines), total


def run(source: Path, destination: Path, database: Path, *, workers=2, chunk_size=2000, stop_after=None) -> Result:
    if not 1 <= workers <= 16 or not 1 <= chunk_size <= MAX_CHUNK:
        raise ValueError("Use 1–16 workers and 1–20,000 rows per chunk")
    if stop_after is not None and stop_after < 1:
        raise ValueError("stop-after must be positive")
    paths = (source, destination, database)
    if len({path.resolve() for path in paths}) != 3 or any(
        a.exists() and b.exists() and a.samefile(b) for a, b in itertools.combinations(paths, 2)
    ):
        raise ValueError("Input, output and checkpoint need distinct files")
    if destination.exists():
        raise FileExistsError("Output already exists. Choose a new output path.")
    database.parent.mkdir(parents=True, exist_ok=True)
    destination.parent.mkdir(parents=True, exist_ok=True)

    with snapshot(source) as (copied, digest), closing(sqlite3.connect(database, timeout=10)) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS chunks (
            run_id TEXT NOT NULL, number INTEGER NOT NULL, payload TEXT NOT NULL,
            rows INTEGER NOT NULL, cents INTEGER NOT NULL, PRIMARY KEY(run_id, number)
        )""")
        key = hashlib.sha256(f"{VERSION}:{digest}:{chunk_size}".encode()).hexdigest()
        reused = computed = expected = 0
        pending = {}

        def save(number, value):
            nonlocal computed
            payload, count, cents = value
            with db:
                cursor = db.execute("INSERT OR IGNORE INTO chunks VALUES (?,?,?,?,?)", (key, number, payload, count, cents))
                computed += cursor.rowcount

        def drain(all_pending=False):
            done = tuple(pending) if all_pending else wait(pending, return_when=FIRST_COMPLETED).done
            for future in done:
                number = pending.pop(future)
                save(number, future.result())

        with closing(batches(copied, chunk_size)) as chunks, ProcessPoolExecutor(max_workers=workers) if workers > 1 and stop_after is None else _serial() as pool:
            for number, batch in chunks:
                expected = number + 1
                if db.execute("SELECT 1 FROM chunks WHERE run_id=? AND number=?", (key, number)).fetchone():
                    reused += 1
                    continue
                if pool is None:
                    save(number, transform(batch))
                    if stop_after is not None and computed >= stop_after:
                        return summarize(db, key, "paused", reused, computed)
                else:
                    pending[pool.submit(transform, batch)] = number
                    if len(pending) >= workers * 2:
                        drain()
            if pending:
                drain(all_pending=True)
        result = summarize(db, key, "complete", reused, computed)
        if result.chunks != expected:
            raise RuntimeError("Incomplete checkpoint; output was not published")
        publish(db, key, destination)
        return result


@contextmanager
def _serial():
    yield None


def summarize(db, key, status, reused, computed):
    # Sum in Python to avoid SQLite overflow for very large integer totals.
    rows = chunks = total = 0
    for row_count, cents in db.execute("SELECT rows,cents FROM chunks WHERE run_id=?", (key,)):
        rows += row_count
        chunks += 1
        total += cents
    return Result(key, status, rows, chunks, reused, computed, total)


def publish(db, key, destination):
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="wb", dir=destination.parent, delete=False) as stream:
            temporary = Path(stream.name)
            for (payload,) in db.execute("SELECT payload FROM chunks WHERE run_id=? ORDER BY number", (key,)):
                stream.write(payload.encode("utf-8"))
            stream.flush()
            os.fsync(stream.fileno())
        # A hard link exposes the complete file without overwriting a competing output.
        os.link(temporary, destination)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
