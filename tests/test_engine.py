import csv
import json
import tempfile
import unittest
from pathlib import Path

from dataflow.engine import run


class EngineTests(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)
        self.source = self.root / "orders.csv"
        self.db = self.root / "checkpoints.sqlite"
        self.dest = self.root / "output.jsonl"
        self.write([["A", "my", "1.09"], ["B", "GB", "2"], ["C", "BD", "0.5"]])

    def write(self, rows):
        with self.source.open("w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow(["order_id", "region", "amount"])
            writer.writerows(rows)

    def test_parallel_matches_serial_and_keeps_source_order(self):
        result = run(self.source, self.dest, self.db, chunk_size=1, workers=2)
        other = self.root / "serial.jsonl"
        run(self.source, other, self.root / "serial.sqlite", chunk_size=1, workers=1)
        self.assertEqual(other.read_bytes(), self.dest.read_bytes())
        self.assertEqual(result.amount_cents, 359)
        self.assertEqual([json.loads(line)["order_id"] for line in other.read_text().splitlines()], ["A", "B", "C"])

    def test_pause_and_resume_reuses_durable_chunk(self):
        paused = run(self.source, self.dest, self.db, chunk_size=1, stop_after=1)
        self.assertEqual(paused.status, "paused")
        self.assertFalse(self.dest.exists())
        resumed = run(self.source, self.dest, self.db, chunk_size=1, workers=2)
        self.assertEqual(resumed.run_id, paused.run_id)
        self.assertEqual((resumed.reused, resumed.computed, resumed.rows), (1, 2, 3))

    def test_complete_cache_hit_and_new_input_key(self):
        a = run(self.source, self.dest, self.db, workers=1, chunk_size=2)
        hit = run(self.source, self.root / "hit.jsonl", self.db, workers=1, chunk_size=2)
        self.assertEqual((hit.run_id, hit.reused, hit.computed), (a.run_id, 2, 0))
        self.write([["D", "MY", "9"]])
        b = run(self.source, self.root / "changed.jsonl", self.db, workers=1, chunk_size=2)
        self.assertNotEqual(a.run_id, b.run_id)
        self.assertEqual((b.rows, b.amount_cents, b.reused), (1, 900, 0))

    def test_bad_record_has_no_partial_output(self):
        self.write([["A", "MY", "1"], ["B", "GB", "NaN"]])
        with self.assertRaisesRegex(ValueError, "Record 2"):
            run(self.source, self.dest, self.db, chunk_size=1, workers=1)
        self.assertFalse(self.dest.exists())

    def test_invalid_header_fails(self):
        self.source.write_text("a,b,c\n1,2,3\n")
        with self.assertRaisesRegex(ValueError, "header"):
            run(self.source, self.dest, self.db, workers=1)

    def test_does_not_overwrite_existing_output_or_input(self):
        self.dest.write_text("keep me")
        with self.assertRaises(FileExistsError):
            run(self.source, self.dest, self.db)
        with self.assertRaisesRegex(ValueError, "distinct"):
            run(self.source, self.source, self.db)
        self.assertEqual(self.dest.read_text(), "keep me")

    def test_header_only_produces_empty_output(self):
        self.write([])
        r = run(self.source, self.dest, self.db, workers=1)
        self.assertEqual((r.rows, r.chunks), (0, 0))
        self.assertEqual(self.dest.read_bytes(), b"")
