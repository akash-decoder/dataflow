# DataFlow

[**Live benchmark and checkpoint replay**](https://dataflow-portfolio-mu.vercel.app/)

A local, checkpointed Python batch engine. It normalizes order CSVs into ordered JSONL using integer cents, with bounded parallel work and restartable SQLite checkpoints.

## Engineering case study

- **Problem:** An interrupted batch should not discard progress or publish incomplete files.
- **Decision:** Save completed chunks in SQLite keyed by the input snapshot, keep their order, and publish the final file only when all chunks exist.
- **Verification:** The [checkpoint test](tests/test_engine.py) proves completed chunks are reused; the [benchmark script](scripts/benchmark.py) compares the output digest across serial, parallel and resumed runs.
- **Next:** Measure peak memory on larger fixtures and add checkpoint retention before putting the engine behind a service.

## What the recorded run proves

The [live replay](https://dataflow-portfolio-mu.vercel.app/) uses 80,000 synthetic rows. A paused run saved five chunks; the resumed run reused those chunks and computed the remaining 35. Fresh serial, parallel and resumed runs produced byte-identical JSONL. The timing comparison is for this fixture and environment only.

## Run the sample

Requires Python 3.12+ and a filesystem that supports hard links for atomic, no-overwrite output publication.

```bash
python -m dataflow examples.csv result.jsonl --chunk-size 1 --stop-after 2
python -m dataflow examples.csv result.jsonl --checkpoint .dataflow/checkpoints.sqlite --chunk-size 1 --workers 2
```

The first command saves two chunks without publishing the output. The second reuses them, processes the rest and publishes the final file. The pause flag is an intentional serial checkpoint demonstration; normal runs can use multiple workers. If interrupted or a worker fails, rerun with the same input, chunk size, checkpoint and a destination that does not already exist. Uncommitted chunks may be recomputed, but saved chunks are reused. Invalid data is not skipped or retried automatically; correct the input to start a new run identity.

## How it works

1. Take a byte-for-byte local input snapshot and hash the bytes while copying.
2. Stream CSV records in chunks. Process at most twice the worker count in outstanding futures.
3. Store each successful chunk in a parent-process SQLite transaction. Run identity includes the source hash, chunk size and transform version, but not worker count.
4. Stream checkpointed results in original chunk order into a temporary sibling file. Publish the complete file without overwriting an existing destination.

Local state contains normalized rows in plain text. Use a private checkpoint directory, keep sensitive inputs out of the repo, and delete old checkpoints when they are no longer needed. Memory is bounded by the in-flight row chunks rather than total file length; individual record size still matters. Disk use grows with input and output. The same cached run can be reconstructed at a different destination without recomputing the chunks.

This is single-machine multiprocessing, not a distributed task queue. There is no upload service, remote worker pool, server authentication, or automatic checkpoint retention. Parallel speed varies with the workload, machine and worker startup cost.

## Verify and reproduce

```bash
python -m unittest discover -s tests -v
python -m scripts.benchmark
python -m scripts.build_demo
```

Open `demo/index.html` for the recorded synthetic benchmark and checkpoint replay. The benchmark repeats one- and four-worker fresh runs three times, then verifies that paused/resumed output has exactly the same SHA-256 as all six fresh outputs. End-to-end timings include copying the source, checkpoints, and output publication.
