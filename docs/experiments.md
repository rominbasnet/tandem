# Reproducible experiments

## Test behavior before measuring speed

```bash
python3 -m unittest discover -v
python3 -m replicastore demo
```

The integration suite binds real HTTP servers to random loopback ports. Most tests disable frequent background scans and trigger a pass via the admin API to make timing reproducible. The demo specifically waits for autonomous repair while a node is offline.

| Experiment | Check |
| --- | --- |
| Kill a storage child process | Successful download and two copies after recovery |
| Kill the gateway mid-upload | Upload ID and prior confirmed parts survive restart |
| Concurrent identical PUTs | One logical part and a stable pair of placements |
| Reuse an index with different bytes | HTTP 409 |
| Change a source file before resume | Client refuses to resume |
| Submit an incorrect whole-file digest | Publication fails, incomplete data stays hidden |
| Stop two nodes | A new part is refused and retry work survives gateway restart |
| Damage one replica | Fallback serves good bytes. A scan repairs disk contents. |
| Damage both copies of a later part | Client detects truncation and leaves no output file |
| Delete while a node is offline | Tombstone survives until the node returns |
| Simulate a failed atomic rename | Existing data survives and the temporary path is removed |
| Restart the persistent CLI lab | Previously published data remains readable |

For PostgreSQL tests, install `requirements-postgres.txt` and point `RS_TEST_DATABASE_URL` at a **fresh, disposable database exclusively for tests**. The worker scans all records in that database, including records from other runs. Never point it at real data. Local default tests use temporary SQLite files.

## Benchmark

```bash
python3 -m tests.benchmark --mib 8 --chunk-kib 1024 --runs 3
python3 -m tests.benchmark --mib 64 --chunk-kib 8192 --runs 5
```

Each invocation creates a temporary cluster. The source is random bytes. Upload time includes hashing, replicated writes and finalization. Download time includes hash verification and publication of a new output file. The result is checked against the source before cleanup. Results print as JSON with individual samples and medians.

A sample run on a shared Linux workspace with Python 3.12.16 used an 8 MiB file and 1 MiB chunks. Three runs yielded a median **22.5 MiB/s upload** and **162.4 MiB/s download**. These measurements include local filesystem caching and loopback traffic. Re-measure on your own hosts before drawing conclusions.

Change one setting at a time. Record storage type, CPU limits, chunk size, sample count and whether the file was in the page cache. Observe the gateway and storage processes with `ps` and `top`, then compare the results while a repair is active.
