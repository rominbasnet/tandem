# ReplicaStore

**A Python object store that keeps serving files when a storage process dies.** Upload a file, inspect where the chunks landed, kill one node and watch the remaining nodes restore the missing copies. The failure demo checks the downloaded bytes against the original SHA-256.

Linux · Python 3.11+ · SQLite or PostgreSQL · HTTP · systemd · Prometheus

## See recovery in one command

From the extracted `replica-store` directory, run the following in a Linux terminal.

```bash
python3 --version
python3 -m replicastore demo
```

The local lab needs only Python 3.11+ with SQLite support. No package install, cloud account, root privileges or Docker needed. On Windows use Linux through WSL. The demo uses temporary data and free loopback ports. It stops only child processes that it created.

1. Start a gateway and three storage services.
2. Pause a 3 MiB upload after four chunks, resume it and confirm 24 physical copies of 12 chunks.
3. Kill node B. Eight chunks now have one available copy.
4. Download the file and verify its SHA-256 with B still offline.
5. Wait for automatic repair on A and C, then restart B.
6. Corrupt a copy in the temporary lab. Read via a valid copy and run a repair scan.

A successful run ends with `PASS` and the random fixture's digest. Every demonstration starts fresh.

**Already know FastAPI?** Start with [Linux, Uvicorn and the storage processes](docs/linux-and-fastapi.md). There is a small working FastAPI notes app in [examples/notes.py](examples/notes.py).

## Store your own file

In terminal 1, start a persistent cluster. Leave it running.

```bash
python3 -m replicastore up
```

In terminal 2, open the same directory and try the client.

```bash
python3 -m replicastore cluster
ID=$(python3 -m replicastore upload README.md)
python3 -m replicastore inspect "$ID"
python3 -m replicastore download "$ID" restored.md
sha256sum README.md restored.md
python3 -m replicastore verify "$ID"
python3 -m replicastore list
```

New downloads refuse to overwrite existing files. The CLI writes upload IDs to standard output and progress messages to standard error. Press Ctrl+C in terminal 1 to shut down. Run `up` again from the same directory to reuse the data. A fresh set of local credentials is issued each time.

### Pause and resume

```bash
dd if=/dev/urandom of=sample.bin bs=1M count=17 status=none
ID=$(python3 -m replicastore upload sample.bin --stop-after 1)
python3 -m replicastore progress "$ID"
python3 -m replicastore resume "$ID" sample.bin
python3 -m replicastore inspect "$ID"
```

For an unexpected interruption, copy the ID printed at the start of the upload. Resume checks the original file's length and SHA-256 before sending missing parts. A normal part is 8 MiB. An upload with no activity for a day expires by default.

### Drain a node without killing it

```bash
python3 -m replicastore drain b
python3 -m replicastore scrub
python3 -m replicastore inspect "$ID"
python3 -m replicastore undrain b
python3 -m replicastore scrub
python3 -m replicastore repairs
python3 -m replicastore metrics
```

Drain excludes a node from new placement. A scrub verifies checksums, repairs missing copies and moves data off draining nodes when two healthy destinations exist. Unfinished work remains in the repair queue. To remove an object use `delete ID`. Use `cancel ID` for an incomplete upload.

## How it fits together

```mermaid
flowchart TD
    CLI["Python CLI"] --> G["Gateway · port 8800"]
    F["Optional FastAPI app · port 8000"] --> G
    G <--> D[("SQLite or PostgreSQL")]
    G --> R["Repair worker in gateway"]
    G --> A["Node A · 8801"]
    G --> B["Node B · 8802"]
    G --> C["Node C · 8803"]
    R -.-> A
    R -.-> B
    R -.-> C
```

The gateway is the only service that publishes objects. Storage nodes keep immutable chunk keys on disk. A successful part upload requires two independent node acknowledgments. Finalization checks the ordered bytes against the whole-file hash. Reads can fall back to another replica and support a single HTTP byte range.

| Explore | Where to start |
| --- | --- |
| Operating system, ports, example app | [Linux and FastAPI](docs/linux-and-fastapi.md) |
| Durability, placement, repair and failure policy | [Design notes](docs/design.md) |
| HTTP endpoints and environment variables | [API and configuration](docs/api.md) |
| Docker Compose, monitoring and four Linux hosts | [Deployment guide](docs/deployment.md) |
| Automated fault checks and throughput | [Experiments](docs/experiments.md) |
| Gateway and object lifecycle | [gateway.py](replicastore/gateway.py) |
| Node selection and repair queue | [cluster.py](replicastore/cluster.py) |
| Physical data and durable writes | [node.py](replicastore/node.py) and [disk.py](replicastore/disk.py) |
| Persistent metadata | [schema.sql](replicastore/schema.sql) and [catalog.py](replicastore/catalog.py) |

## Run the checks

```bash
python3 -m unittest discover -v
python3 -m tests.benchmark --mib 8 --chunk-kib 1024 --runs 3
```

The optional notes test skips if its dependencies are absent. Tests use disposable clusters on random local ports. A dedicated PostgreSQL CI job runs the integration suite against a fresh database. To install the CLI into an existing virtual environment, run `python3 -m pip install .` and use `replicastore --help`.

## Boundaries

This is a private learning cluster. One host with three processes demonstrates process failure. A disk or host failure can take down every local replica. The gateway and catalog are single points of failure. There is one shared client namespace and a separate admin token. Keep internal HTTP on trusted, isolated networks. There is no built-in TLS termination, tenant isolation, consensus, encryption at rest or independent backup. Never keep your only copy here.

Local data, service logs and credentials are under `.replicastore/`. The included `.gitignore` excludes runtime state, generated Compose credentials and deployment inventory. Review your staged files before publishing.
