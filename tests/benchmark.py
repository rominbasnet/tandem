"""Measure end-to-end single-client throughput against a temporary cluster."""

import argparse
import json
import os
import platform
import statistics
import tempfile
import time
from pathlib import Path

from replicastore.client import file_hash
from replicastore.lab import Lab


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mib", type=int, default=8)
    parser.add_argument("--chunk-kib", type=int, default=1024)
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    if min(args.runs, args.mib, args.chunk_kib) < 1 or args.chunk_kib > 8192:
        parser.error("use positive values and at most 8192 KiB per chunk")
    with tempfile.TemporaryDirectory() as name:
        root = Path(name)
        source = root / "benchmark.bin"
        with source.open("wb") as stream:
            for _ in range(args.mib):
                stream.write(os.urandom(1024 * 1024))
        digest = file_hash(source)
        samples = []
        with Lab(root, chunk=args.chunk_kib * 1024, interval=3600) as cluster:
            for index in range(args.runs):
                destination = root / f"result-{index}"
                begin = time.perf_counter()
                oid = cluster.client.upload(source, quiet=True)
                middle = time.perf_counter()
                received = cluster.client.download(oid, destination)
                end = time.perf_counter()
                if digest != received or file_hash(destination) != digest:
                    raise RuntimeError("checksum mismatch")
                samples.append({"upload_MiB_s": args.mib / (middle - begin),
                                "download_MiB_s": args.mib / (end - middle)})
                destination.unlink()
                cluster.client.api("DELETE", f"/v1/objects/{oid}")
                cluster.client.api("POST", "/v1/admin/scrub")
        print(json.dumps({"python": platform.python_version(), "system": platform.system(),
                          "mode": "loopback, sqlite, three nodes, two replicas",
                          "settings": vars(args), "runs": samples,
                          "median": {k: statistics.median(s[k] for s in samples)
                                     for k in samples[0]}}, indent=2))


if __name__ == "__main__":
    main()
