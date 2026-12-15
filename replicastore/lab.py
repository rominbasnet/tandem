"""Local supervisor and an isolated, reproducible process failure demonstration."""

import contextlib
import json
import os
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from .client import Client, file_hash, home
from .common import Problem, request
from .disk import atomic_write, own


def until(predicate, description, timeout=20):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if predicate():
            return
        time.sleep(0.1)
    raise RuntimeError(f"timed out waiting for {description}")


def ports():
    with contextlib.ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(4)]
        for conn in sockets:
            conn.bind(("127.0.0.1", 0))
        return [s.getsockname()[1] for s in sockets]


class Lab:
    """Only stop children we started. Never use a PID read from disk."""

    def __init__(self, root, port=None, chunk=8 << 20, interval=5, grace=10, dsn=""):
        self.root = root.resolve()
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        numbers = ports() if port is None else range(port, port + 4)
        self.ports = dict(zip(("gateway", "a", "b", "c"), numbers))
        self.procs = {}
        self.log = self.root / "services.log"
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("RS_")}
        self.env.update(RS_TOKEN=secrets.token_hex(32), RS_ADMIN_TOKEN=secrets.token_hex(32),
                        RS_NODE_TOKEN=secrets.token_hex(32), RS_CHUNK_BYTES=str(chunk),
                        RS_INTERVAL=str(interval), RS_GRACE=str(grace), RS_DATABASE_URL=dsn,
                        RS_NODES=",".join(f"{n}={self.url(n)}" for n in "abc"))
        self.client = Client(self.url("gateway"), self.env["RS_TOKEN"], self.env["RS_ADMIN_TOKEN"])

    def url(self, name):
        return f"http://127.0.0.1:{self.ports[name]}"

    def start(self, name):
        if name in self.procs and self.procs[name].poll() is None:
            raise RuntimeError(f"{name} already running")
        role = "gateway" if name == "gateway" else "node"
        env = dict(self.env, RS_PORT=str(self.ports[name]), RS_NODE_ID=name,
                   RS_DATA_DIR=str(self.root / name))
        if role == "node":
            for key in ("RS_TOKEN", "RS_ADMIN_TOKEN", "RS_DATABASE_URL"):
                env.pop(key, None)
        with self.log.open("ab") as log:
            proc = subprocess.Popen([sys.executable, "-m", "replicastore", role],
                                    env=env, stdout=log, stderr=log, start_new_session=True)
        self.procs[name] = proc

        def ready():
            if proc.poll() is not None:
                raise RuntimeError(f"could not start {name}. See {self.log}")
            try:
                if role == "gateway":
                    self.client.api("GET", "/v1/admin/cluster")
                else:
                    request(self.url(name), self.env["RS_NODE_TOKEN"], "GET", "/health", timeout=1)
                return True
            except Problem:
                return False
        until(ready, f"{name} to start")

    def stop(self, name, crash=False):
        proc = self.procs.pop(name, None)
        if proc is not None and proc.poll() is None:
            proc.kill() if crash else proc.terminate()
            try:
                proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

    def __enter__(self):
        try:
            for name in ("a", "b", "c", "gateway"):
                self.start(name)
            return self
        except BaseException:
            self.close()
            raise

    def close(self):
        for name in reversed(list(self.procs)):
            self.stop(name)

    def __exit__(self, *exc):
        self.close()


def up(port):
    if not 1024 <= port <= 65532:
        raise ValueError("select a base port from 1024 to 65532")
    root = home()
    with own(root), Lab(root, port) as lab:
        config = {"url": lab.client.base, "token": lab.client.token, "admin": lab.client.admin}
        atomic_write(root / "client.json", json.dumps(config).encode())
        print(f"ReplicaStore ready at {lab.client.base}  |  three local nodes, two copies")
        print(f"State and logs in {root}")
        print("Open another terminal in this directory. Stop here with Ctrl+C.", flush=True)
        while True:
            for name, proc in lab.procs.items():
                if proc.poll() is not None:
                    print(f"{name} exited. Check {lab.log}.", file=sys.stderr)
                    if name == "gateway":
                        raise RuntimeError("gateway exited")
                    lab.stop(name)
                    break
            time.sleep(1)


def check(test, note):
    if not test:
        raise RuntimeError(note)


def demo():
    """Never touch the persistent lab or a configured remote cluster."""
    with tempfile.TemporaryDirectory(prefix="replicastore-demo-") as directory:
        root = Path(directory)
        source = root / "backup.bin"
        source.write_bytes(os.urandom(3 * 1024 * 1024))
        digest = file_hash(source)
        with Lab(root, chunk=256 * 1024, interval=1, grace=0.8) as lab:
            client = lab.client

            def status():
                return client.api("GET", "/v1/admin/cluster")

            print("1/6   Started three storage processes and one gateway.", flush=True)
            oid = client.upload(source, stop_after=4, quiet=True)
            pending = client.api("GET", f"/v1/uploads/{oid}")
            check(len(pending["parts"]) == 4 and pending["state"] == "open", "pause failed")
            client.upload(source, oid, quiet=True)
            start = status()
            check(start["available_replicas"] == 24, "expected exactly 24 replicas")
            print("2/6   Paused after 4 chunks, resumed and verified 12 chunks × 2 copies.", flush=True)
            lab.stop("b", crash=True)
            outage = status()
            check(outage["under_replicated"] > 0, "could not observe under-replication")
            print(f"3/6   Killed node b. {outage['under_replicated']} chunks need a copy.", flush=True)
            downloaded = root / "restored.bin"
            client.download(oid, downloaded)
            check(file_hash(downloaded) == digest, "download differs from input")
            print("4/6   Download matched the source while b was offline.", flush=True)
            until(lambda: status()["under_replicated"] == 0, "automatic repair")
            check(status()["available_replicas"] == 24, "repair incomplete")
            print("5/6   Background repair restored all 24 copies across a and c.", flush=True)
            lab.start("b")
            client.api("POST", "/v1/admin/scrub")
            part = client.api("GET", f"/v1/objects/{oid}/manifest")["parts"][0]
            filename = f"{oid}.0.{part['sha256']}"
            damaged = root / part["nodes"][0] / "chunks" / filename
            damaged.write_bytes(b"intentional fault in temporary demo directory")
            check(client.download(oid) == digest, "corruption fallback failed")
            client.api("POST", "/v1/admin/scrub")
            check(file_hash(damaged) == part["sha256"], "scrub did not fix damaged copy")
            print("6/6   Rejoined b, corrupted one copy, verified failover and repaired it.")
            print(f"PASS  SHA-256  {digest}")
