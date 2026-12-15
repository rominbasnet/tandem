"""Public object API and privileged cluster operations."""

import hashlib
import re
import secrets

from . import MAX_CHUNK, MAX_PARTS
from .common import DIGEST, OBJECT, Problem, sha

UPLOAD = re.compile(rf"/v1/uploads/({OBJECT})(?:/(complete|parts/([0-9]{{1,5}})))?")
FILE = re.compile(rf"/v1/objects/({OBJECT})(/manifest)?")
DRAIN = re.compile(r"/v1/admin/nodes/([a-zA-Z0-9_-]{1,32})/(drain|undrain)")


def byte_range(value, size):
    """Translate a single HTTP range to a half-open interval."""
    if value is None:
        return 0, size
    invalid = Problem(416, "unsatisfiable byte range", {"Content-Range": f"bytes */{size}"})
    match = re.fullmatch(r"bytes=([0-9]{0,20})-([0-9]{0,20})", value)
    if not match or size == 0:
        raise invalid
    first, last = match.groups()
    if not first:
        if not last or not int(last):
            raise invalid
        return max(0, size - int(last)), size
    start = int(first)
    end = min(size, int(last) + 1) if last else size
    if start >= end:
        raise invalid
    return start, end


class Gateway:
    def __init__(self, cluster, token, admin, chunk_size):
        self.cluster = cluster
        self.db = cluster.db
        self.token, self.admin = token, admin
        if not 1024 <= chunk_size <= MAX_CHUNK:
            raise ValueError(f"chunk size must be 1024..{MAX_CHUNK}")
        self.chunk_size = chunk_size

    def start(self):
        self.cluster.start()

    def stop(self):
        self.cluster.stop()

    def observe(self, seconds):
        self.cluster.increment("requests_total")
        self.cluster.increment("request_seconds_total", seconds)

    def handle(self, h):
        method, path = h.command, h.path
        if path == "/health" and method == "GET":
            # Liveness is distinct from readiness to accept a replicated write.
            return h.send({"service": "replica-gateway", "alive": True})
        if path.startswith("/v1/admin/") or path == "/metrics":
            h.require(self.admin)
            return self.administration(h)
        h.require(self.token)
        if path == "/v1/uploads" and method == "POST":
            return h.send(self.create(h.read_json()), 201)
        if path == "/v1/objects" and method == "GET":
            return h.send(self.db.objects())
        if match := UPLOAD.fullmatch(path):
            oid, action, idx = match.groups()
            if method == "PUT" and idx is not None:
                obj = self.db.get(oid)
                idx = int(idx)
                if idx >= obj["count"]:
                    raise Problem(400, "part index outside upload")
                length = min(obj["chunk_size"], obj["size"] - idx * obj["chunk_size"])
                data = h.body(MAX_CHUNK, length)
                digest = sha(data)
                if h.headers.get("X-SHA256") != digest:
                    raise Problem(422, "missing or incorrect X-SHA256")
                with self.cluster.lock(oid):
                    if self.db.get(oid)["state"] != "open":
                        raise Problem(409, "upload already finalized")
                    part = self.db.reserve(oid, idx, length, digest)
                    nodes = self.cluster.write(part, data)
                return h.send({"idx": idx, "nodes": nodes, "sha256": digest})
            with self.cluster.lock(oid):
                if not action and method == "GET":
                    return h.send(self.db.manifest(oid))
                if not action and method == "DELETE":
                    return self.delete(h, oid, "open")
                if action == "complete" and method == "POST":
                    return h.send(self.finish(oid))
        if match := FILE.fullmatch(path):
            oid, manifest = match.groups()
            with self.cluster.lock(oid):
                if method == "DELETE" and not manifest:
                    return self.delete(h, oid, "ready")
                if self.db.get(oid)["state"] != "ready":
                    raise Problem(404, "object not published")
                obj = self.db.manifest(oid)
            if method == "GET" and manifest:
                return h.send(obj)
            if not manifest and method in ("GET", "HEAD"):
                return self.download(h, obj)
        raise Problem(404, "unknown endpoint")

    def create(self, data):
        name, size, digest = (data.get(key) for key in ("name", "size", "sha256"))
        if (not isinstance(name, str) or not name or not name.isprintable()
                or len(name) > 255 or "/" in name or "\\" in name or name in (".", "..")):
            raise Problem(400, "provide a printable base filename of at most 255 characters")
        if type(size) is not int or not 0 <= size <= self.chunk_size * MAX_PARTS:
            raise Problem(400, "invalid size or too many chunks")
        if not isinstance(digest, str) or not DIGEST.fullmatch(digest):
            raise Problem(400, "provide the lowercase SHA-256 of the entire file")
        return self.db.create(secrets.token_hex(16), name, size, digest, self.chunk_size)

    def finish(self, oid):
        obj = self.db.get(oid)
        if obj["state"] == "ready":
            return obj
        parts = self.db.parts(oid)
        if len(parts) != obj["count"] or any(not p["stored"] for p in parts):
            raise Problem(409, "missing or unconfirmed parts")
        digest = hashlib.sha256()
        health = self.cluster.health()
        for part in parts:
            digest.update(self.cluster.reconcile(part, health, finalize=True))
        if digest.hexdigest() != obj["sha256"]:
            raise Problem(422, "whole-file checksum mismatch; cancel and upload again")
        self.db.set_state(oid, "ready")
        self.cluster.increment("objects_published_total")
        return self.db.get(oid)

    def delete(self, h, oid, expected):
        if self.db.get(oid)["state"] != expected:
            raise Problem(409, "use the matching object or upload endpoint")
        self.db.set_state(oid, "deleted")
        return h.send(None)

    def download(self, h, obj):
        requested = h.headers.get("Range") if h.command == "GET" else None
        begin, end = byte_range(requested, obj["size"])
        headers = {"Accept-Ranges": "bytes", "ETag": f'"{obj["sha256"]}"',
                   "X-SHA256": obj["sha256"], "Content-Disposition": "attachment"}
        if requested:
            headers["Content-Range"] = f"bytes {begin}-{end-1}/{obj['size']}"
        size = obj["chunk_size"]

        def start():
            h.start(206 if requested else 200, end - begin, headers=headers)

        if h.command == "HEAD" or begin == end:
            return start()
        for idx in range(begin // size, (end - 1) // size + 1):
            with self.cluster.lock(obj["id"]):
                data = self.cluster.read(obj["parts"][idx])
            if not h.started:
                start()
            view = memoryview(data)[max(0, begin - idx * size):end - idx * size]
            h.wfile.write(view)
            self.cluster.increment("bytes_served_total", len(view))

    def administration(self, h):
        if h.command == "GET":
            if h.path == "/v1/admin/cluster":
                return h.send(self.cluster.status())
            if h.path == "/v1/admin/repairs":
                return h.send(self.db.jobs())
            if h.path == "/metrics":
                payload = self.metrics()
                h.start(200, len(payload), "text/plain; version=0.0.4; charset=utf-8")
                return h.wfile.write(payload)
        if h.command == "POST":
            if h.path == "/v1/admin/scrub":
                return h.send(self.cluster.scan(force=True))
            if match := DRAIN.fullmatch(h.path):
                name, action = match.groups()
                if name not in self.cluster.nodes:
                    raise Problem(404, "node not configured")
                self.db.drain(name, action == "drain")
                return h.send({"node": name, "draining": action == "drain"})
        raise Problem(404, "unknown administrator endpoint")

    def metrics(self):
        report = self.cluster.status()
        lines = []
        for node in report.pop("nodes"):
            label = 'node="' + node["id"] + '"'
            lines.append(f'replicastore_node_up{{{label}}} {int(node["state"] != "offline")}')
            lines.append(f'replicastore_node_free_bytes{{{label}}} {node.get("free", 0)}')
        with self.cluster.stats_lock:
            for name in ("requests_total", "request_seconds_total", "bytes_ingested_total",
                         "bytes_served_total", "integrity_failures_total", "read_fallbacks_total",
                         "repairs_total", "repair_bytes_total", "scans_total", "objects_published_total"):
                report[name] = self.cluster.stats[name]
        for name, value in report.items():
            kind = "counter" if name.endswith("_total") else "gauge"
            lines.append(f"# TYPE replicastore_{name} {kind}")
            lines.append(f"replicastore_{name} {value}")
        return ("\n".join(lines) + "\n").encode()
