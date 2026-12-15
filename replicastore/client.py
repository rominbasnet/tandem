"""Public client. Files are hashed and transferred incrementally."""

import hashlib
import http.client
import json
import os
import sys
import tempfile
import time
from pathlib import Path

from .common import Problem, exchange, request, sha
from .disk import sync_directory


def file_hash(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def home():
    return Path(os.getenv("RS_HOME", ".replicastore")).expanduser().resolve()


class Client:
    def __init__(self, base, token="", admin=""):
        self.base = base
        self.token, self.admin = token, admin

    @classmethod
    def configured(cls):
        saved = {}
        if "RS_URL" not in os.environ:
            try:
                saved = json.loads((home() / "client.json").read_text())
            except FileNotFoundError:
                pass
        # Never forward credentials from a local lab to an overridden origin.
        return cls(os.getenv("RS_URL", saved.get("url", "http://127.0.0.1:8800")),
                   os.getenv("RS_TOKEN", saved.get("token", "")),
                   os.getenv("RS_ADMIN_TOKEN", saved.get("admin", "")))

    def api(self, method, path, body=None, headers=None):
        admin = path.startswith("/v1/admin/") or path == "/metrics"
        key = self.admin if admin else self.token
        if not key:
            raise ValueError(f"start the local cluster or set {'RS_ADMIN_TOKEN' if admin else 'RS_TOKEN'}")
        return request(self.base, key, method, path, body, headers, timeout=600)

    def upload(self, path, oid=None, stop_after=None, quiet=False):
        size = path.stat().st_size
        digest = file_hash(path)
        if oid is None:
            obj = self.api("POST", "/v1/uploads",
                           {"name": path.name, "size": size, "sha256": digest})
            oid = obj["id"]
        else:
            obj = self.api("GET", f"/v1/uploads/{oid}")
            if obj["size"] != size or obj["sha256"] != digest:
                raise ValueError("the supplied file differs from the original upload")
        if not quiet:
            print(f"Upload ID {oid}", file=sys.stderr, flush=True)
        if obj["state"] == "ready":
            return oid
        done = {p["idx"] for p in obj.get("parts", []) if p["stored"]}
        sent = 0
        with path.open("rb") as stream:
            for index in range(obj["count"]):
                if index in done:
                    continue
                if stop_after is not None and sent >= stop_after:
                    if not quiet:
                        print("Paused. Resume with the upload ID and original file.", file=sys.stderr)
                    return oid
                stream.seek(index * obj["chunk_size"])
                data = stream.read(obj["chunk_size"])
                for retry in range(3):
                    try:
                        self.api("PUT", f"/v1/uploads/{oid}/parts/{index}",
                                 data, {"X-SHA256": sha(data)})
                        break
                    except Problem as exc:
                        if exc.status not in (502, 503, 504) or retry == 2:
                            raise
                        time.sleep(0.25 * 2 ** retry)
                sent += 1
        self.api("POST", f"/v1/uploads/{oid}/complete")
        if not quiet:
            print(f"Verified {size:,} bytes in {obj['count']} parts", file=sys.stderr)
        return oid

    def download(self, oid, destination=None):
        """Hash the stream and publish a new file without clobbering an existing one."""
        if not self.token:
            raise ValueError("start the local cluster or set RS_TOKEN")
        tmp = None
        try:
            if destination is not None:
                if destination.exists():
                    raise FileExistsError(f"destination exists: {destination}")
                tmp = tempfile.NamedTemporaryFile(dir=destination.parent,
                                                  prefix=".replica-", delete=False)
            hasher = hashlib.sha256()
            count = 0
            with exchange(self.base, self.token, "GET", f"/v1/objects/{oid}", timeout=60) as response:
                size = int(response.getheader("Content-Length"))
                while block := response.read(256 * 1024):
                    hasher.update(block)
                    count += len(block)
                    if tmp is not None:
                        tmp.write(block)
                if count != size or hasher.hexdigest() != response.getheader("X-SHA256"):
                    raise Problem(502, "download incomplete or SHA-256 mismatch")
            if tmp is not None:
                tmp.flush()
                os.fsync(tmp.fileno())
                tmp.close()
                os.link(tmp.name, destination)
                sync_directory(destination.parent)
            return hasher.hexdigest()
        except http.client.HTTPException as exc:
            raise Problem(502, f"incomplete response: {exc}") from exc
        finally:
            if tmp is not None:
                tmp.close()
                Path(tmp.name).unlink(missing_ok=True)
