"""Storage nodes know only immutable part keys and their local disk."""

import errno
import re
import shutil
import threading

from . import MAX_CHUNK, MAX_PARTS
from .common import NODE, OBJECT, Problem, sha
from .disk import atomic_write, sync_directory

KEY = re.compile(rf"/chunks/({OBJECT})/([0-9]{{1,5}})/([0-9a-f]{{64}})")


class Node:
    def __init__(self, name, directory, token):
        if not NODE.fullmatch(name):
            raise ValueError("invalid node ID")
        self.name = name
        self.root = directory / "chunks"
        self.root.mkdir(mode=0o700, exist_ok=True)
        sync_directory(directory)
        self.token = token
        self.locks = [threading.Lock() for _ in range(64)]

    def start(self):
        # The service holds an exclusive filesystem lock before startup.
        for path in self.root.glob(".incoming-*"):
            path.unlink(missing_ok=True)

    def stop(self):
        pass

    def handle(self, h):
        h.require(self.token)
        if h.path == "/health" and h.command == "GET":
            disk = shutil.disk_usage(self.root)
            return h.send({"id": self.name, "free": disk.free, "total": disk.total})
        match = KEY.fullmatch(h.path)
        if not match or int(match[2]) >= MAX_PARTS:
            raise Problem(404, "unknown chunk path")
        oid, part, digest = match.groups()
        path = self.root / f"{oid}.{int(part)}.{digest}"
        lock = self.locks[int(digest[:2], 16) % len(self.locks)]
        try:
            if h.command == "PUT":
                data = h.body(MAX_CHUNK)
                if not data or sha(data) != digest:
                    raise Problem(422, "checksum mismatch")
                with lock:
                    atomic_write(path, data)
                return h.send(None)
            if h.command == "DELETE":
                with lock:
                    path.unlink(missing_ok=True)
                    sync_directory(self.root)
                return h.send(None)
            if h.command in ("HEAD", "GET"):
                # HEAD is an integrity probe, not just a file existence check.
                with lock, path.open("rb") as stream:
                    data = stream.read(MAX_CHUNK + 1)
                if len(data) > MAX_CHUNK or sha(data) != digest:
                    raise Problem(422, "replica failed integrity check")
                h.start(200, len(data), headers={"X-SHA256": digest})
                if h.command == "GET":
                    h.wfile.write(data)
                return
            raise Problem(405, "unsupported method")
        except FileNotFoundError as exc:
            raise Problem(404, "missing replica") from exc
        except OSError as exc:
            if exc.errno in (errno.ENOSPC, errno.EDQUOT):
                raise Problem(507, "storage full") from exc
            raise
