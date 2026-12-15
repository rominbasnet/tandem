"""Entry point for the client, supervised lab and independent services."""

import argparse
import json
import logging
import os
import re
import signal
import sys
from pathlib import Path

from . import MAX_CHUNK, __version__
from .client import Client
from .common import NODE, OBJECT, Problem, secret, serve
from .disk import own


def service(role):
    from .catalog import Catalog
    from .cluster import Cluster, parse_nodes
    from .gateway import Gateway
    from .node import Node

    directory = Path(os.environ["RS_DATA_DIR"]).resolve()
    bind = (os.getenv("RS_BIND", "127.0.0.1"), int(os.environ["RS_PORT"]))
    node_token = secret("RS_NODE_TOKEN")
    with own(directory):
        if role == "node":
            serve(Node(os.environ["RS_NODE_ID"], directory, node_token), bind)
            return
        token, admin = secret("RS_TOKEN"), secret("RS_ADMIN_TOKEN")
        if len({node_token, token, admin}) != 3:
            raise ValueError("use distinct node, client and admin credentials")
        interval, grace = float(os.getenv("RS_INTERVAL", "10")), float(os.getenv("RS_GRACE", "15"))
        ttl, timeout = int(os.getenv("RS_UPLOAD_TTL", "86400")), float(os.getenv("RS_TIMEOUT", "5"))
        if interval < 0.1 or grace < 0 or ttl < 0 or timeout <= 0:
            raise ValueError("invalid interval, grace, TTL or timeout")
        nodes = parse_nodes(os.environ["RS_NODES"])
        db = Catalog(directory, os.getenv("RS_DATABASE_URL", ""))
        cluster = Cluster(db, nodes, node_token, interval=interval, grace=grace, ttl=ttl, timeout=timeout)
        app = Gateway(cluster, token, admin, int(os.getenv("RS_CHUNK_BYTES", str(MAX_CHUNK))))
        try:
            serve(app, bind)
        finally:
            cluster.pool.shutdown(wait=True)


def arguments():
    parser = argparse.ArgumentParser(prog="replicastore", description="Replicated storage for a private Linux lab")
    parser.add_argument("--version", action="version", version=__version__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name, help_text in [
        ("demo", "run the isolated failure and repair demonstration"),
        ("up", "start a persistent local cluster in the foreground"),
        ("upload", "upload a file and print its ID"),
        ("resume", "resume using an upload ID and the original file"),
        ("download", "verify and save to a new file"),
        ("verify", "stream and verify a file without saving"),
        ("list", "list published objects"),
        ("inspect", "print chunk placement for an object"),
        ("progress", "inspect a partial upload"),
        ("cancel", "cancel an incomplete upload"),
        ("delete", "delete a published object"),
        ("cluster", "show node health and replica counts"),
        ("repairs", "list outstanding repair work"),
        ("scrub", "run an immediate integrity and repair scan"),
        ("drain", "move replicas off a node on the next scan"),
        ("undrain", "allow placement on a node again"),
        ("metrics", "print Prometheus metrics"),
        ("gateway", "run a gateway configured via the environment"),
        ("node", "run a storage service configured via the environment"),
    ]:
        sub = commands.add_parser(name, help=help_text)
        if name == "up":
            sub.add_argument("--port", type=int, default=8800, help="first of four local ports")
        if name in {"resume", "download", "verify", "inspect", "progress", "delete", "cancel"}:
            sub.add_argument("id")
        if name in {"upload", "resume", "download"}:
            sub.add_argument("file", type=Path)
        if name in {"upload", "resume"}:
            sub.add_argument("--stop-after", type=int, help="pause after N newly sent chunks")
        if name in {"drain", "undrain"}:
            sub.add_argument("node")
    args = parser.parse_args()
    if hasattr(args, "id") and not re.fullmatch(OBJECT, args.id):
        parser.error("invalid object ID")
    if hasattr(args, "node") and not NODE.fullmatch(args.node):
        parser.error("invalid node ID")
    if getattr(args, "stop_after", None) is not None and args.stop_after < 0:
        parser.error("--stop-after must be nonnegative")
    return args


def interrupt(*_):
    raise KeyboardInterrupt


def run(args):
    cmd = args.command
    if cmd in ("node", "gateway"):
        return service(cmd)
    if cmd in ("up", "demo"):
        from . import lab
        signal.signal(signal.SIGTERM, interrupt)
        if cmd == "up":
            try:
                lab.up(args.port)
            except KeyboardInterrupt:
                print("Local cluster stopped.")
            return
        return lab.demo()
    client = Client.configured()
    oid = getattr(args, "id", None)
    if cmd in ("upload", "resume"):
        print(client.upload(args.file, oid, args.stop_after))
        return
    if cmd in ("download", "verify"):
        print(client.download(oid, getattr(args, "file", None)))
        return
    node = getattr(args, "node", "")
    method, path = {
        "list": ("GET", "/v1/objects"),
        "inspect": ("GET", f"/v1/objects/{oid}/manifest"),
        "progress": ("GET", f"/v1/uploads/{oid}"),
        "cancel": ("DELETE", f"/v1/uploads/{oid}"),
        "delete": ("DELETE", f"/v1/objects/{oid}"),
        "cluster": ("GET", "/v1/admin/cluster"),
        "repairs": ("GET", "/v1/admin/repairs"),
        "scrub": ("POST", "/v1/admin/scrub"),
        "metrics": ("GET", "/metrics"),
        "drain": ("POST", f"/v1/admin/nodes/{node}/drain"),
        "undrain": ("POST", f"/v1/admin/nodes/{node}/undrain"),
    }[cmd]
    result = client.api(method, path)
    if isinstance(result, bytes):
        print(result.decode(), end="")
    elif result is not None:
        print(json.dumps(result, indent=2))


def main():
    os.umask(0o077)
    logging.basicConfig(level=os.getenv("RS_LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(message)s")
    try:
        run(arguments())
    except KeyboardInterrupt:
        return 130
    except (Problem, ValueError, OSError, RuntimeError, KeyError, ImportError) as exc:
        prefix = f"HTTP {exc.status}" if isinstance(exc, Problem) else "error"
        print(f"{prefix}: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
