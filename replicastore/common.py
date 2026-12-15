"""Bounded HTTP transport shared by the client, gateway and storage nodes."""

from __future__ import annotations

import contextlib
import hashlib
import hmac
import http.client
import json
import logging
import os
import re
import signal
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from . import __version__

DIGEST = re.compile(r"[a-f0-9]{64}")
OBJECT = r"[a-f0-9]{32}"
NODE = re.compile(r"[a-zA-Z0-9_-]{1,32}")


class Problem(Exception):
    """An expected HTTP failure. Only safe, public messages belong here."""

    def __init__(self, status, message, headers=None):
        super().__init__(message)
        self.status = status
        self.headers = headers or {}


def sha(data):
    return hashlib.sha256(data).hexdigest()


def secret(name):
    value = os.getenv(name, "")
    if len(value) < 24 or not value.isascii() or not value.isalnum():
        raise ValueError(f"{name} must be at least 24 ASCII letters or digits")
    return value


def endpoint(url):
    parsed = urlsplit(url)
    if (parsed.scheme not in ("http", "https") or not parsed.hostname
            or parsed.path not in ("", "/") or parsed.username is not None
            or parsed.query or parsed.fragment):
        raise ValueError("expected an http(s) origin with no path or credentials")
    return parsed


@contextlib.contextmanager
def exchange(base, token, method, path, data=None, headers=None, timeout=30):
    """One bounded-lifetime connection. Never follow redirects with credentials."""
    dest = endpoint(base)
    transport = (http.client.HTTPSConnection if dest.scheme == "https"
                 else http.client.HTTPConnection)
    conn = transport(dest.hostname, dest.port, timeout=timeout)
    extra = {"Authorization": f"Bearer {token}", "Connection": "close"}
    if isinstance(data, dict):
        data = json.dumps(data).encode()
        extra["Content-Type"] = "application/json"
    elif data is not None:
        extra["Content-Type"] = "application/octet-stream"
    extra.update(headers or {})
    try:
        try:
            conn.request(method, path, body=data, headers=extra)
            response = conn.getresponse()
            if response.status >= 300:
                raw = response.read(4096)
                try:
                    detail = json.loads(raw)["error"]
                except (ValueError, KeyError, TypeError):
                    detail = response.reason
                raise Problem(response.status, detail)
        except (OSError, http.client.HTTPException) as exc:
            raise Problem(503, f"cannot reach {dest.netloc}: {exc}") from exc
        yield response
    finally:
        conn.close()


def request(*args, limit=32 << 20, **kwargs):
    try:
        with exchange(*args, **kwargs) as response:
            if response.status == 204:
                return None
            data = response.read(limit + 1)
            if len(data) > limit:
                raise Problem(502, "response exceeds limit")
            if response.getheader("Content-Type") == "application/json" and data:
                return json.loads(data)
            return data
    except (OSError, http.client.HTTPException, ValueError) as exc:
        raise Problem(502, f"invalid upstream response: {exc}") from exc


class Handler(BaseHTTPRequestHandler):
    server_version = f"ReplicaStore/{__version__}"
    sys_version = ""
    protocol_version = "HTTP/1.0"

    def setup(self):
        super().setup()
        self.connection.settimeout(30)
        self.started = False

    @property
    def app(self):
        return self.server.app

    def log_message(self, fmt, *args):
        # Keep health probes out of the service logs.
        if self.path not in ("/health", "/metrics") and self.command != "HEAD":
            logging.debug("%s %s", self.client_address[0], fmt % args)

    def authorized(self, token):
        given = self.headers.get("Authorization", "").encode("latin-1")
        return hmac.compare_digest(given, f"Bearer {token}".encode())

    def require(self, token):
        if not self.authorized(token):
            raise Problem(401, "a valid bearer token is required",
                          {"WWW-Authenticate": "Bearer"})

    def body(self, maximum, expected=None):
        values = self.headers.get_all("Content-Length", [])
        if len(values) != 1 or not re.fullmatch(r"[0-9]{1,12}", values[0]):
            raise Problem(411, "provide a single Content-Length")
        length = int(values[0])
        if length > maximum:
            raise Problem(413, "body too large")
        if expected is not None and length != expected:
            raise Problem(400, f"expected {expected} bytes")
        data = self.rfile.read(length)
        if len(data) != length:
            raise Problem(400, "incomplete request body")
        return data

    def read_json(self):
        try:
            value = json.loads(self.body(16384))
            if isinstance(value, dict):
                return value
        except (ValueError, RecursionError):
            pass
        raise Problem(400, "expected a JSON object")

    def start(self, status, length, kind="application/octet-stream", headers=None):
        self.started = True
        self.send_response(status)
        self.send_header("Connection", "close")
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(length))
        self.send_header("X-Content-Type-Options", "nosniff")
        for key, value in (headers or {}).items():
            self.send_header(key, str(value))
        self.end_headers()

    def send(self, value=None, status=200, headers=None):
        if value is None:
            self.start(204, 0)
            return
        data = json.dumps(value, separators=(",", ":")).encode()
        self.start(status, len(data), "application/json", headers)
        if self.command != "HEAD":
            self.wfile.write(data)

    def dispatch(self):
        self.close_connection = True
        begin = time.monotonic()
        try:
            if self.headers.get("Transfer-Encoding"):
                raise Problem(400, "chunked transfer encoding is unsupported")
            self.app.handle(self)
        except Problem as exc:
            if not self.started:
                self.send({"error": str(exc)}, exc.status, exc.headers)
            else:
                # A truncated download is detectable through Content-Length and SHA-256.
                logging.warning("stream interrupted: %s", exc)
        except (ConnectionError, TimeoutError):
            logging.info("peer disconnected or timed out")
        except Exception:
            logging.exception("request failed")
            if not self.started:
                self.send({"error": "internal error"}, 500)
        finally:
            if hasattr(self.app, "observe"):
                self.app.observe(time.monotonic() - begin)

    do_GET = do_PUT = do_POST = do_DELETE = do_HEAD = dispatch


class Server(ThreadingHTTPServer):
    """Cap active requests, including blocking disk and socket I/O."""
    daemon_threads = False
    request_queue_size = 64

    def __init__(self, address, app):
        workers = int(os.getenv("RS_WORKERS", "16"))
        if workers < 1:
            raise ValueError("RS_WORKERS must be positive")
        self.slots = threading.BoundedSemaphore(workers)
        self.app = app
        super().__init__(address, Handler)

    def process_request(self, sock, address):
        if not self.slots.acquire(blocking=False):
            with contextlib.suppress(OSError):
                sock.settimeout(1)
                sock.sendall(b"HTTP/1.0 503 Busy\r\nContent-Length: 0\r\n\r\n")
            self.shutdown_request(sock)
            return
        try:
            super().process_request(sock, address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, address):
        try:
            super().process_request_thread(request, address)
        finally:
            self.slots.release()

    def handle_error(self, request, client_address):
        logging.debug("connection ended", exc_info=True)


def serve(app, address):
    stop = threading.Event()
    with Server(address, app) as httpd:
        httpd.timeout = 0.3
        for signum in (signal.SIGTERM, signal.SIGINT):
            signal.signal(signum, lambda *_: stop.set())
        logging.info("%s listening on %s:%d", type(app).__name__, *httpd.server_address)
        app.start()
        try:
            while not stop.is_set():
                httpd.handle_request()
        finally:
            app.stop()
