"""Optional Uvicorn test with the real storage daemons and a loopback client."""

import importlib.util
import os
import socket
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from replicastore.common import Problem, request
from replicastore.lab import Lab, until


@unittest.skipUnless(importlib.util.find_spec("fastapi") and importlib.util.find_spec("uvicorn"),
                     "optional FastAPI and Uvicorn packages not installed")
class TestNotes(unittest.TestCase):
    def test_roundtrip(self):
        import uvicorn
        from examples.notes import app

        with tempfile.TemporaryDirectory() as root, Lab(Path(root)) as lab, socket.socket() as sock:
            with patch.dict(os.environ, RS_URL=lab.client.base, RS_TOKEN=lab.client.token):
                sock.bind(("127.0.0.1", 0))
                url = f"http://127.0.0.1:{sock.getsockname()[1]}"
                config = uvicorn.Config(app, log_level="error", loop="asyncio", http="h11", ws="none")
                server = uvicorn.Server(config)
                thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
                thread.start()
                try:
                    until(lambda: server.started, "Uvicorn")
                    data = {"text": "Hello from Linux 🐧"}
                    oid = request(url, "", "POST", "/notes", data)["id"]
                    self.assertEqual(request(url, "", "GET", f"/notes/{oid}"), data)
                    for key, code in (("bad-id", 422), ("f" * 32, 404)):
                        with self.assertRaises(Problem) as ex:
                            request(url, "", "GET", f"/notes/{key}")
                        self.assertEqual(ex.exception.status, code)
                finally:
                    server.should_exit = True
                    thread.join(timeout=10)
                self.assertFalse(thread.is_alive())
