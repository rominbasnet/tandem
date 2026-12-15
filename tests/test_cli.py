"""Test the public module entry point and the persistent local supervisor."""

import json
import os
import secrets
import socket
import subprocess
import sys
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path

from replicastore.lab import until


def unused_port_block():
    for _ in range(50):
        base = 20000 + secrets.randbelow(35000)
        with ExitStack() as stack:
            try:
                for port in range(base, base + 4):
                    listener = stack.enter_context(socket.socket())
                    listener.bind(("127.0.0.1", port))
                return base
            except OSError:
                continue
    raise RuntimeError("no available block of four local ports")


class TestCommandLine(unittest.TestCase):
    def test_persistent_cluster_and_commands(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            state = root / "state"
            env = {k: v for k, v in os.environ.items() if not k.startswith("RS_")}
            env["RS_HOME"] = str(state)
            cmd = [sys.executable, "-m", "replicastore"]
            source = root / "original.bin"
            source.write_bytes(os.urandom(32400))

            def cli(*args):
                return subprocess.check_output(cmd + list(args), env=env, text=True,
                                               stderr=subprocess.PIPE, timeout=30).strip()

            for cycle in range(2):
                previous = (state / "client.json").read_text() if cycle else ""
                proc = subprocess.Popen([*cmd, "up", "--port", str(unused_port_block())],
                                        env=env, stdout=subprocess.DEVNULL)
                try:
                    def ready():
                        if proc.poll() is not None:
                            raise RuntimeError("supervisor exited")
                        config = state / "client.json"
                        return config.exists() and config.read_text() != previous
                    until(ready, "CLI credentials")
                    self.assertEqual(len(json.loads(cli("cluster"))["nodes"]), 3)
                    if cycle == 0:
                        oid = cli("upload", str(source), "--stop-after", "0")
                        self.assertEqual(json.loads(cli("progress", oid))["state"], "open")
                        self.assertEqual(cli("resume", oid, str(source)), oid)
                    else:
                        self.assertEqual(json.loads(cli("list"))[0]["id"], oid)
                        output = root / "download.bin"
                        self.assertEqual(cli("download", oid, str(output)), cli("verify", oid))
                        self.assertEqual(output.read_bytes(), source.read_bytes())
                        cli("delete", oid)
                        cli("scrub")
                        self.assertEqual(json.loads(cli("list")), [])
                finally:
                    proc.terminate()
                    proc.wait(timeout=30)
                self.assertEqual(proc.returncode, 0)
