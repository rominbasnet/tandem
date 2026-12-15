import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from replicastore.cluster import parse_nodes
from replicastore.common import Problem
from replicastore.disk import atomic_write, own
from replicastore.gateway import byte_range
from replicastore.node import Node


class TestCore(unittest.TestCase):
    def test_ranges(self):
        for value, expected in [(None, (0, 10)), ("bytes=-4", (6, 10)), ("bytes=4-", (4, 10)),
                                ("bytes=4-6", (4, 7)), ("bytes=0-999", (0, 10))]:
            self.assertEqual(byte_range(value, 10), expected)
        for value in ("bytes=0-1,4-7", "bytes=-0", "bytes=2-1", "bytes=11-", "bytes=-", "bad"):
            with self.assertRaises(Problem) as ex:
                byte_range(value, 10)
            self.assertEqual(ex.exception.status, 416)

    def test_node_configuration(self):
        for spec in ("a=http://x", "a=http://x,a=http://y", "a=http://x,b=http://x/",
                     "bad/name=http://x,b=http://y", "a=file:///tmp/foo,b=http://y"):
            with self.assertRaises(ValueError):
                parse_nodes(spec)

    def test_failed_rename_does_not_replace_data(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "chunk"
            atomic_write(path, b"before")
            with patch("replicastore.disk.os.replace", side_effect=OSError("disk failure")):
                with self.assertRaises(OSError):
                    atomic_write(path, b"after")
            self.assertEqual(path.read_bytes(), b"before")
            self.assertEqual(list(path.parent.glob(".incoming-*")), [])

    def test_exclusive_directory_and_crash_debris(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            with own(directory):
                with self.assertRaises(ValueError), own(directory):
                    self.fail("double owner")
                node = Node("a", directory, "token")
                (node.root / ".incoming-old").write_bytes(b"partial")
                (node.root / "good").write_bytes(b"existing")
                node.start()
                self.assertEqual(os.listdir(node.root), ["good"])
