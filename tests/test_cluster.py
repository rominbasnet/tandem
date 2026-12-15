"""Black-box tests against three real storage daemons and a gateway."""

import concurrent.futures
import os
import tempfile
import unittest
from pathlib import Path

from replicastore.common import Problem, exchange, request, sha
from replicastore.lab import Lab


class TestCluster(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.root = Path(tmp.name)
        cls.lab = Lab(cls.root, chunk=4096, interval=3600, grace=0,
                      dsn=os.getenv("RS_TEST_DATABASE_URL", ""))
        cls.lab.__enter__()
        cls.addClassCleanup(cls.lab.close)
        cls.client = cls.lab.client

    def setUp(self):
        self.api = self.client.api
        self.ids = []

    def tearDown(self):
        for node in "abc":
            if node not in self.lab.procs:
                self.lab.start(node)
            self.api("POST", f"/v1/admin/nodes/{node}/undrain")
        for oid in self.ids:
            try:
                status = self.progress(oid)
                group = "uploads" if status["state"] == "open" else "objects"
                self.api("DELETE", f"/v1/{group}/{oid}")
            except Problem as ex:
                if ex.status != 404:
                    raise
        self.scrub()

    def expect(self, status, func, *args, **kwargs):
        with self.assertRaises(Problem) as result:
            func(*args, **kwargs)
        self.assertEqual(result.exception.status, status, str(result.exception))

    def scrub(self):
        return self.api("POST", "/v1/admin/scrub")

    def progress(self, oid):
        return self.api("GET", f"/v1/uploads/{oid}")

    def begin(self, data):
        result = self.api("POST", "/v1/uploads",
                          {"size": len(data), "name": "sample", "sha256": sha(data)})
        self.ids.append(result["id"])
        return result["id"]

    def put(self, oid, idx, data):
        return self.api("PUT", f"/v1/uploads/{oid}/parts/{idx}", data, {"X-SHA256": sha(data)})

    def finish(self, oid):
        return self.api("POST", f"/v1/uploads/{oid}/complete")

    def upload(self, data, **kwargs):
        path = self.root / "fixture.bin"
        path.write_bytes(data)
        oid = self.client.upload(path, quiet=True, **kwargs)
        self.ids.append(oid)
        return oid

    def replica_paths(self, oid, idx=0):
        part = self.progress(oid)["parts"][idx]
        return [self.root / n / "chunks" / f"{oid}.{idx}.{part['sha256']}" for n in part["nodes"]]

    def test_access_control_and_invalid_name(self):
        for path in ("/v1/objects", "/metrics", "/v1/admin/cluster"):
            self.expect(401, request, self.client.base, "invalid", "GET", path)
        self.expect(401, request, self.client.base, self.client.token, "GET", "/metrics")
        self.expect(401, request, self.lab.url("a"), self.client.token, "GET", "/health")
        for name in ("../escape", "", "a\\b", "a\x00b", 123):
            self.expect(400, self.api, "POST", "/v1/uploads",
                        {"name": name, "size": 1, "sha256": sha(b"a")})
        self.assertIn(b"replicastore_node_up", self.api("GET", "/metrics"))

    def test_concurrent_retries_and_immutable_parts(self):
        data = b"x" * 250
        oid = self.begin(data)
        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
            outcomes = list(pool.map(lambda _: self.put(oid, 0, data), range(5)))
        self.assertEqual(len({tuple(result["nodes"]) for result in outcomes}), 1)
        self.expect(409, self.put, oid, 0, b"z" * len(data))
        self.assertEqual(len(self.progress(oid)["parts"]), 1)
        self.assertEqual(self.finish(oid), self.finish(oid))
        self.assertEqual(self.client.download(oid), sha(data))
        self.expect(409, self.put, oid, 0, data)

    def test_out_of_order_and_validation(self):
        data = os.urandom(4103)
        oid = self.begin(data)
        self.expect(404, self.api, "GET", f"/v1/objects/{oid}")
        self.expect(400, self.put, oid, 2, b"x")
        self.expect(400, self.put, oid, 0, b"short")
        self.expect(422, self.api, "PUT", f"/v1/uploads/{oid}/parts/1",
                    data[4096:], {"X-SHA256": sha(b"wrong")})
        self.put(oid, 1, data[4096:])
        self.expect(409, self.finish, oid)
        self.put(oid, 0, data[:4096])
        self.finish(oid)
        self.assertEqual(self.client.download(oid), sha(data))

    def test_wrong_whole_hash_never_published(self):
        oid = self.begin(b"data")
        self.put(oid, 0, b"xxxx")
        self.expect(422, self.finish, oid)
        self.expect(404, self.api, "GET", f"/v1/objects/{oid}")

    def test_zero_bytes_and_existing_destination(self):
        oid = self.upload(b"")
        self.assertEqual(self.client.download(oid), sha(b""))
        path = self.root / "existing"
        path.write_bytes(b"keep me")
        with self.assertRaises(FileExistsError):
            self.client.download(oid, path)
        self.assertEqual(path.read_bytes(), b"keep me")
        self.expect(416, self.api, "GET", f"/v1/objects/{oid}", headers={"Range": "bytes=0-"})

    def test_resume_after_gateway_crash(self):
        data = os.urandom(10029)
        oid = self.upload(data, stop_after=1)
        self.lab.stop("gateway", crash=True)
        self.lab.start("gateway")
        progress = self.progress(oid)
        self.assertEqual([p["idx"] for p in progress["parts"]], [0])
        path = self.root / "fixture.bin"
        path.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
        with self.assertRaises(ValueError):
            self.client.upload(path, oid, quiet=True)
        path.write_bytes(data)
        self.client.upload(path, oid, quiet=True)
        self.assertEqual(self.client.download(oid), sha(data))

    def test_head_and_range_across_two_boundaries(self):
        data = os.urandom(9750)
        oid = self.upload(data)
        path = f"/v1/objects/{oid}"
        with exchange(self.client.base, self.client.token, "HEAD", path) as response:
            self.assertEqual(response.getheader("X-SHA256"), sha(data))
            self.assertEqual(response.getheader("Content-Length"), str(len(data)))
        with exchange(self.client.base, self.client.token, "GET", path,
                      headers={"Range": "bytes=4050-9000"}) as response:
            self.assertEqual(response.status, 206)
            self.assertEqual(response.getheader("Content-Range"), "bytes 4050-9000/9750")
            self.assertEqual(response.read(), data[4050:9001])
        self.expect(416, self.api, "GET", path, headers={"Range": "bytes=30000-"})

    def test_one_node_down_and_rejoined(self):
        data = os.urandom(15555)
        oid = self.upload(data)
        self.lab.stop("a", crash=True)
        self.assertEqual(self.client.download(oid), sha(data))
        self.assertEqual(self.scrub()["pending"], 0)
        for part in self.progress(oid)["parts"]:
            self.assertEqual(part["nodes"], ["b", "c"])
        self.lab.start("a")
        self.scrub()
        self.assertTrue(any("a" in p["nodes"] for p in self.progress(oid)["parts"]))
        self.assertEqual(sum(len(list((self.root / n / "chunks").glob(oid + ".*")))
                             for n in "abc"), 8)

    def test_refuses_single_copy_and_persists_retry_queue(self):
        oid = self.begin(b"test")
        self.lab.stop("b", crash=True)
        self.lab.stop("c", crash=True)
        self.expect(503, self.put, oid, 0, b"test")
        self.expect(409, self.finish, oid)
        self.lab.stop("gateway", crash=True)
        self.lab.start("gateway")
        jobs = self.api("GET", "/v1/admin/repairs")
        self.assertIn(oid, [job["object_id"] for job in jobs])
        self.lab.start("b")
        self.put(oid, 0, b"test")
        self.finish(oid)
        self.assertEqual(self.client.download(oid), sha(b"test"))

    def test_corruption_and_repair(self):
        data = os.urandom(2900)
        oid = self.upload(data)
        broken, good = self.replica_paths(oid)
        broken.write_bytes(b"corrupt")
        self.assertEqual(self.client.download(oid), sha(data))
        self.scrub()
        self.assertEqual(broken.read_bytes(), data)
        self.assertEqual(good.read_bytes(), data)

    def test_truncated_download_is_not_published(self):
        data = os.urandom(8192)
        oid = self.upload(data)
        for path in self.replica_paths(oid, 1):
            path.write_bytes(b"bad")
        dest = self.root / "broken-result"
        self.expect(502, self.client.download, oid, dest)
        self.assertFalse(dest.exists())
        self.assertFalse(list(self.root.glob(".replica-*")))
        self.assertGreater(self.scrub()["pending"], 0)

    def test_drain_and_tombstone_survive_outage(self):
        oid = self.upload(os.urandom(9000))
        self.api("POST", "/v1/admin/nodes/b/drain")
        self.scrub()
        for part in self.progress(oid)["parts"]:
            self.assertEqual(part["nodes"], ["a", "c"])
        self.lab.stop("c")
        self.api("DELETE", f"/v1/objects/{oid}")
        self.scrub()
        self.expect(404, self.client.download, oid)
        self.assertTrue(list((self.root / "c" / "chunks").glob(oid + ".*")))
        self.lab.start("c")
        self.scrub()
        self.assertFalse(list((self.root / "c" / "chunks").glob(oid + ".*")))
