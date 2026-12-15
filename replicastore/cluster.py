"""Placement, integrity checks, repair and deletion for one active controller."""

import logging
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from . import COPIES, MAX_CHUNK
from .common import NODE, Problem, endpoint, request, sha


def parse_nodes(spec):
    nodes = {}
    for pair in spec.split(","):
        name, _, url = pair.strip().partition("=")
        if not NODE.fullmatch(name) or name in nodes:
            raise ValueError(f"invalid or repeated node name: {name}")
        endpoint(url)
        nodes[name] = url.rstrip("/")
    if len(set(nodes.values())) != len(nodes) or len(nodes) < COPIES:
        raise ValueError("configure at least two distinct storage nodes")
    return nodes


def chunk_path(part):
    return f"/chunks/{part['object_id']}/{part['idx']}/{part['sha256']}"


class Cluster:
    def __init__(self, db, nodes, token, *, interval=10, grace=15, ttl=86400, timeout=5):
        self.db = db
        self.nodes = nodes
        self.token = token
        self.interval, self.grace, self.ttl, self.timeout = interval, grace, ttl, timeout
        self.locks = [threading.RLock() for _ in range(256)]
        self.scan_lock = threading.Lock()
        self.health_lock = threading.Lock()
        self.stats_lock = threading.Lock()
        self.stats = Counter()
        self.offline_since = {}
        self.stopping = threading.Event()
        self.worker = threading.Thread(target=self._run, name="scrubber", daemon=True)
        self.pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="replicas")

    def start(self):
        self.worker.start()

    def stop(self):
        self.stopping.set()
        self.worker.join()

    def lock(self, oid):
        # Serialize mutations to one object without holding a SQL lock over HTTP.
        return self.locks[int(oid[:2], 16)]

    def increment(self, key, amount=1):
        with self.stats_lock:
            self.stats[key] += amount

    def call(self, name, method, part=None, data=None):
        path = "/health" if part is None else chunk_path(part)
        return request(self.nodes[name], self.token, method, path, data,
                       timeout=self.timeout, limit=MAX_CHUNK)

    def _probe(self, name):
        try:
            report = self.call(name, "GET")
            if report["id"] == name:
                return report
        except (Problem, KeyError, TypeError):
            pass
        return None

    def health(self):
        """Verify advertised identities so aliases cannot count as two nodes."""
        with self.health_lock:
            drains = self.db.drains()
            reports = {}
            for name, result in zip(self.nodes, self.pool.map(self._probe, self.nodes)):
                if result:
                    self.offline_since.pop(name, None)
                    state = "draining" if name in drains else "healthy"
                else:
                    self.offline_since.setdefault(name, time.monotonic())
                    state = "offline"
                reports[name] = {"id": name, **(result or {}), "state": state}
            return reports

    def status(self):
        nodes = self.health()
        live = {k for k, v in nodes.items() if v["state"] != "offline"}
        return {"nodes": list(nodes.values()), "replication_factor": COPIES,
                **self.db.summary(live)}

    def order(self, part, health):
        names = sorted(self.nodes)
        offset = (int(part["object_id"][:8], 16) + part["idx"]) % len(names)
        return [n for n in names[offset:] + names[:offset]
                if health[n]["state"] == "healthy" and health[n]["free"] >= part["size"]]

    def _put(self, node, part, data):
        try:
            self.call(node, "PUT", part, data)
            return True
        except Problem as exc:
            logging.warning("write to %s failed: %s", node, exc)
            return False

    def write(self, part, data):
        order = self.order(part, self.health())
        good = set()
        if len(order) >= COPIES:
            writes = {n: self.pool.submit(self._put, n, part, data) for n in order[:COPIES]}
            good = {n for n, result in writes.items() if result.result()}
            for name in order[COPIES:]:
                if len(good) == COPIES:
                    break
                if self._put(name, part, data):
                    good.add(name)
        if len(good) < COPIES:
            self.db.placement(part, good, "insufficient successful writes")
            raise Problem(503, "need two durable replicas; retry this part")
        self.db.placement(part, good)
        self.increment("bytes_ingested_total", len(data))
        return sorted(good)

    def read(self, part, candidates=None):
        if candidates is None:
            # Try recorded locations first. An interrupted repair can leave a
            # valid unrecorded copy, so also try other configured nodes.
            candidates = dict.fromkeys([*part.get("nodes", []), *self.nodes])
        for name in candidates:
            if name not in self.nodes:
                continue
            try:
                data = self.call(name, "GET", part)
                if len(data) == part["size"] and sha(data) == part["sha256"]:
                    return data
            except Problem as exc:
                if exc.status == 422:
                    self.increment("integrity_failures_total")
            self.increment("read_fallbacks_total")
        raise Problem(503, f"no verified copy of part {part['idx']} is available")

    def _verified(self, name, part):
        try:
            self.call(name, "HEAD", part)
            return True
        except Problem as exc:
            if exc.status == 422:
                self.increment("integrity_failures_total")
            return False

    def reconcile(self, part, health, *, finalize=False, wait=False):
        """Verify physical copies. Always copy and commit before trimming."""
        live = [n for n in self.nodes if health[n]["state"] != "offline"]
        probes = {n: self.pool.submit(self._verified, n, part) for n in live}
        good = {n for n, future in probes.items() if future.result()}
        order = self.order(part, health)
        # A full disk can still count an existing verified copy.
        order.extend(n for n in sorted(good) if n not in order and health[n]["state"] == "healthy")
        data = None
        if good and finalize:
            data = self.read(part, sorted(good))
        chosen = []
        for name in order:
            if len(chosen) == COPIES:
                break
            if name not in good and good and not wait:
                if data is None:
                    data = self.read(part, sorted(good))
                if self._put(name, part, data):
                    good.add(name)
                    self.increment("repairs_total")
                    self.increment("repair_bytes_total", len(data))
            if name in good:
                chosen.append(name)
        if len(chosen) < COPIES:
            reason = "no reachable copy" if not good else "waiting for two writable nodes"
            if wait and good:
                reason = "within failure grace period"
            self.db.placement(part, good, reason)
            if finalize:
                raise Problem(503, f"part {part['idx']}: {reason}")
            return False
        self.db.placement(part, chosen)
        if not wait:
            for extra in good - set(chosen):
                try:
                    self.call(extra, "DELETE", part)
                except Problem:
                    logging.warning("will retry trimming extra copy on %s", extra)
        return data if finalize else True

    def _garbage_collect(self, health):
        for obj in self.db.objects("open"):
            if self.ttl and time.time() - obj["updated"] > self.ttl:
                with self.lock(obj["id"]):
                    current = self.db.get(obj["id"], deleted=True)
                    if current["state"] == "open" and time.time() - current["updated"] > self.ttl:
                        self.db.set_state(obj["id"], "deleted")
        for obj in self.db.objects("deleted"):
            if self.stopping.is_set():
                break
            with self.lock(obj["id"]):
                # A disconnected node may have an unrecorded copy. Keep the
                # tombstone until every configured node acknowledges deletion.
                complete = True
                for part in self.db.parts(obj["id"]):
                    for name, report in health.items():
                        if report["state"] == "offline":
                            complete = False
                            continue
                        try:
                            self.call(name, "DELETE", part)
                        except Problem:
                            complete = False
                if complete:
                    self.db.forget(obj["id"])

    def scan(self, force=False):
        with self.scan_lock:
            health = self.health()
            with self.health_lock:
                wait = not force and any(
                    time.monotonic() - started < self.grace
                    for started in self.offline_since.values())
            pending = checked = 0
            self._garbage_collect(health)
            for part in self.db.work():
                if self.stopping.is_set():
                    break
                with self.lock(part["object_id"]):
                    obj = self.db.get(part["object_id"], deleted=True)
                    if obj["state"] == "deleted":
                        continue
                    checked += 1
                    try:
                        if not self.reconcile(part, health, wait=wait):
                            pending += 1
                    except Problem as exc:
                        pending += 1
                        logging.warning("deferred repair: %s", exc)
            self.increment("scans_total")
            return {"checked": checked, "pending": pending}

    def _run(self):
        while not self.stopping.wait(self.interval):
            try:
                self.scan()
            except Exception:
                logging.exception("integrity scan failed; will retry")
