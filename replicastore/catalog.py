"""SQL metadata for a single gateway. No network I/O inside write transactions."""

import contextlib
import sqlite3
import time
from pathlib import Path

from . import COPIES
from .common import Problem


class Session:
    def __init__(self, conn, postgres):
        self.conn = conn
        self.postgres = postgres

    def execute(self, sql, args=()):
        # All SQL is static and uses question marks exclusively for parameters.
        return self.conn.execute(sql.replace("?", "%s") if self.postgres else sql, args)

    def one(self, sql, args=()):
        row = self.execute(sql, args).fetchone()
        return dict(row) if row is not None else None

    def all(self, sql, args=()):
        return [dict(row) for row in self.execute(sql, args)]


class Catalog:
    def __init__(self, directory, dsn=""):
        self.path = directory / "catalog.sqlite3"
        self.dsn = dsn
        if dsn:
            import psycopg
            from psycopg.rows import dict_row
            self.connect = lambda: psycopg.connect(dsn, row_factory=dict_row, connect_timeout=5)
        else:
            self.connect = lambda: sqlite3.connect(self.path, timeout=10)
        with self.session() as db:
            if not dsn:
                db.execute("PRAGMA journal_mode=WAL")
            sql = Path(__file__).with_name("schema.sql").read_text()
            for statement in sql.split(";"):
                if statement.strip():
                    db.execute(statement)

    @contextlib.contextmanager
    def session(self):
        conn = self.connect()
        try:
            if not self.dsn:
                conn.row_factory = sqlite3.Row
                conn.execute("PRAGMA foreign_keys=ON")
                conn.execute("PRAGMA synchronous=FULL")
            with conn:
                yield Session(conn, bool(self.dsn))
        finally:
            conn.close()

    def create(self, oid, name, size, digest, chunk_size):
        now = time.time()
        with self.session() as db:
            db.execute("""INSERT INTO objects
                (id,name,size,sha256,chunk_size,state,created,updated)
                VALUES (?,?,?,?,?,'open',?,?)""",
                       (oid, name, size, digest, chunk_size, now, now))
        return self.get(oid)

    def get(self, oid, *, deleted=False):
        with self.session() as db:
            obj = db.one("SELECT * FROM objects WHERE id=?", (oid,))
        if not obj or (obj["state"] == "deleted" and not deleted):
            raise Problem(404, "object not found")
        obj["count"] = (obj["size"] + obj["chunk_size"] - 1) // obj["chunk_size"]
        return obj

    def objects(self, state="ready"):
        with self.session() as db:
            return db.all("SELECT * FROM objects WHERE state=? ORDER BY created DESC", (state,))

    def manifest(self, oid):
        obj = self.get(oid)
        with self.session() as db:
            parts = db.all("SELECT * FROM parts WHERE object_id=? ORDER BY idx", (oid,))
            nodes = db.all("SELECT * FROM replicas WHERE object_id=? ORDER BY node", (oid,))
        by_index = {}
        for replica in nodes:
            by_index.setdefault(replica["idx"], []).append(replica["node"])
        for part in parts:
            part["nodes"] = by_index.get(part["idx"], [])
        return {**obj, "parts": parts}

    def reserve(self, oid, idx, size, digest):
        # Record intent before disk writes so failed uploads remain collectable.
        with self.session() as db:
            params = (oid, idx)
            db.execute("""INSERT INTO parts(object_id,idx,size,sha256) VALUES (?,?,?,?)
                          ON CONFLICT(object_id,idx) DO NOTHING""", (*params, size, digest))
            part = db.one("SELECT * FROM parts WHERE object_id=? AND idx=?", params)
            if part["sha256"] != digest or part["size"] != size:
                raise Problem(409, "this part already has different contents")
            db.execute("UPDATE objects SET updated=? WHERE id=?", (time.time(), oid))
            return part

    def placement(self, part, nodes, error=None):
        """Atomically publish confirmed locations and update the retry queue."""
        key = (part["object_id"], part["idx"])
        with self.session() as db:
            if not error and part["stored"]:
                current = db.all("SELECT node FROM replicas WHERE object_id=? AND idx=?", key)
                queued = db.one("SELECT idx FROM repair_jobs WHERE object_id=? AND idx=?", key)
                if {row["node"] for row in current} == set(nodes) and not queued:
                    return  # A clean scan should not generate a database write.
            db.execute("DELETE FROM replicas WHERE object_id=? AND idx=?", key)
            for name in sorted(nodes):
                db.execute("INSERT INTO replicas(object_id,idx,node) VALUES (?,?,?)", (*key, name))
            if error is None:
                db.execute("UPDATE parts SET stored=1 WHERE object_id=? AND idx=?", key)
                db.execute("DELETE FROM repair_jobs WHERE object_id=? AND idx=?", key)
            else:
                db.execute("""INSERT INTO repair_jobs(object_id,idx,reason,updated,attempts)
                    VALUES (?,?,?,?,1) ON CONFLICT(object_id,idx) DO UPDATE SET
                    reason=excluded.reason,updated=excluded.updated,attempts=repair_jobs.attempts+1""",
                           (*key, error, time.time()))

    def set_state(self, oid, state):
        with self.session() as db:
            db.execute("UPDATE objects SET state=?,updated=? WHERE id=?", (state, time.time(), oid))
            if state == "deleted":
                db.execute("DELETE FROM repair_jobs WHERE object_id=?", (oid,))

    def forget(self, oid):
        with self.session() as db:
            db.execute("DELETE FROM objects WHERE id=? AND state='deleted'", (oid,))

    def work(self):
        # Outstanding repair jobs precede the regular integrity sweep.
        with self.session() as db:
            return db.all("""SELECT p.* FROM parts p
                JOIN objects o ON o.id=p.object_id
                LEFT JOIN repair_jobs j ON j.object_id=p.object_id AND j.idx=p.idx
                WHERE o.state!='deleted' AND (p.stored=1 OR j.idx IS NOT NULL)
                ORDER BY CASE WHEN j.idx IS NULL THEN 1 ELSE 0 END, p.object_id, p.idx""")

    def parts(self, oid):
        with self.session() as db:
            return db.all("SELECT * FROM parts WHERE object_id=? ORDER BY idx", (oid,))

    def jobs(self):
        with self.session() as db:
            return db.all("SELECT * FROM repair_jobs ORDER BY updated")

    def drains(self):
        with self.session() as db:
            return {r["node"] for r in db.all("SELECT node FROM drains")}

    def drain(self, name, enabled):
        with self.session() as db:
            if enabled:
                db.execute("INSERT INTO drains(node) VALUES (?) ON CONFLICT DO NOTHING", (name,))
            else:
                db.execute("DELETE FROM drains WHERE node=?", (name,))

    def summary(self, healthy):
        with self.session() as db:
            counts = db.one("""SELECT COUNT(*) AS objects, COALESCE(SUM(size),0) AS bytes
                               FROM objects WHERE state='ready'""")
            counts["bytes"] = int(counts["bytes"])  # PostgreSQL SUM(bigint) is numeric
            rows = db.all("""SELECT p.object_id,p.idx,r.node FROM parts p
                JOIN objects o ON p.object_id=o.id
                LEFT JOIN replicas r ON p.object_id=r.object_id AND p.idx=r.idx
                WHERE o.state='ready'""")
            queued = db.one("SELECT COUNT(*) AS n FROM repair_jobs")["n"]
        copies = {}
        for row in rows:
            key = row["object_id"], row["idx"]
            copies[key] = copies.get(key, 0) + int(row["node"] in healthy)
        return {**counts, "chunks": len(copies), "available_replicas": sum(copies.values()),
                "under_replicated": sum(n < COPIES for n in copies.values()), "repair_jobs": queued}
