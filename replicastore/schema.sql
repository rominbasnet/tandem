CREATE TABLE IF NOT EXISTS objects (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    size BIGINT NOT NULL CHECK (size >= 0),
    sha256 TEXT NOT NULL,
    chunk_size INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('open','ready','deleted')),
    created DOUBLE PRECISION NOT NULL,
    updated DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS parts (
    object_id TEXT NOT NULL REFERENCES objects(id) ON DELETE CASCADE,
    idx INTEGER NOT NULL CHECK (idx >= 0),
    size INTEGER NOT NULL CHECK (size > 0),
    sha256 TEXT NOT NULL,
    stored INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (object_id, idx)
);

CREATE TABLE IF NOT EXISTS replicas (
    object_id TEXT NOT NULL,
    idx INTEGER NOT NULL,
    node TEXT NOT NULL,
    PRIMARY KEY (object_id, idx, node),
    FOREIGN KEY (object_id, idx) REFERENCES parts(object_id, idx) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS repair_jobs (
    object_id TEXT NOT NULL,
    idx INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    reason TEXT NOT NULL,
    updated DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (object_id, idx),
    FOREIGN KEY (object_id, idx) REFERENCES parts(object_id, idx) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS drains (node TEXT PRIMARY KEY);
CREATE INDEX IF NOT EXISTS objects_state ON objects(state, created);
CREATE INDEX IF NOT EXISTS replicas_by_node ON replicas(node);
