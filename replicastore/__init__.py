"""ReplicaStore — a small replicated object store for a private Linux lab."""

__version__ = "1.0.0"
MAX_CHUNK = 8 * 1024 * 1024
MAX_PARTS = 65_536
COPIES = 2
