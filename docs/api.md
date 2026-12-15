# HTTP and configuration reference

Requests use HTTP with a `Content-Length` for bodies. Use `Authorization: Bearer <key>`. There are separate client, administrator and internal storage keys. All credentials must be distinct, randomly generated, alphanumeric ASCII strings of at least 24 characters. The sole unauthenticated gateway endpoint is `GET /health`. It reports process liveness.

## Object API

| Method and path | Behavior |
| --- | --- |
| `POST /v1/uploads` | Send a JSON object with `name`, integer `size` and lowercase hex `sha256`. Returns 201 with `id`, `chunk_size` and `count`. |
| `PUT /v1/uploads/{id}/parts/{index}` | Raw binary body with `X-SHA256` for that part. Index starts at zero. Success includes confirmed nodes. |
| `GET /v1/uploads/{id}` | Get state and an ordered array of reserved parts. `stored=1` means the part was confirmed. |
| `POST /v1/uploads/{id}/complete` | Reconcile copies, validate full SHA-256 and publish the object. Repeatable. |
| `DELETE /v1/uploads/{id}` | Cancel an open upload. Returns 204. |
| `GET /v1/objects` | List published objects, newest first. |
| `GET /v1/objects/{id}/manifest` | Read file metadata and part locations. |
| `HEAD /v1/objects/{id}` | Read length and SHA-256 without a body. |
| `GET /v1/objects/{id}` | Download bytes. One `Range: bytes=0-99`, open-ended or suffix range is supported. |
| `DELETE /v1/objects/{id}` | Hide the object and schedule deletion. Returns 204. |

IDs are 32 lowercase hexadecimal characters. The upload ID becomes the object ID. A part has the negotiated size except for the final part. Objects may contain zero to 65,536 parts. A range response returns code 206 and `Content-Range`. Its `X-SHA256` describes the whole file.

JSON error bodies have an `error` field. Typical statuses are 400 for malformed input, 401 for a wrong key, 404 for an unpublished file, 409 for conflicting content, 416 for a bad range, 422 for a checksum error and 503 for insufficient available copies. A truncated 200 response is a failure even after a successful status line.

## Administrator API

| Method and path | Behavior |
| --- | --- |
| `GET /v1/admin/cluster` | Report node status, disk space and catalog counts. |
| `GET /v1/admin/repairs` | Return persistent jobs with attempts and reason. |
| `POST /v1/admin/scrub` | Synchronously run the repair and cleanup pass. |
| `POST /v1/admin/nodes/{node}/drain` | Disable placement on this node. A later scan moves healthy replicas. |
| `POST /v1/admin/nodes/{node}/undrain` | Restore placement eligibility. |
| `GET /metrics` | Prometheus exposition. Counters reset on gateway restart. |

## Example using Python

Run `python3 -m replicastore up` first. In another terminal, run Python in the same project directory.

```python
from pathlib import Path
from replicastore.client import Client

client = Client.configured()
oid = client.upload(Path("README.md"))
print(client.api("GET", f"/v1/objects/{oid}/manifest"))
first = client.api("GET", f"/v1/objects/{oid}", headers={"Range": "bytes=0-63"})
print(first)
print(client.download(oid, Path("downloaded.md")))
```

## Service environment

The local supervisor selects its own service configuration. The following variables configure the independent `gateway` and `node` commands. All durations are in seconds.

| Variable | Purpose and default |
| --- | --- |
| `RS_BIND`, `RS_PORT` | Bind address defaults to `127.0.0.1`. Port required. |
| `RS_DATA_DIR` | Required private, writable state directory. Each service needs its own. |
| `RS_NODE_TOKEN` | Shared between gateway and nodes. |
| `RS_NODE_ID` | A node's stable short name, for example `a`. |
| `RS_TOKEN`, `RS_ADMIN_TOKEN` | Gateway and client credentials. |
| `RS_NODES` | Gateway mapping such as `a=http://127.0.0.1:8801,b=http://127.0.0.1:8802,c=http://127.0.0.1:8803`. |
| `RS_DATABASE_URL` | Optional PostgreSQL DSN. Empty uses SQLite in the gateway directory. |
| `RS_CHUNK_BYTES` | Default 8388608. Allowed range 1024 through 8388608. |
| `RS_INTERVAL`, `RS_GRACE` | Independent gateway defaults 10 and 15. Local supervisor uses 5 and 10. |
| `RS_UPLOAD_TTL` | Open upload lifetime since last part reservation, default 86400. Zero disables expiration. |
| `RS_TIMEOUT` | Node socket timeout, default 5. |
| `RS_WORKERS` | Maximum simultaneous requests per HTTP server, default 16. |
| `RS_LOG_LEVEL` | Python logging level, default INFO. |

For local CLI use, `RS_HOME` sets the state directory for `up` and the client. The default is `.replicastore` relative to the working directory. Setting `RS_URL` overrides saved local settings and requires explicit client keys. The CLI does not send local credentials to an overridden server.
