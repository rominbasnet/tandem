# Storage design and failure policy

## Responsibility and scope

One gateway process owns publication and repair. It uses a persistent catalog and a repair thread. Nodes are independent Python HTTP services. Each owns one directory and accepts only internal requests with a separate node credential. The node URLs and IDs are fixed for the life of a deployment. Never point multiple gateways at the same catalog.

The implementation favors a readable failure model over scale. A bounded threaded HTTP server handles requests, with a second thread pool for parallel node probes and initial writes. A striped lock keyed by the object ID serializes mutations. SQL transactions are short and contain no node calls. A process lock prevents two services using the same local directory.

## Write and publish

1. The client hashes the source and submits the size, base name and SHA-256. The catalog allocates an immutable random ID in the `open` state.
2. Part indexes start at zero. The gateway checks boundaries, length and the part hash. It reserves a row before writing, so even an interrupted write has a key that can be cleaned up. A retry of the same bytes uses the same ID. Conflicting bytes produce HTTP 409.
3. For each index rotate the sorted node list by `(first 32 bits of object ID + index) mod node count`. Probe identities, skip draining or unavailable nodes and check available capacity. Send to the first two eligible nodes concurrently. A failed write can be retried on another eligible node.
4. Nodes derive the path from the object ID, index and digest. Client filenames never become storage paths. Each node verifies the bytes, writes a temporary file in the chunk directory, flushes it, calls `fsync`, atomically replaces the final path and syncs the directory. Temporary files left by a crash are removed on startup. Acknowledgment depends on the underlying filesystem and device honoring sync requests.
5. The gateway records the confirmed locations. A part with fewer than two acknowledgments cannot complete the upload. A crash between remote writes and the metadata commit can leave a valid copy outside the catalog. Retrying the same part safely rewrites the same key.
6. Finalization checks the full expected index set, physically probes replicas, repairs shortfalls when possible, and hashes one ordered verified copy of each part. Only a matching complete digest allows the catalog to move the object to `ready`. The publication operation is repeatable. This extra pass adds I/O and latency in exchange for independently checking the client-supplied digest.

## Reading

The gateway reads one chunk at a time and verifies the length and digest. It tries other locations on failure. A range uses only the overlapping chunks. The first chunk is verified before sending response headers. If all copies of a later chunk disappear, the gateway closes the response early. The CLI verifies the declared length and hash before linking its temporary file into the destination, and refuses to overwrite an existing path.

Large payloads are streamed with memory proportional to chunk size and active requests. Manifests, listings and the work list are held in memory and grow with object and part counts. A download concurrent with deletion may fail partway through and must be retried if the object is still available.

## Repair and deletion

The gateway pulls health reports during each scan and on writes. It checks every known part on every reachable node, including copies absent from the last SQL commit. A node checks the actual bytes during a HEAD probe. A startup configuration with aliases cannot count the same advertised identity twice.

During a brief outage, reads use remaining copies. A grace period delays automatic moves while a node may be restarting. Manual `scrub` bypasses this wait. The worker prioritizes persisted repair jobs and then sweeps other stored parts. When placement changes it verifies a good source, writes a copy, commits the target locations and only then trims unnecessary healthy copies. A returning node is probed on the next sweep. A failed repair retains a retry record. A full scan is deliberately expensive and intended for small labs.

A logical deletion changes the catalog state immediately. The next scan deletes each known part key from every configured node. The catalog retains a tombstone until all nodes confirm deletion. Expired incomplete uploads follow the same path. Do not silently remove a node from the configuration while it might still hold data.

| Event | Expected behavior |
| --- | --- |
| One storage process fails | Existing two-copy objects remain readable when the other copies and gateway are available. |
| Only one destination remains | Reads from a good copy can work. New replicated parts return 503. |
| One copy fails its hash | Read another copy and restore redundancy on a scan. |
| Both copies permanently lost | Mark repair pending. The system cannot recreate lost bytes. |
| Gateway stops | Client traffic stops until restart. Resume uploads by ID. |
| Catalog is unreachable | Metadata operations fail. Disk files alone cannot identify complete objects safely. |
| Client loses the response to a PUT | Retry with the identical ID, index and digest. |
| Host containing all local nodes fails | The entire lab is unavailable. External backups are necessary. |

## Next engineering experiments

Measure scan cost as the part count grows, move to incremental scrubbing, and compare placement under unequal disk capacity. Multiple active gateways would need distributed coordination, fencing of stale writers, and an independent metadata availability plan. The current locking model is intentionally single-controller.
