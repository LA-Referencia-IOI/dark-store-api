# dark-store-api

New platform developer: follow [developer onboarding](https://github.com/LA-Referencia-IOI/dark-deployer/blob/main/docs/developer-onboarding.md)
for the complete local stack, signed requests and component iteration.

Storage boundary for dARK. Minter and Resolver use Store API without knowing
the global IPFS topology. Store API talks to a generated local failover pool;
IPFS Cluster remains one global CRDT cluster, so Store APIs never call one
another.

## API behavior

| Method | Endpoint | Meaning |
| --- | --- | --- |
| `POST` | `/v1/store` | Add through Cluster REST and return the CID immediately |
| `GET` | `/v1/retrieve/{cid}` | Read through the configured Kubo pool |
| `GET` | `/v1/status/{cid}` | Observe global pin status |
| `POST` | `/v1/status/batch` | Observe up to 200 CIDs; a timeout is returned per CID, not as a global failure |
| `POST` | `/v1/replication/ensure` | Raise already stored pins to a higher replica target without re-uploading; one verdict per CID |
| `GET` | `/health/live` | Process liveness only |
| `GET` | `/health/read` | At least one local Kubo is usable |
| `GET` | `/health/write` | At least one local write path and one known Cluster peer are usable |
| `GET` | `/health` | Write readiness normally; read readiness in `read_only` mode |

A batch may include `first_copy_cids`, a subset of its requested CIDs. For those CIDs a Store with a configured add order checks peer-local pin status in that order. One matching local pinned report establishes a lower bound of one. If the peers cannot confirm a copy, Store consults global status. Omit the field for full replica counts, including checks before releasing retained data.

The Cluster backend shares `STORE_STATUS_CONCURRENCY` across status requests
in each Store process. At the default of six, first-copy checks can use two
slots and durability can use all six while those slots are idle. When a first
copy is waiting, it gets the next available slot within its two-slot limit.
In-flight reads finish normally. See [status scheduling](docs/architecture.md#status-model).



A successful write returns the accepted CID; it does not imply a pin has been
observed yet:

```json
{
  "cid": "bafy...",
  "size": 14520,
  "replication": null
}
```

Store returns the CID after Cluster accepts the write. With pin-everywhere
enabled this includes finding the existing allocation or obtaining acceptance
of the pin request. Confirming a local copy happens asynchronously. The replication worker later observes and
repairs replicas, and Store API never unpins automatically.

## Configuration

The deployer resolves the selected access group from the shared production
topology and generates `.storage-endpoints.json`, mounted read-only at
`/config/storage-endpoints.json`. Store API receives no site, peer map, tag or
full topology: only its Kubo and Cluster REST failover endpoints.

| Variable | Description |
| --- | --- |
| `STORAGE_ENDPOINTS_FILE` | Mounted generated endpoint document inside the container |
| `IPFS_HEALTH_CACHE_TTL_SECONDS` | Write-readiness cache TTL |
| `REPLICATION_TARGET_REPLICAS` | Replica target `POST /v1/replication/ensure` may request (default 2); a higher `target_replicas` is refused with `422` |
| `STORE_API_MODE` | `read_write` (default) or `read_only`; a reader rejects publication and pin-allocation changes |
| `LOG_LEVEL` | `DEBUG`, `INFO`, `WARNING` (default), `ERROR` or `CRITICAL`; use `DEBUG` for detailed diagnostics; applies to Store API and Uvicorn logs |

Kubo reads use round-robin selection. Cluster uploads and pin status requests
use the configured endpoint order and otherwise rotate. A
timeout, refused connection, `429` or `5xx` places an endpoint in a 30-second
cooldown; it rejoins automatically. Store returns after Cluster accepts the CID;
the replication worker observes and repairs pins asynchronously.
`GET /v1/status/{cid}` reports confirmed copies and separates `queued`,
`pinning`, and `error` assignments. `POST /v1/status/batch` returns the same
contract for a bounded list and is used by the replication worker to observe
L1 y L2 together. Publication and payload-retention policy are owned by the
minter, not by Store API.

When a CID cannot be classified, look for `cluster_status_incomplete` in
Store's warning logs. Each entry gives the CID, scope (`first_copy` or
`full`), reason and ordered attempts. For example,
`local:1:200:4.2ms,global:2:503:75.1ms` identifies the lookup type, one-based
position in the configured Cluster endpoint list (before reordering), HTTP
status or transport exception class, and request time excluding slot waits.
The global endpoint is the coordinator, not necessarily the peer holding a pin.

An empty or partial peer map, conflicting local reports and failed requests
can all yield `unknown`. Check the reason before diagnosing missing content.
The diagnostic uses the requests already made and excludes endpoint URLs,
response bodies and raw exception messages.

See the [Omarchy partial-response test](docs/evidence/2026-12-31-incomplete-status/README.md).

`total_replicas` counts only confirmed `pinned` peers; queued and pinning are
normal asynchronous progress, while `error` is a real Cluster error.
`assigned_replicas` counts all peer assignments. Store API reports health as
failed when multiple visible Cluster peers advertise the same Kubo peer
identity, because that would make HA replica counts misleading.

Writes rotate among available Cluster endpoints. Writes and health checks use
the same 30-second cooldown within each Store process. Probes try the last
healthy endpoint among available routes first. If all available routes fail,
a live probe can try the cooling routes early. Concurrent probes of the same
API share that check. Kubo and Cluster track their own endpoints. During a peer outage, Cluster can send HTTP 200 for `/peers` while
the membership response is still incomplete. If membership cannot be read,
Store queries `/id` on the configured Cluster endpoints concurrently. In this
case the peer count describes responding endpoints with a Kubo identity.
Duplicate Kubo identities still fail write readiness. The service entry point
uses asyncio so a slow Docker DNS lookup for an offline site can coexist with
lookups for healthy sites. Readiness never writes pins.

## Read-only Store API

Set `STORE_API_MODE=read_only` for a Store API placed next to a Resolver. It
retrieves existing content through its site-local Kubo endpoints but rejects
`POST /v1/store` and `POST /v1/replication/ensure` with `403` before either
operation reaches the storage backend.

In this mode `GET /health` is a read-readiness check, equivalent to
`GET /health/read`. `GET /health/write` returns `503`, because writing is
deliberately disabled. This is an API-level boundary: private networking or a
proxy route are not relied on to protect mutating operations.

## Development

```bash
python3.14 -m venv .venv
.venv/bin/pip install -e '.[dev]'
.venv/bin/pytest -q
```

The filesystem backend exists only for isolated tests and does not represent a
supported deployment architecture.

## Pinning contract used by the minter

`POST /v1/store` is an acceptance operation. Cluster returns a CID as soon as
the local `add` request is accepted; Store API does not wait for a peer to
report `pinned`. The returned CID must therefore be treated as `stored`, not
as proof of availability.

The minter's replication worker later calls `/v1/status/{cid}` or the bounded
`/v1/status/batch` endpoint. Only confirmed `pinned` assignments count toward
replication. Chain publication is enabled only after both L1 and L2 satisfy the
configured publish threshold; Store API itself never decides publication or
payload purge.

The initial add explicitly requests `replication-min=1` and
`replication-max=1`. The internal `POST /v1/replication/ensure` operation can
raise an existing pin to the configured target without uploading the payload
again. Its bounded
response is independent per CID: `promotion_requested`, `already_allocated`,
or `promotion_failed`. Callers may include the assignment counts from the
immediately preceding status batch so Store API can avoid both a redundant
Cluster lookup and a redundant promotion; partial failures never discard the
successful CID results.

The request accepts 1–200 CIDs and a `target_replicas` between 1 and 200:

```json
{
  "cids": ["bafy..."],
  "target_replicas": 2,
  "assigned_replicas": {"bafy...": 1}
}
```

`assigned_replicas` is optional: a CID whose supplied count already meets
`target_replicas` is answered `already_allocated` without a Cluster call. The
rest are promoted by raising the pin's `replication-min`/`replication-max` to
`target_replicas` through Cluster REST — an allocation change only, never a
re-upload — and the reply is `{"results": {<cid>: <verdict>}}` without waiting
for the new pins to report `pinned`. A `target_replicas` above the configured
`REPLICATION_TARGET_REPLICAS` (default 2) is refused with `422`; in
`read_only` mode the endpoint answers `403` before any storage call, and a
backend failure returns `500`.

It is intended for the minter's idle durability phase.

## Pin everywhere

Set `REPLICATION_PIN_EVERYWHERE=true` together with the corresponding Minter
setting. Store adds blocks locally using Cluster's `no-pin=true` and creates
a global `-1/-1` pin when the CID has no catalog record. Repeated ingestion
keeps the existing record. Cluster peers pin content as they receive the
catalog. Store reports replica status, and its promotion endpoint returns
`managed_by_cluster` for pending requests under this policy. Existing finite
pins retain their factors. The setting defaults to false.

## Documentation

- [Architecture](docs/architecture.md): modules, endpoint document, write/read/status/promotion paths.
- [Configuration](docs/configuration.md): environment variables, image and process.
- [API reference](docs/api-reference.md): endpoints, status codes, health.
- [Operations](docs/operations.md): run, test, deployment and troubleshooting.
- Platform context: [documentation index](https://github.com/LA-Referencia-IOI/dark-deployer/blob/main/docs/README.md)
  and [architecture](https://github.com/LA-Referencia-IOI/dark-deployer/blob/main/docs/architecture.md)
  in the dark-deployer repository.

### Ordered uploads and status checks

A version 1 endpoint catalog uses round-robin. Version 2 adds an ordered
`add_order` array of node IDs, listing every connected Cluster exactly once.
A writer tries the first available endpoint for every upload, shares its
endpoint cooldown with readiness checks, and retries the preferred endpoint
once eligible. The same order selects the coordinator for global pin status.
Store still requests the complete peer map. Only a scoped first-copy check
can rely on one positive local report. Kubo reads, pin allocation and
publication thresholds are independent of this preference.
