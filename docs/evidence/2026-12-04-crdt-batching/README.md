# Store pin recovery after a CRDT batching interruption

Omarchy lab, 2026-12-04. The network was an internal Docker bridge. The
test used a private Besu chain, PostgreSQL, Store, Minter, and two Kubo and
IPFS Cluster pairs. Cluster was v1.1.6 (2182e88). Only the writer batched
CRDT writes, at 10 entries or 1 second. The lab used shorter retry intervals
in Minter and shorter CRDT reannouncement and replica pin recovery intervals.

## Observations

| Check | Result |
| --- | --- |
| Store suite | 73 passed, including incomplete status, distinct peers and explicit absence |
| Cluster acknowledgement | HTTP 200 on the L2 pin request |
| Abrupt interruption | SIGKILL completed 88 ms after the acknowledgement |
| State after writer restart | L1 and L2 allocations returned 404 on both peers. Minter had already stored both original CIDs. |
| Automatic repair | The replication worker re-submitted the original L1 and L2 bytes. The repair was recorded about 4.2 s after the cut. |
| Publication | The ARK was published with one confirmed copy of each CID about 10.4 s after the cut. The target and L1 CID matched on the lab chain. |
| Durability | Minter confirmed two copies of each original CID about 45 s after the second Kubo returned. |
| Offline reads | Both CID hashes matched in each Kubo, for four verified reads. |
| Existing pin | The seed pin retained its name, metadata, and pin-everywhere factors in both catalogs. |

The harness stopped the replica Kubo, abruptly killed and restarted the writer
Cluster, and paused the metadata worker briefly while checking the missing
allocations. The test did not replay the payloads or run a manual pin recovery.
These timings describe one controlled fault run.

The pre-fix control showed the failure mode. Store reported unknown while
both Cluster peers reported unpinned. Minter made 30 status requests over 84 s
without repairing either CID. The fixed build confirms absence directly with
each configured peer and treats incomplete or contradictory results as unknown.
