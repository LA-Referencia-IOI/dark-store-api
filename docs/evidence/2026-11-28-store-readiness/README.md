# Store readiness in Omarchy, 2026-11-28

Two Docker Kubo/Cluster pairs on a single laboratory VM used Docker DNS with no storage overrides in /etc/hosts. With four concurrent missing-name lookups, a healthy name lookup timed out at 2.002 seconds under uvloop and completed in 0.001 seconds under asyncio.

The second pair was offline until 50 new ARKs had reached the chain with one confirmed copy of both layers (block 597). After it restarted, Cluster pinned all 100 CIDs automatically. With the first pair stopped, each CID was recursively pinned on the second Kubo and its offline bytes matched the first Kubo by SHA-256. Both pairs were brought back online. The access log recorded 2,028 HTTP 200 responses to GET /health and zero other statuses for that endpoint.

The [timeline](observations.txt) records seconds since the test started. The [manifest](content.json) contains final state, stage, L1/L2 replica counts, L1/L2 CIDs and content digests. The offline read had already succeeded at 22:26 UTC; the last Minter confirmation followed at 22:41 UTC. These are observation times. The test included candidate Minter and Store working trees; the commit isolates the readiness fix.
