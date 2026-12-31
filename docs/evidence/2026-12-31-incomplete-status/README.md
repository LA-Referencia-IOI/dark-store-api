# Incomplete pin observations in Omarchy

On 2026-12-31 we tested the Store changes based on `aefae4a` with Minter
based on `cee2d17`. The updated source and test files matched the lab copies
by SHA-256. All work ran in isolated containers.

## Store suite

`python -m pytest -q -p no:cacheprovider tests` completed with 84 passes
and one deprecation warning in 1.07 s. The regression cases in
[test_status_slots.py](../../../tests/test_status_slots.py) cover two paths.

* A mixed batch returned a confirmed pin and an unknown CID. The successful
  CID used one lookup. The other used two local lookups and one global
  lookup. Only the incomplete CID produced a diagnostic.
* A transport timeout followed by HTTP 503 recorded both attempts without
  logging the test credentials or the exception text.

## HTTP integration

The Minter reconciler queried Store's batch route over HTTP. We simulated
Cluster with two endpoints using HTTPX MockTransport. L1 had two pinned
peers. For L2 the first global response contained one unpinned peer and
omitted the other. Store returned HTTP 200 with an unknown L2 status.

```text
cluster_status_incomplete cid=l2 scope=full reason=partial_peer_map attempts=global:1:200:0.2ms
```

Minter retained the payload. On the next observation both CIDs had two
reported pins. The test only allowed GET requests to the Cluster fixture.
This exercise verifies classification and retry behavior. The simulated
latency and counts provide no measurement of live network speed or Kubo
block availability.
