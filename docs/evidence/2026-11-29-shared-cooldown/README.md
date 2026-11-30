# Shared Cluster cooldown in Omarchy, 2026-11-29

Two Kubo/Cluster pairs ran in a Docker lab on one VM. Isolated Store instances issued six synthetic writes with pin-everywhere enabled. The test stopped pair A, exercised both ways to learn about its outage, restored the pair, and checked rotation after the 30-second cooldown.

| Observation | Recorded result |
| --- | --- |
| First write while A was offline | Store tried A and completed the add, allocation lookup and pin through B. |
| Four simultaneous health refreshes after the write | Cluster B received one membership request and one local identity request. Cluster A received zero requests. Kubo used its own pool. |
| A fresh Store instance learned of the outage through health | Each of its next three writes went directly to B. |
| A returned and the cooldown expired | The next two writes went to B, then A. |
| Lab teardown | Both Cluster and both Kubo APIs passed the identity checks. |

The [captured trace](omarchy.log) lists the phase, endpoint and request path prefix. The lab ran a candidate working tree. The additional case where membership stalls on one route and another answers was covered by the component regression suite after the live run.
