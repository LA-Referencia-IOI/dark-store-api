"""Multi-site IPFS Cluster backend with pooled, balanced local endpoints."""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone
from time import monotonic
from typing import Any

import httpx

from .status_slots import StatusSlots
from .base import (
    ContentInfo,
    ContentNotFoundError,
    PinStatus,
    ReplicationInfo,
    StorageBackend,
    StorageError,
)

logger = logging.getLogger(__name__)


class _EndpointPool:
    """Return rotating endpoint orders and temporarily cool failed endpoints."""

    def __init__(self, urls: list[str], cooldown_seconds: float = 30.0):
        self.urls = tuple(urls)
        self.cooldown_seconds = max(float(cooldown_seconds), 0.0)
        self.last_healthy: str | None = None
        self.probe_task: asyncio.Task | None = None
        self._next_index = 0
        self._cooldown_until: dict[str, float] = {}
        self._lock = asyncio.Lock()

    async def ordered(self, fixed_order: tuple[str, ...] = ()) -> list[str]:
        async with self._lock:
            if fixed_order:
                available, cooling = self.partition(list(fixed_order))
                return available or cooling
            start = self._next_index
            self._next_index = (self._next_index + 1) % len(self.urls)
            rotated = list(self.urls[start:]) + list(self.urls[:start])
            available, cooling = self.partition(rotated)
            return available or cooling

    def partition(self, urls: list[str]) -> tuple[list[str], list[str]]:
        now = monotonic()
        available, cooling = [], []
        for url in urls:
            group = cooling if self._cooldown_until.get(url, 0.0) > now else available
            group.append(url)
        return available, cooling

    async def failed(self, url: str) -> None:
        async with self._lock:
            self._cooldown_until[url] = monotonic() + self.cooldown_seconds

    async def succeeded(self, url: str) -> None:
        async with self._lock:
            self._cooldown_until.pop(url, None)


class IPFSClusterBackend(StorageBackend):
    """Use local storage peers while observing one global IPFS Cluster."""

    def __init__(
        self,
        *,
        ipfs_api_urls: list[str],
        cluster_api_urls: list[str],
        add_order: list[str] | None = None,
        timeout: float = 30.0,
        health_cache_ttl_seconds: float = 10.0,
        endpoint_cooldown_seconds: float = 30.0,
        add_concurrency: int = 4,
        status_concurrency: int = 6,
        promotion_concurrency: int = 1,
        pin_everywhere: bool = False,
    ):
        self.ipfs_api_urls = self._urls(
            ipfs_api_urls, "storage topology Kubo endpoints"
        )
        self.cluster_api_urls = self._urls(
            cluster_api_urls, "storage topology Cluster REST endpoints"
        )

        self._add_order = tuple(add_order or ())
        if add_order is not None and (len(add_order) != len(self.cluster_api_urls)
                                      or set(add_order) != set(self.cluster_api_urls)):
            raise ValueError("add_order must contain each Cluster URL exactly once")
        self.timeout = max(float(timeout), 0.1)
        self.health_cache_ttl_seconds = max(float(health_cache_ttl_seconds), 0.0)
        self.last_health: dict[str, Any] = {}
        self._last_health_result: bool | None = None
        self._client: httpx.AsyncClient | None = None
        self._ipfs_pool = _EndpointPool(self.ipfs_api_urls, endpoint_cooldown_seconds)
        self._cluster_pool = _EndpointPool(
            self.cluster_api_urls, endpoint_cooldown_seconds
        )
        self._add_slots = asyncio.Semaphore(max(1, int(add_concurrency)))
        self._status_slots = StatusSlots(status_concurrency)
        self.pin_everywhere = pin_everywhere
        self.promotion_concurrency = max(1, int(promotion_concurrency))
        self._promotion_slots = asyncio.Semaphore(1)

    @staticmethod
    def _urls(values: list[str], setting: str) -> list[str]:
        urls = [str(value).rstrip("/") for value in values if str(value).strip()]
        if not urls:
            raise ValueError(f"{setting} must contain at least one URL")
        return urls

    async def start(self) -> None:
        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=self.timeout,
                limits=httpx.Limits(max_connections=100, max_keepalive_connections=20),
            )

    async def close(self) -> None:
        # A caller may have cancelled its wait for a shared health check.
        pending = [p.probe_task for p in (self._ipfs_pool, self._cluster_pool)
                   if p.probe_task is not None and not p.probe_task.done()]
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def _http(self) -> httpx.AsyncClient:
        await self.start()
        assert self._client is not None
        return self._client

    @staticmethod
    def _retryable_status(status_code: int) -> bool:
        return status_code == 429 or status_code >= 500

    async def store(self, content: bytes) -> ContentInfo:
        """Accept content through a local Cluster REST API without waiting for replication."""
        async with self._add_slots:
            return await self._store_with_slot(content)

    async def _store_with_slot(self, content: bytes) -> ContentInfo:
        failures: list[str] = []
        client = await self._http()
        for base_url in await self._cluster_pool.ordered(self._add_order):
            try:
                response = await client.post(
                    f"{base_url}/add",
                    params={
                        "cid-version": 1,
                        "no-pin": self.pin_everywhere,
                        "local": True,
                        "replication-min": -1 if self.pin_everywhere else 1,
                        "replication-max": -1 if self.pin_everywhere else 1,
                        "stream-channels": False,
                    },
                    files={"file": ("content", content, "application/octet-stream")},
                )
                if self._retryable_status(response.status_code):
                    await self._cluster_pool.failed(base_url)
                    failures.append(f"{base_url}: HTTP {response.status_code}")
                    continue
                response.raise_for_status()
                info = self._parse_ipfs_add_response(response, len(content))
                if self.pin_everywhere:
                    # Store the blocks locally first so ingesting an existing CID
                    # leaves the authoritative pin record and its metadata alone.
                    allocation = await client.get(f"{base_url}/allocations/{info.cid}")
                    if allocation.status_code == 404:
                        try:
                            pin = await client.post(
                                f"{base_url}/pins/{info.cid}",
                                params={"replication-min": -1, "replication-max": -1},
                            )
                        except httpx.RequestError as exc:
                            # A peer can commit the pin before the response is lost.
                            # A different peer's catalog may still be behind.
                            if not self._add_order:
                                raise
                            try:
                                observed = await client.get(f"{base_url}/allocations/{info.cid}")
                            except httpx.RequestError as lookup_error:
                                raise StorageError(f"pin outcome unknown at {base_url}") from lookup_error
                            if observed.status_code != 200:
                                raise StorageError(f"pin outcome unknown at {base_url}") from exc
                        else:
                            pin.raise_for_status()
                    else:
                        allocation.raise_for_status()
                await self._cluster_pool.succeeded(base_url)
                logger.info("Accepted CID=%s for asynchronous Cluster pinning", info.cid)
                return info
            except httpx.RequestError as exc:
                await self._cluster_pool.failed(base_url)
                failures.append(f"{base_url}: {exc}")
            except (httpx.HTTPStatusError, StorageError) as exc:
                raise StorageError(
                    f"Cluster REST add failed at {base_url}: {exc}"
                ) from exc

        raise StorageError(
            "all local Cluster REST endpoints failed: " + "; ".join(failures)
        )

    async def ensure_replication(self, cids: list[str], target_replicas: int) -> dict[str, str]:
        """Increase existing pin allocations without re-uploading payloads."""
        if self.pin_everywhere:
            return dict.fromkeys(cids, "managed_by_cluster")
        async with self._promotion_slots:
            return await self._ensure_replication_with_slot(cids, target_replicas)

    async def _ensure_replication_with_slot(self, cids: list[str], target_replicas: int) -> dict[str, str]:
        if target_replicas < 1:
            raise StorageError("target_replicas must be at least 1")
        unique_cids = list(dict.fromkeys(cids))
        client = await self._http()
        cid_slots = asyncio.Semaphore(max(1, int(self.promotion_concurrency)))

        async def promote(cid: str) -> tuple[str, str]:
            async with cid_slots:
                return await self._promote_cid(client, cid, target_replicas)

        pairs = await asyncio.gather(*(promote(cid) for cid in unique_cids))
        return dict(pairs)

    async def _promote_cid(
        self, client: httpx.AsyncClient, cid: str, target_replicas: int
    ) -> tuple[str, str]:
        """Request one CID promotion, preserving per-CID failover semantics."""
        failures: list[str] = []
        promoted = False
        for base_url in await self._cluster_pool.ordered():
            try:
                response = await client.post(
                    f"{base_url}/pins/{cid}",
                    params={
                        "replication-min": target_replicas,
                        "replication-max": target_replicas,
                    },
                )
                if self._retryable_status(response.status_code):
                    await self._cluster_pool.failed(base_url)
                    failures.append(f"{base_url}: HTTP {response.status_code}")
                    continue
                response.raise_for_status()
                await self._cluster_pool.succeeded(base_url)
                promoted = True
                break
            except httpx.RequestError as exc:
                await self._cluster_pool.failed(base_url)
                failures.append(f"{base_url}: {exc}")
            except httpx.HTTPStatusError as exc:
                failures.append(f"{base_url}: HTTP {exc.response.status_code}")
        if promoted:
            return cid, "promotion_requested"
        logger.warning("CID promotion failed cid=%s failures=%s", cid, "; ".join(failures))
        return cid, "promotion_failed"

    def _parse_ipfs_add_response(
        self, response: httpx.Response, fallback_size: int
    ) -> ContentInfo:
        try:
            result = response.json()
        except ValueError as exc:
            raise StorageError(f"invalid IPFS add response: {exc}") from exc
        if isinstance(result, list):
            result = result[-1] if result else None
        if not isinstance(result, dict):
            raise StorageError("invalid IPFS add response: expected an object")
        # Kubo returns ``Hash``. Cluster REST versions have returned ``cid``
        # as either a string or a CID JSON object (``{"/": "..."}``).
        # Accept both forms; a successful HTTP response without a CID is still
        # an invalid store operation and must not be treated as durable.
        cid = self._extract_add_cid(result)
        if not cid:
            logger.warning(
                "Cluster REST add response has no CID: content_type=%s keys=%s bytes=%d",
                response.headers.get("content-type", "unknown"),
                sorted(str(key) for key in result.keys()),
                len(response.content),
            )
            raise StorageError("invalid IPFS add response: missing Hash/cid")
        try:
            size = int(result.get("Size", result.get("size", fallback_size)))
        except (TypeError, ValueError):
            size = fallback_size
        return ContentInfo(cid=str(cid), size=size)

    @staticmethod
    def _extract_add_cid(result: dict[str, Any]) -> str | None:
        """Extract a CID from the response variants used by Kubo and Cluster."""
        for key in ("Hash", "hash", "cid", "Cid", "CID"):
            value = result.get(key)
            if isinstance(value, str) and value:
                return value
            if isinstance(value, dict):
                linked = value.get("/")
                if isinstance(linked, str) and linked:
                    return linked
                nested = value.get("cid") or value.get("Hash")
                if isinstance(nested, str) and nested:
                    return nested
        return None

    async def _read_status(
        self, url: str, cid: str, attempts: list[str], *, local: bool
    ) -> httpx.Response:
        """Time the existing request. Catalog positions keep credentials out of logs."""
        client = await self._http()
        start = monotonic()
        outcome = "interrupted"
        try:
            response = await client.get(
                f"{url}/pins/{cid}", params={"local": "true"} if local else None
            )
            outcome = str(response.status_code)
        except httpx.RequestError as exc:
            outcome = type(exc).__name__
            raise
        finally:
            elapsed = (monotonic() - start) * 1000
            endpoint = self.cluster_api_urls.index(url) + 1
            scope = "local" if local else "global"
            attempts.append(f"{scope}:{endpoint}:{outcome}:{elapsed:.1f}ms")
        return response

    async def _global_status(self, cid: str, attempts: list[str]) -> dict[str, Any]:
        failures: list[str] = []
        # A nearby coordinator saves a network hop. Always request the full
        # peer map, even when the preferred peer already has a local pin.
        urls = await self._cluster_pool.ordered(self._add_order)
        for base_url in urls:
            try:
                response = await self._read_status(base_url, cid, attempts, local=False)
                if response.status_code == 404:
                    failures.append(f"{base_url}: HTTP 404")
                    continue
                if self._retryable_status(response.status_code):
                    await self._cluster_pool.failed(base_url)
                    failures.append(f"{base_url}: HTTP {response.status_code}")
                    continue
                response.raise_for_status()
                result = response.json()
                if not isinstance(result, dict):
                    raise StorageError(
                        f"invalid Cluster status response from {base_url}"
                    )
                await self._cluster_pool.succeeded(base_url)
                return result
            except httpx.RequestError as exc:
                await self._cluster_pool.failed(base_url)
                failures.append(f"{base_url}: {exc}")
            except (httpx.HTTPStatusError, ValueError) as exc:
                raise StorageError(
                    f"Cluster status failed at {base_url}: {exc}"
                ) from exc
        raise StorageError("all local Cluster APIs failed: " + "; ".join(failures))

    def _pinned_distribution(self, result: dict[str, Any]) -> tuple[ReplicationInfo, set[str]]:
        confirmed = queued = pinning = errors = assigned = 0
        statuses: set[str] = set()
        peer_map = result.get("peer_map", {})
        if not isinstance(peer_map, dict):
            return ReplicationInfo(
                total_replicas=0,
                checked_at=datetime.now(timezone.utc),
            ), statuses
        for peer_id, value in peer_map.items():
            if not isinstance(value, dict):
                statuses.add("unknown")
                continue
            status = str(value.get("status", "unknown")).lower().strip()
            statuses.add(status)
            if status in {"pinned", "pin_pinned"}:
                confirmed += 1
                assigned += 1
            elif status in {"pinning", "pin_pinning"}:
                pinning += 1
                assigned += 1
            elif status in {"pin_queued", "queued", "pin_queue"}:
                queued += 1
                assigned += 1
            elif status in {"pin_error", "error", "pin_failed", "failed"}:
                errors += 1
                assigned += 1
        return ReplicationInfo(
            total_replicas=confirmed,
            queued_replicas=queued,
            pinning_replicas=pinning,
            error_replicas=errors,
            assigned_replicas=assigned,
            checked_at=datetime.now(timezone.utc),
        ), statuses

    async def retrieve(self, cid: str) -> bytes:
        failures: list[str] = []
        not_found = 0
        client = await self._http()
        urls = await self._ipfs_pool.ordered()
        for base_url in urls:
            try:
                response = await client.post(
                    f"{base_url}/api/v0/cat", params={"arg": cid}
                )
                if response.status_code == 500 and any(
                    marker in response.text.lower()
                    for marker in ("not found", "no link")
                ):
                    not_found += 1
                    continue
                if self._retryable_status(response.status_code):
                    await self._ipfs_pool.failed(base_url)
                    failures.append(f"{base_url}: HTTP {response.status_code}")
                    continue
                response.raise_for_status()
                await self._ipfs_pool.succeeded(base_url)
                return response.content
            except httpx.RequestError as exc:
                await self._ipfs_pool.failed(base_url)
                failures.append(f"{base_url}: {exc}")
            except httpx.HTTPStatusError as exc:
                raise StorageError(
                    f"IPFS retrieve failed at {base_url}: {exc}"
                ) from exc
        if not_found == len(urls):
            raise ContentNotFoundError(f"content not found for CID: {cid}")
        raise StorageError("all local IPFS APIs failed: " + "; ".join(failures))

    async def first_copy_status(self, cid: str) -> PinStatus:
        # A local pinned report proves a lower bound of one. A negative or
        # incomplete observation is never proof of absence across the cluster.
        async with self._status_slots.acquire(first_copy=True):
            attempts: list[str] = []
            if self._add_order:
                for url in await self._cluster_pool.ordered(self._add_order):
                    observation = await self._local_pin_status(url, cid, attempts)
                    if observation and observation[1] in {"pinned", "pin_pinned"}:
                        return PinStatus(cid, "pinned", ReplicationInfo(
                            total_replicas=1, assigned_replicas=1, checked_at=datetime.now(timezone.utc)
                        ))
            # Fallback still belongs to the first-copy request. Never reacquire
            # a permit here: every slot could be waiting for the same fallback.
            return await self._status_with_slot(cid, attempts, scope="first_copy")

    async def _local_pin_status(
        self, url: str, cid: str, attempts: list[str]
    ) -> tuple[str, str] | None:
        try:
            response = await self._read_status(url, cid, attempts, local=True)
            if self._retryable_status(response.status_code):
                await self._cluster_pool.failed(url)
            if response.status_code != 200:
                return None
            report = response.json()
        except httpx.RequestError:
            await self._cluster_pool.failed(url)
            return None
        except ValueError:
            return None
        if not isinstance(report, dict) or report.get("cid") != cid:
            return None
        peers = report.get("peer_map")
        if not isinstance(peers, dict) or len(peers) != 1:
            return None
        peer_id, peer = next(iter(peers.items()))
        if not peer_id or not isinstance(peer, dict) or peer.get("error"):
            return None
        await self._cluster_pool.succeeded(url)
        return peer_id, str(peer.get("status", "")).lower().strip()

    async def _unconfirmed_absence(
        self, cid: str, report: dict[str, Any], attempts: list[str]
    ) -> str | None:
        # A global report can omit an unreachable peer. Confirm absence at
        # every configured endpoint and require distinct peer identities.
        peers = report["peer_map"]
        if report.get("cid") != cid:
            return "cid_mismatch"
        if len(peers) < len(self.cluster_api_urls):
            return "partial_peer_map"
        confirmed = set()
        for url in await self._cluster_pool.ordered():
            observation = await self._local_pin_status(url, cid, attempts)
            if observation is None:
                return "local_unavailable"
            peer_id, status = observation
            if status != "unpinned":
                return "local_disagreement"
            if peer_id not in peers or peer_id in confirmed:
                return "peer_mismatch"
            confirmed.add(peer_id)
        return None if len(confirmed) == len(self.cluster_api_urls) else "missing_peer"

    async def status(self, cid: str) -> PinStatus:
        async with self._status_slots.acquire():
            return await self._status_with_slot(cid, [], scope="full")

    async def _status_with_slot(self, cid: str, attempts: list[str], *, scope: str) -> PinStatus:
        try:
            report = await self._global_status(cid, attempts)
        except StorageError:
            self._log_incomplete(cid, scope, "global_failed", attempts)
            raise
        replication, statuses = self._pinned_distribution(report)
        if replication.total_replicas:
            overall = "pinned"
        elif replication.pinning_replicas:
            overall = "pinning"
        elif replication.queued_replicas:
            overall = "queued"
        elif replication.error_replicas:
            overall = "error"
        else:
            if statuses == {"unpinned"}:
                reason = await self._unconfirmed_absence(cid, report, attempts)
            elif not isinstance(report.get("peer_map"), dict):
                reason = "invalid_peer_map"
            elif not statuses:
                reason = "empty_peer_map"
            else:
                reason = "inconclusive_peer_status"
            overall = "unknown" if reason else "unpinned"
            if reason:
                self._log_incomplete(cid, scope, reason, attempts)
        return PinStatus(cid=cid, status=overall, replication=replication)

    @staticmethod
    def _log_incomplete(cid: str, scope: str, reason: str, attempts: list[str]) -> None:
        # Batch inputs are caller-controlled. Only emit bounded CID tokens.
        safe_cid = cid if len(cid) <= 128 and cid.isascii() and cid.isalnum() else "redacted"
        logger.warning(
            "cluster_status_incomplete cid=%s scope=%s reason=%s attempts=%s",
            safe_cid, scope, reason, ",".join(attempts),
        )

    @staticmethod
    def _extract_peers(response: httpx.Response) -> list[dict[str, Any]]:
        try:
            values = response.json()
            if isinstance(values, dict):
                values = values.get("peers", [values])
            return [value for value in values if isinstance(value, dict)]
        except ValueError:
            raw = response.text.strip()
            peers: list[dict[str, Any]] = []
            decoder = json.JSONDecoder()
            index = 0
            while index < len(raw):
                while index < len(raw) and raw[index].isspace():
                    index += 1
                if index >= len(raw):
                    break
                value, index = decoder.raw_decode(raw, index)
                if isinstance(value, dict):
                    peers.append(value)
            return peers

    async def _probe(
        self, method: str, pool: _EndpointPool, path: str, *, peers: bool = False
    ) -> bool | list[dict[str, Any]]:
        # Each pool has one health check. Concurrent callers can share its
        # live observation without queuing more DNS lookups for an offline peer.
        if pool.probe_task is None or pool.probe_task.done():
            pool.probe_task = asyncio.create_task(self._probe_pool(method, pool, path, peers))
        return await asyncio.shield(pool.probe_task)

    async def _probe_pool(self, method, pool, path, peers):
        client = await self._http()
        urls = list(pool.urls)
        if pool.last_healthy in urls:
            urls.remove(pool.last_healthy)
            urls.insert(0, pool.last_healthy)
        available, cooling = pool.partition(urls)
        for group in (available, cooling):
            if not group:
                continue
            share = len(group) / len(urls)
            deadline = monotonic() + min(3.0 if peers else 4.0, self.timeout) * share
            # Try a cooling endpoint early only after all alternatives fail.
            # A partial membership response can still come from a healthy
            # endpoint. Verify its local identity before crossing that boundary.
            identity_candidates = []
            for index, url in enumerate(group):
                budget = min(2.0, (deadline - monotonic()) / (len(group) - index))
                if budget <= 0:
                    if peers:
                        identity_candidates.append(url)
                    continue
                try:
                    async with asyncio.timeout(budget):
                        response = await getattr(client, method)(f"{url}{path}", timeout=budget)
                        if response.status_code == 200:
                            result = self._extract_peers(response) if peers else True
                            if not peers or any(
                                (peer.get("id") or peer.get("peername")) and not peer.get("error")
                                for peer in result
                            ):
                                # An alternate route answered. Remember the failed
                                # membership attempts even without an identity retry.
                                for unavailable in identity_candidates:
                                    await pool.failed(unavailable)
                                pool.last_healthy = url
                                await pool.succeeded(url)
                                return result
                except (httpx.ConnectTimeout, httpx.ConnectError):
                    await pool.failed(url)
                    continue
                except (TimeoutError, httpx.RequestError, ValueError):
                    pass
                if peers:
                    identity_candidates.append(url)
                else:
                    await pool.failed(url)

            if identity_candidates:
                identities = await asyncio.gather(*(
                    self._local_cluster_identity(client, pool, url, min(1.0, self.timeout) * share)
                    for url in identity_candidates
                ))
                if any(identities):
                    return [identity for identity in identities if identity]
        return [] if peers else False

    async def _local_cluster_identity(self, client, pool, url, budget):
        try:
            async with asyncio.timeout(budget):
                response = await client.get(f"{url}/id", timeout=budget)
                if response.status_code == 200:
                    identity = response.json()
                    if (
                        isinstance(identity, dict)
                        and identity.get("id")
                        and not identity.get("error")
                        and isinstance(identity.get("ipfs"), dict)
                        and identity["ipfs"].get("id")
                        and not identity["ipfs"].get("error")
                    ):
                        await pool.succeeded(url)
                        return identity
        except (TimeoutError, httpx.RequestError, ValueError):
            pass
        await pool.failed(url)
        return None

    async def read_health_check(self) -> bool:
        healthy = await self._probe("post", self._ipfs_pool, "/api/v0/id")
        self.last_health = {
            "dimension": "read",
            "error": None if healthy else "no local Kubo endpoint is healthy",
        }
        return healthy

    async def write_health_check(self, refresh: bool = False) -> bool:
        now = datetime.now(timezone.utc)
        checked_at = self.last_health.get("checked_at")
        if (
            not refresh
            and self._last_health_result is not None
            and checked_at
            and self.health_cache_ttl_seconds > 0
        ):
            try:
                if now - datetime.fromisoformat(str(checked_at)) < timedelta(
                    seconds=self.health_cache_ttl_seconds
                ):
                    self.last_health = {**self.last_health, "cached": True}
                    return self._last_health_result
            except ValueError:
                pass

        kubo_ok, peers = await asyncio.gather(
            self._probe("post", self._ipfs_pool, "/api/v0/id"),
            self._probe("get", self._cluster_pool, "/peers", peers=True),
        )

        available_names = {
            str(peer.get("peername") or peer.get("id"))
            for peer in peers
            if (peer.get("peername") or peer.get("id")) and not peer.get("error")
        }
        # Distinct Cluster process names do not provide high availability when
        # they are connected to the same underlying Kubo identity.
        ipfs_id_to_names: dict[str, list[str]] = {}
        for peer in peers:
            ipfs = peer.get("ipfs") if isinstance(peer.get("ipfs"), dict) else {}
            ipfs_id = str(
                peer.get("ipfs_peer_id")
                or peer.get("ipfsPeerId")
                or ipfs.get("id")
                or ""
            ).strip()
            name = str(peer.get("peername") or peer.get("id") or "unknown")
            if ipfs_id and not peer.get("error"):
                ipfs_id_to_names.setdefault(ipfs_id, []).append(name)
        duplicate_ipfs_ids = {
            peer_id: names for peer_id, names in ipfs_id_to_names.items() if len(names) > 1
        }
        healthy = kubo_ok and bool(available_names) and not duplicate_ipfs_ids
        errors = []
        if not kubo_ok:
            errors.append("no local Kubo endpoint is healthy")
        if not available_names:
            errors.append("no Cluster peer is visible")
        if duplicate_ipfs_ids:
            errors.append("multiple Cluster peers use the same Kubo peer identity")
        self.last_health = {
            "dimension": "write",
            "available_cluster_peers": len(available_names),
            "min_cluster_peers": 1,
            "duplicate_ipfs_peer_ids": duplicate_ipfs_ids or None,
            "error": "; ".join(errors) or None,
            "cached": False,
            "checked_at": now.isoformat(),
            "cache_ttl_seconds": self.health_cache_ttl_seconds,
        }
        self._last_health_result = healthy
        return healthy

    async def health_check(self, refresh: bool = False) -> bool:
        return await self.write_health_check(refresh=refresh)
