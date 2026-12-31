"""Concurrency guarantees for Store's shared Cluster status budget."""

import asyncio

import httpx
import pytest

from app.api.store import get_status_batch
from app.backends.ipfs_cluster import IPFSClusterBackend
from app.backends.status_slots import StatusSlots
from app.models.responses import BatchStatusRequest


async def test_first_copies_reclaim_the_next_two_slots_across_batches():
    urls = ["http://cluster"]
    backend = IPFSClusterBackend(ipfs_api_urls=urls, cluster_api_urls=urls, add_order=urls)
    started = asyncio.Queue()
    releases = {cid: asyncio.Event() for cid in "abcdefgh123"}

    async def cluster(request):
        cid = request.url.path.split("/")[-1]
        await started.put(cid)
        await releases[cid].wait()
        return httpx.Response(200, json={"cid": cid, "peer_map": {"a": {"status": "pinned"}}})

    async def batch(ids, first=False):
        payload = BatchStatusRequest(cids=list(ids), first_copy_cids=list(ids) if first else [])
        return await get_status_batch(payload, backend)

    async with httpx.AsyncClient(transport=httpx.MockTransport(cluster)) as client:
        backend._client = client
        async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
            tasks.create_task(batch("abcdefgh"))
            # With no first copies pending, durability borrows both permits.
            running = [await started.get() for _ in range(6)]
            assert started.empty()
            first = tasks.create_task(batch("123", first=True))
            # Let the batch dispatch its CID tasks before releasing a permit.
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            assert started.empty()
            for cid in running[:2]:
                releases[cid].set()
                assert await started.get() in "123"
            releases[running[2]].set()
            assert await started.get() in "abcdefgh"
            for release in releases.values():
                release.set()
        assert [item.cid for item in first.result().statuses] == list("123")


async def test_cancellation_and_errors_release_slots():
    slots = StatusSlots(2)
    hold = asyncio.Event()
    entered = asyncio.Event()

    async def first_copy():
        async with slots.acquire(first_copy=True):
            entered.set()
            await hold.wait()

    async with asyncio.timeout(3):
        async with slots.acquire(), slots.acquire():
            waiting = asyncio.create_task(first_copy())
            await asyncio.sleep(0)
            waiting.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiting
        active = asyncio.create_task(first_copy())
        await entered.wait()
        active.cancel()
        with pytest.raises(asyncio.CancelledError):
            await active
        with pytest.raises(ValueError):
            async with slots.acquire():
                raise ValueError("failed observation")
        # No leaked permit and no stale priority waiter blocking durability.
        async with slots.acquire(), slots.acquire():
            pass


@pytest.mark.parametrize("limit", [1, 2, 6])
async def test_fallback_and_absence_confirmation_share_one_permit(limit):
    urls = ["http://a", "http://b"]
    backend = IPFSClusterBackend(
        ipfs_api_urls=urls, cluster_api_urls=urls, add_order=urls, status_concurrency=limit
    )

    def cluster(request):
        hosts = [request.url.host] if request.url.params else ["a", "b"]
        return httpx.Response(200, json={
            "cid": "cid", "peer_map": {host: {"status": "unpinned"} for host in hosts}
        })

    async with httpx.AsyncClient(transport=httpx.MockTransport(cluster)) as client:
        backend._client = client
        async with asyncio.timeout(3):
            assert (await backend.first_copy_status("cid")).status == "unpinned"
            assert (await backend.status("cid")).status == "unpinned"


async def test_incomplete_status_logs_only_the_affected_cid_and_attempts(caplog):
    urls = ["http://first", "http://second"]
    backend = IPFSClusterBackend(ipfs_api_urls=urls, cluster_api_urls=urls, add_order=urls)
    calls = []

    def cluster(request):
        cid = request.url.path.split("/")[-1]
        calls.append(cid)
        if cid == "good":
            peers = {"a": {"status": "pinned"}}
        elif request.url.params.get("local"):
            peers = {"a": {"status": "pinning"}}
        else:
            peers = {"a": {"status": "unpinned"}}
        return httpx.Response(200, json={"cid": cid, "peer_map": peers})

    async with httpx.AsyncClient(transport=httpx.MockTransport(cluster)) as client:
        backend._client = client
        result = await get_status_batch(
            BatchStatusRequest(cids=["good", "pending"], first_copy_cids=["pending"]), backend,
        )
    assert [item.status for item in result.statuses] == ["pinned", "unknown"]
    assert calls.count("good") == 1 and calls.count("pending") == 3
    assert "cid=good" not in caplog.text
    assert "cid=pending scope=first_copy reason=partial_peer_map" in caplog.text
    for attempt in ("local:1:200:", "local:2:200:", "global:1:200:"):
        assert attempt in caplog.text
    assert caplog.text.count("ms") >= 3


async def test_failed_coordinators_do_not_log_credentials_or_raw_errors(caplog):
    urls = ["http://operator:SECRET@first", "http://second"]
    backend = IPFSClusterBackend(ipfs_api_urls=urls, cluster_api_urls=urls)

    def cluster(request):
        if request.url.host == "first":
            raise httpx.ReadTimeout("PRIVATE", request=request)
        return httpx.Response(503, text="PRIVATE")

    async with httpx.AsyncClient(transport=httpx.MockTransport(cluster)) as client:
        backend._client = client
        result = await get_status_batch(BatchStatusRequest(cids=["somecid"]), backend)
    assert result.statuses[0].status == "unknown"
    assert "reason=global_failed" in caplog.text
    assert "global:1:ReadTimeout:" in caplog.text and "global:2:503:" in caplog.text
    assert "PRIVATE" not in caplog.text and "SECRET" not in caplog.text
