"""Tests for filesystem and global IPFS Cluster backends."""

import json
import tempfile

import httpx
import pytest

from app.backends.base import ContentNotFoundError, ReplicationQuorumError, StorageError
from app.backends.filesystem import FileSystemBackend
from app.backends.ipfs_cluster import IPFSClusterBackend


class _FakeResponse:
    def __init__(self, status_code=200, payload=None, text=None, content=None):
        self.status_code = status_code
        self._payload = payload
        self.headers = {"content-type": "application/json"}
        self.text = (
            text
            if text is not None
            else (json.dumps(payload) if payload is not None else "")
        )
        self.content = content if content is not None else self.text.encode()

    def json(self):
        if self._payload is not None:
            return self._payload
        return json.loads(self.text)

    def raise_for_status(self):
        if self.status_code >= 400:
            request = httpx.Request("GET", "http://test")
            response = httpx.Response(self.status_code, request=request, text=self.text)
            raise httpx.HTTPStatusError(
                "HTTP error", request=request, response=response
            )


class _FakeAsyncClient:
    routes = {}
    calls = []
    instances = []

    def __init__(self, *args, **kwargs):
        del args, kwargs
        self.closed = False
        self.instances.append(self)

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        del exc_type, exc, tb

    async def aclose(self):
        self.closed = True

    async def _call(self, method, url, kwargs):
        self.calls.append((method, url, kwargs))
        result = self.routes[(method, url)]
        if isinstance(result, list):
            result = result.pop(0)
        if isinstance(result, Exception):
            raise result
        return result

    async def post(self, url, **kwargs):
        return await self._call("POST", url, kwargs)

    async def get(self, url, **kwargs):
        return await self._call("GET", url, kwargs)


class TestFileSystemBackend:
    @pytest.fixture
    def backend(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            yield FileSystemBackend(tmpdir)

    @pytest.mark.asyncio
    async def test_store_retrieve_status_and_health(self, backend):
        info = await backend.store(b"content")
        assert await backend.retrieve(info.cid) == b"content"
        status = await backend.status(info.cid)
        assert status.status == "pinned"
        assert status.replication.total_replicas == 1
        assert await backend.health_check()

    @pytest.mark.asyncio
    async def test_unknown_content(self, backend):
        with pytest.raises(ContentNotFoundError):
            await backend.retrieve("unknown")


def backend(**overrides):
    values = {
        "ipfs_api_urls": ["http://ipfs-a", "http://ipfs-b"],
        "cluster_api_urls": ["http://cluster-a", "http://cluster-b"],
    }
    values.update(overrides)
    return IPFSClusterBackend(**values)


@pytest.mark.asyncio
async def test_global_store_preserves_pin_metadata_on_retry_after_lost_response():
    catalog = {}
    calls = []

    def cluster(request):
        route = (request.method, request.url.path)
        calls.append(route)
        if route == ("POST", "/add"):
            assert request.url.params["no-pin"] == "true"
            return httpx.Response(200, json={"Hash": "bafy"})
        if route == ("GET", "/allocations/bafy"):
            if "bafy" in catalog:
                return httpx.Response(200, json=catalog["bafy"])
            return httpx.Response(404)
        assert route == ("POST", "/pins/bafy")
        assert dict(request.url.params) == {"replication-min": "-1", "replication-max": "-1"}
        catalog["bafy"] = {"cid": "bafy", "metadata": {}}
        raise httpx.ReadTimeout("response lost after Cluster recorded the pin", request=request)

    store = backend(pin_everywhere=True, cluster_api_urls=["http://cluster-a"])
    async with httpx.AsyncClient(transport=httpx.MockTransport(cluster)) as client:
        store._client = client
        with pytest.raises(StorageError):
            await store.store(b"data")

        # A catalog writer can attach metadata before the caller retries.
        catalog["bafy"]["metadata"]["collection"] = "archive"
        assert (await store.store(b"data")).cid == "bafy"

    assert catalog["bafy"]["metadata"] == {"collection": "archive"}
    assert calls == [
        ("POST", "/add"), ("GET", "/allocations/bafy"), ("POST", "/pins/bafy"),
        ("POST", "/add"), ("GET", "/allocations/bafy"),
    ]


class TestIPFSClusterBackend:
    @pytest.fixture(autouse=True)
    def fake_http(self, monkeypatch):
        _FakeAsyncClient.calls = []
        _FakeAsyncClient.routes = {}
        _FakeAsyncClient.instances = []
        monkeypatch.setattr(
            "app.backends.ipfs_cluster.httpx.AsyncClient", _FakeAsyncClient
        )

    @pytest.mark.asyncio
    async def test_store_fails_over_and_returns_cid_without_waiting(self):
        _FakeAsyncClient.routes = {
            ("POST", "http://cluster-a/add"): _FakeResponse(503, text="down"),
            ("POST", "http://cluster-b/add"): _FakeResponse(
                200, {"Hash": "bafy", "Size": "4"}
            ),
        }

        info = await backend().store(b"data")

        assert info.cid == "bafy"
        assert info.replication is None
        assert [call[1] for call in _FakeAsyncClient.calls[:2]] == [
            "http://cluster-a/add",
            "http://cluster-b/add",
        ]

    @pytest.mark.asyncio
    async def test_store_accepts_cid_before_pin_is_observed(self):
        _FakeAsyncClient.routes = {
            ("POST", "http://cluster-a/add"): _FakeResponse(
                200, {"Hash": "bafy", "Size": "4"}
            ),
        }

        info = await backend().store(b"data")
        assert info.replication is None
        add_call = next(call for call in _FakeAsyncClient.calls if call[1].endswith("/add"))
        assert add_call[2]["params"]["replication-min"] == 1
        assert add_call[2]["params"]["replication-max"] == 1

    @pytest.mark.parametrize("allocation_status", [200, 404])
    @pytest.mark.asyncio
    async def test_global_store_only_creates_a_pin_when_absent(self, allocation_status):
        _FakeAsyncClient.routes = {
            ("POST", "http://cluster-a/add"): _FakeResponse(200, {"Hash": "bafy"}),
            ("GET", "http://cluster-a/allocations/bafy"): _FakeResponse(allocation_status),
            ("POST", "http://cluster-a/pins/bafy"): _FakeResponse(200, {"cid": "bafy"}),
        }
        store = backend(pin_everywhere=True)
        assert (await store.store(b"data")).cid == "bafy"
        assert await store.ensure_replication(["bafy"], 2) == {"bafy": "managed_by_cluster"}
        add, lookup, *writes = _FakeAsyncClient.calls
        assert add[2]["params"]["no-pin"] is True
        assert lookup[:2] == ("GET", "http://cluster-a/allocations/bafy")
        if allocation_status == 404:
            assert len(writes) == 1
            assert writes[0][2]["params"] == {"replication-min": -1, "replication-max": -1}
        else:
            assert writes == []

    @pytest.mark.asyncio
    async def test_global_store_retries_after_add_without_confirmed_allocation(self):
        add = ("POST", "http://cluster-a/add")
        lookup = ("GET", "http://cluster-a/allocations/bafy")
        pin = ("POST", "http://cluster-a/pins/bafy")
        fallback_add = ("POST", "http://cluster-b/add")
        _FakeAsyncClient.routes = {
            add: _FakeResponse(200, {"Hash": "bafy"}),
            lookup: [httpx.ConnectError("disconnected after add"), _FakeResponse(404)],
            pin: _FakeResponse(200),
            fallback_add: _FakeResponse(503),
        }
        store = backend(pin_everywhere=True)
        with pytest.raises(StorageError):
            await store.store(b"data")
        assert [call[:2] for call in _FakeAsyncClient.calls] == [add, lookup, fallback_add]

        assert (await store.store(b"data")).cid == "bafy"
        assert [call[:2] for call in _FakeAsyncClient.calls[3:]] == [fallback_add, add, lookup, pin]

    @pytest.mark.asyncio
    async def test_ensure_replication_promotes_without_uploading(self):
        _FakeAsyncClient.routes = {
            ("POST", "http://cluster-a/pins/bafy"): _FakeResponse(200, {"cid": "bafy"}),
        }
        result = await backend().ensure_replication(["bafy"], 2)
        assert result == {"bafy": "promotion_requested"}
        assert len(_FakeAsyncClient.calls) == 1
        assert _FakeAsyncClient.calls[0][2]["params"] == {
            "replication-min": 2,
            "replication-max": 2,
        }

    @pytest.mark.asyncio
    async def test_store_accepts_cluster_rest_lowercase_cid_response(self):
        _FakeAsyncClient.routes = {
            ("POST", "http://cluster-a/add"): _FakeResponse(
                200,
                [{"name": "probe.txt", "cid": "bafk-real", "size": 16, "allocations": ["peer-a"]}],
            ),
        }

        info = await backend().store(b"data")

        assert info.cid == "bafk-real"
        assert info.size == 16

    def test_replica_count_includes_only_pinned_states(self):
        instance = backend()
        replication, statuses = instance._pinned_distribution(
            {
                "peer_map": {
                    "one": {"peername": "site-a-storage-1", "status": "pinned"},
                    "two": {"peername": "site-a-storage-2", "status": "pinning"},
                    "three": {"peername": "site-b-storage-1", "status": "pin_error"},
                }
            }
        )
        assert replication.total_replicas == 1
        assert replication.pinning_replicas == 1
        assert replication.error_replicas == 1
        assert replication.assigned_replicas == 3
        assert statuses == {"pinned", "pinning", "pin_error"}

    @pytest.mark.asyncio
    async def test_store_round_robin_rotates_the_first_cluster_api(self):
        _FakeAsyncClient.routes = {
            ("POST", "http://cluster-a/add"): _FakeResponse(
                200, {"Hash": "bafy-a", "Size": "1"}
            ),
            ("POST", "http://cluster-b/add"): _FakeResponse(
                200, {"Hash": "bafy-b", "Size": "1"}
            ),
        }
        instance = backend()
        await instance.store(b"a")
        await instance.store(b"b")
        add_urls = [
            url
            for method, url, _ in _FakeAsyncClient.calls
            if method == "POST" and url.endswith("/add")
        ]
        assert add_urls == ["http://cluster-a/add", "http://cluster-b/add"]

    @pytest.mark.asyncio
    async def test_failed_cluster_api_cools_down_then_rejoins_round_robin(
        self, monkeypatch
    ):
        now = [100.0]
        monkeypatch.setattr("app.backends.ipfs_cluster.monotonic", lambda: now[0])
        request = httpx.Request("POST", "http://cluster-a/add")
        _FakeAsyncClient.routes = {
            ("POST", "http://cluster-a/add"): [
                httpx.ConnectError("down", request=request),
                _FakeResponse(200, {"Hash": "bafy-c", "Size": "1"}),
            ],
            ("POST", "http://cluster-b/add"): [
                _FakeResponse(200, {"Hash": "bafy-a", "Size": "1"}),
                _FakeResponse(200, {"Hash": "bafy-b", "Size": "1"}),
            ],
        }
        instance = backend(endpoint_cooldown_seconds=30)

        await instance.store(b"a")
        await instance.store(b"b")
        now[0] += 31
        await instance.store(b"c")

        add_urls = [
            url for method, url, _ in _FakeAsyncClient.calls if url.endswith("/add")
        ]
        assert add_urls == [
            "http://cluster-a/add",
            "http://cluster-b/add",
            "http://cluster-b/add",
            "http://cluster-a/add",
        ]

    @pytest.mark.asyncio
    async def test_reuses_and_closes_one_http_client(self):
        _FakeAsyncClient.routes = {
            ("POST", "http://ipfs-a/api/v0/cat"): _FakeResponse(
                200, content=b"payload"
            ),
            ("POST", "http://ipfs-b/api/v0/cat"): _FakeResponse(
                200, content=b"payload"
            ),
        }
        instance = backend()
        await instance.retrieve("one")
        await instance.retrieve("two")

        assert len(_FakeAsyncClient.instances) == 1
        assert not _FakeAsyncClient.instances[0].closed
        await instance.close()
        assert _FakeAsyncClient.instances[0].closed

    @pytest.mark.asyncio
    async def test_retrieve_fails_over_to_second_local_kubo(self):
        request = httpx.Request("POST", "http://ipfs-a/api/v0/cat")
        _FakeAsyncClient.routes = {
            ("POST", "http://ipfs-a/api/v0/cat"): httpx.ConnectError(
                "down", request=request
            ),
            ("POST", "http://ipfs-b/api/v0/cat"): _FakeResponse(
                200, content=b"payload"
            ),
        }

        assert await backend().retrieve("bafy") == b"payload"

    @pytest.mark.asyncio
    async def test_read_health_needs_only_one_local_kubo(self):
        _FakeAsyncClient.routes = {
            ("POST", "http://ipfs-a/api/v0/id"): _FakeResponse(503),
            ("POST", "http://ipfs-b/api/v0/id"): _FakeResponse(200, {"ID": "kubo"}),
        }
        instance = backend()

        assert await instance.read_health_check()
        assert instance.last_health["dimension"] == "read"

    @pytest.mark.asyncio
    async def test_write_health_requires_kubo_and_one_cluster_peer(self):
        _FakeAsyncClient.routes = {
            ("POST", "http://ipfs-a/api/v0/id"): _FakeResponse(200, {"ID": "kubo"}),
            ("GET", "http://cluster-a/peers"): _FakeResponse(
                200,
                [
                    {"id": "peer-a", "peername": "site-a-storage-1"},
                    {"id": "peer-b", "peername": "site-b-storage-1"},
                ],
            ),
        }
        instance = backend()

        assert await instance.write_health_check()
        assert instance.last_health["available_cluster_peers"] == 2

    @pytest.mark.asyncio
    async def test_write_health_fails_over_from_slow_cluster_peer(self):
        _FakeAsyncClient.routes = {
            ("POST", "http://ipfs-a/api/v0/id"): _FakeResponse(200, {"ID": "kubo"}),
            ("GET", "http://cluster-a/peers"): httpx.ReadTimeout("slow peer"),
            ("GET", "http://cluster-b/peers"): _FakeResponse(
                200, [{"id": "peer-b", "peername": "storage-b"}]
            ),
        }
        instance = backend()

        assert await instance.write_health_check()
        cluster_calls = [
            call for call in _FakeAsyncClient.calls if call[1].endswith("/peers")
        ]
        assert [call[1] for call in cluster_calls] == [
            "http://cluster-a/peers",
            "http://cluster-b/peers",
        ]
        assert all(call[2]["timeout"] <= 2.0 for call in cluster_calls)

    @pytest.mark.asyncio
    async def test_write_health_accepts_peers_without_site_labels(self):
        _FakeAsyncClient.routes = {
            ("POST", "http://ipfs-a/api/v0/id"): _FakeResponse(200),
            ("GET", "http://cluster-a/peers"): _FakeResponse(
                200,
                text=(
                    '{"id":"peer-a","peername":"site-a-storage-1"}\n'
                    '{"id":"peer-b","peername":"site-a-storage-2"}\n'
                ),
            ),
        }
        instance = backend()

        assert await instance.write_health_check()
        assert instance.last_health["available_cluster_peers"] == 2

    @pytest.mark.asyncio
    async def test_store_accepts_cluster_cid_json_object(self):
        _FakeAsyncClient.routes = {
            ("POST", "http://cluster-a/add"): _FakeResponse(
                200, {"cid": {"/": "bafy-cluster-cid"}, "size": 7}
            ),
        }
        info = await backend().store(b"content")
        assert info.cid == "bafy-cluster-cid"
        assert info.size == 7


@pytest.mark.asyncio
async def test_health_keeps_time_for_another_route_and_reuses_the_healthy_one():
    import asyncio

    calls = []

    async def transport(request):
        calls.append(request.url.host)
        if request.url.host.endswith("-a"):
            # Simulate DNS or a response that outlasts the HTTP phase timeout.
            await asyncio.sleep(5)
        payload = [{"id": "peer-b"}] if request.url.path == "/peers" else {"ID": "kubo-b"}
        return httpx.Response(200, json=payload)

    instance = backend(timeout=.4)
    async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as client:
        instance._client = client
        await instance._cluster_pool.failed("http://cluster-b")
        assert await asyncio.wait_for(instance.write_health_check(), 1)
        assert set(calls) == {"cluster-a", "cluster-b", "ipfs-a", "ipfs-b"}
        calls.clear()
        assert await instance.write_health_check(refresh=True)
        assert sorted(calls) == ["cluster-b", "ipfs-b"]


@pytest.mark.asyncio
async def test_health_does_not_reuse_old_success_when_all_endpoints_fail():
    online = True

    def transport(request):
        return httpx.Response(200, json=[{"id": "peer"}]) if online else httpx.Response(503)

    instance = backend()
    async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as client:
        instance._client = client
        assert await instance.write_health_check()
        online = False
        assert not await instance.write_health_check(refresh=True)
        assert instance.last_health["available_cluster_peers"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("duplicate", [False, True])
async def test_stalled_membership_uses_live_peer_identities(duplicate):
    import asyncio

    async def transport(request):
        if request.url.path == "/peers":
            await asyncio.sleep(5)
        if request.url.path == "/api/v0/id":
            return httpx.Response(200, json={"ID": "local-kubo"})
        if request.url.host == "cluster-b" and not duplicate:
            raise httpx.ConnectError("peer down", request=request)
        return httpx.Response(200, json={"id": request.url.host, "ipfs": {"id": "local-kubo"}})

    instance = backend(timeout=.2)
    async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as client:
        instance._client = client
        assert await instance.write_health_check() is (not duplicate)
        assert bool(instance.last_health["duplicate_ipfs_peer_ids"]) is duplicate


@pytest.mark.asyncio
@pytest.mark.parametrize("first_failure", ["write", "probe"])
async def test_probes_and_round_robin_writes_share_a_cooldown(monkeypatch, first_failure):
    import asyncio

    now = [0.0]
    monkeypatch.setattr("app.backends.ipfs_cluster.monotonic", lambda: now[0])
    calls = []

    async def transport(request):
        host, path = request.url.host, request.url.path
        calls.append((host, path))
        await asyncio.sleep(0)
        if host == "cluster-a" and now[0] < 30:
            raise httpx.ConnectError("offline", request=request)
        if path == "/peers":
            # The healthy peer is reachable even if global membership stalls.
            raise httpx.ReadTimeout("membership incomplete", request=request)
        if path == "/id":
            return httpx.Response(200, json={"id": host, "ipfs": {"id": host + "-kubo"}})
        return httpx.Response(200, json={"Hash": "bafy"})

    store = backend()
    async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as client:
        store._client = client
        if first_failure == "write":
            assert (await store.store(b"first")).cid == "bafy"
        else:
            assert await store.write_health_check(refresh=True)
        calls.clear()
        # Concurrent monitoring shares a live check even when bypassing the TTL.
        assert all(await asyncio.gather(*(store.write_health_check(refresh=True) for _ in range(4))))
        assert calls.count(("cluster-b", "/peers")) == 1
        assert calls.count(("cluster-b", "/id")) == 1
        for _ in range(3):
            await store.store(b"data")
        assert ("cluster-a", "/add") not in calls
        assert all(host != "cluster-a" for host, _ in calls)
        now[0] += 31
        calls.clear()
        for _ in range(2):
            await store.store(b"data")
        assert sorted(calls) == [("cluster-a", "/add"), ("cluster-b", "/add")]


@pytest.mark.asyncio
async def test_stalled_membership_then_healthy_alternative_informs_write():
    attempts = []
    def transport(request):
        if request.url.host == "cluster-a" and request.url.path == "/peers":
            raise httpx.ReadTimeout("membership unavailable", request=request)
        if request.url.path == "/add":
            attempts.append(request.url.host)
            return httpx.Response(200, json={"Hash": "bafy"})
        payload = [{"id": "peer-b"}] if request.url.path == "/peers" else {"ID": "kubo"}
        return httpx.Response(200, json=payload)

    store = backend()
    async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as client:
        store._client = client
        assert await store.write_health_check(refresh=True)
        await store.store(b"data")
        assert attempts == ["cluster-b"]

@pytest.mark.asyncio
async def test_ordered_uploads_share_cooldown_and_restore_priority(monkeypatch):
    from app.backends import ipfs_cluster
    t = 10.0
    monkeypatch.setattr(ipfs_cluster, "monotonic", lambda: t)
    order = ["http://c3", "http://c1", "http://c2"]
    store = backend(cluster_api_urls=sorted(order), add_order=order)
    down = set()
    calls = []

    def upload(req):
        calls.append(req.url.host)
        if req.url.host in down:
            return httpx.Response(503)
        return httpx.Response(200, json={"Hash": "bafy"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(upload)) as store._client:
        for failed, expected in [(set(), ["c3"]), ({"c3"}, ["c3", "c1"]),
                                 ({"c1"}, ["c1", "c2"]), (set(), ["c2"])]:
            down.update(failed)
            calls.clear()
            await store.store(b"example")
            assert calls == expected
        down.clear()
        t += 31
        calls.clear()
        await store.store(b"example")
        assert calls == ["c3"]


@pytest.mark.asyncio
async def test_lost_pin_response_reconciles_on_ordered_writer():
    calls = []
    record = {}

    def request(req):
        calls.append((req.url.host, req.url.path))
        if req.url.path == "/add":
            return httpx.Response(200, json={"Hash": "bafy"})
        if req.url.path == "/allocations/bafy":
            return httpx.Response(200 if record else 404, json=record)
        assert req.url.path == "/pins/bafy"
        record.update(metadata={"collection": "archive"})
        raise httpx.ReadTimeout("lost reply", request=req)

    store = backend(pin_everywhere=True, add_order=["http://cluster-b", "http://cluster-a"])
    async with httpx.AsyncClient(transport=httpx.MockTransport(request)) as store._client:
        assert (await store.store(b"example")).cid == "bafy"
    assert record["metadata"] == {"collection": "archive"}
    assert calls == [("cluster-b", path) for path in
                     ["/add", "/allocations/bafy", "/pins/bafy", "/allocations/bafy"]]


@pytest.mark.asyncio
@pytest.mark.parametrize("preferred", ["a", "b", None])
async def test_global_status_uses_add_order_or_rotates_without_it(preferred):
    urls = ["http://a", "http://b"]
    order = sorted(urls, reverse=preferred == "b") if preferred else None
    calls = []

    def cluster(request):
        assert not request.url.query
        calls.append(request.url.host)
        peers = {"a": {"status": "pinned"}, "b": {"status": "pinned"}}
        return httpx.Response(200, json={"cid": "cid", "peer_map": peers})

    store = IPFSClusterBackend(ipfs_api_urls=urls, cluster_api_urls=urls, add_order=order)
    async with httpx.AsyncClient(transport=httpx.MockTransport(cluster)) as client:
        store._client = client
        for _ in range(3):
            assert (await store.status("cid")).replication.total_replicas == 2
    assert calls == ([preferred] * 3 if preferred else ["a", "b", "a"])


@pytest.mark.asyncio
async def test_global_status_falls_back_and_returns_to_preferred_coordinator(monkeypatch):
    clock = 100
    monkeypatch.setattr("app.backends.ipfs_cluster.monotonic", lambda: clock)
    urls = ["http://a", "http://b"]
    calls = []

    def cluster(request):
        assert not request.url.query
        calls.append(request.url.host)
        if len(calls) == 1:
            return httpx.Response(503)
        peers = {"a": {"status": "pinning"}, "b": {"status": "pinned"}}
        return httpx.Response(200, json={"cid": "cid", "peer_map": peers})

    store = IPFSClusterBackend(ipfs_api_urls=urls, cluster_api_urls=urls, add_order=urls)
    async with httpx.AsyncClient(transport=httpx.MockTransport(cluster)) as client:
        store._client = client
        for clock in (100, 129, 131):
            result = await store.status("cid")
            assert result.replication.total_replicas == 1
            assert result.replication.pinning_replicas == 1
    assert calls == ["a", "b", "b", "a"]


@pytest.mark.asyncio
async def test_first_copy_fallback_does_not_change_global_durability():
    urls = ["http://a", "http://b"]
    calls = []
    def cluster(request):
        local = request.url.params.get("local") == "true"
        host = request.url.host
        calls.append((host, local))
        if local and host == "a":
            raise httpx.ConnectError("offline", request=request)
        peers = {"b": {"status": "pinned"}}
        if not local:
            peers["a"] = {"status": "pinning"}
        return httpx.Response(200, json={"cid": "cid", "peer_map": peers})
    backend = IPFSClusterBackend(ipfs_api_urls=urls, cluster_api_urls=urls, add_order=urls)
    async with httpx.AsyncClient(transport=httpx.MockTransport(cluster)) as client:
        backend._client = client
        assert (await backend.first_copy_status("cid")).replication.total_replicas == 1
        assert calls == [("a", True), ("b", True)]
        result = await backend.status("cid")
        assert result.replication.total_replicas == 1
        assert result.replication.pinning_replicas == 1
        assert calls[-1] == ("b", False)


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", [{"cid": "other", "peer_map": {"a": {"status": "pinned"}}},
                                  {"cid": "cid", "peer_map": {"a": {"status": "queued"}}}])
async def test_first_copy_requires_positive_evidence_for_requested_cid(bad):
    url = "http://a"
    def cluster(request):
        result = bad if request.url.params else {"cid": "cid", "peer_map": {"a": {"status":"pinning"}}}
        return httpx.Response(200, json=result)
    backend = IPFSClusterBackend(ipfs_api_urls=[url], cluster_api_urls=[url], add_order=[url])
    async with httpx.AsyncClient(transport=httpx.MockTransport(cluster)) as client:
        backend._client = client
        assert (await backend.first_copy_status("cid")).replication.total_replicas == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("global_peers", "second_local", "expected"),
    [
        (("a", "b"), {"b": {"status": "unpinned"}}, "unpinned"),
        (("a",), {"b": {"status": "unpinned"}}, "unknown"),
        ((), {"b": {"status": "unpinned"}}, "unknown"),
        (("a", "b"), {"b": {"status": "pinning"}}, "unknown"),
        (("a", "b"), {"a": {"status": "unpinned"}}, "unknown"),
        (("a", "b"), {"b": {"status": "unpinned", "error": "offline"}}, "unknown"),
        (("a", "b"), None, "unknown"),
    ],
)
async def test_unpinned_requires_local_confirmation_from_each_peer(
    global_peers, second_local, expected
):
    urls = ["http://a", "http://b"]

    def cluster(request):
        if request.url.params.get("local") != "true":
            peers = dict.fromkeys(global_peers, {"status": "unpinned"})
        elif request.url.host == "a":
            peers = {"a": {"status": "unpinned"}}
        elif second_local is None:
            return httpx.Response(503)
        else:
            peers = second_local
        return httpx.Response(200, json={"cid": "cid", "peer_map": peers})

    store = IPFSClusterBackend(ipfs_api_urls=urls, cluster_api_urls=urls)
    async with httpx.AsyncClient(transport=httpx.MockTransport(cluster)) as client:
        store._client = client
        result = await store.status("cid")
    assert result.status == expected


@pytest.mark.asyncio
async def test_missing_status_response_is_not_explicit_unpinned():
    urls = ["http://a", "http://b"]
    store = IPFSClusterBackend(ipfs_api_urls=urls, cluster_api_urls=urls)
    await store._cluster_pool.failed(urls[1])
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(404))
    ) as client:
        store._client = client
        with pytest.raises(StorageError) as error:
            await store.status("cid")
    assert not isinstance(error.value, ContentNotFoundError)
