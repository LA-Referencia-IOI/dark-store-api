"""Read the generated, minimal Store API endpoint document."""

from __future__ import annotations

import json
from pathlib import Path


class StorageTopologyError(ValueError):
    """Raised when the generated Store API endpoint document is invalid."""


def load_endpoints(topology_file: Path) -> dict[str, list[str]]:
    """Return a failover pool, without interpreting production topology."""
    try:
        document = json.loads(topology_file.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise StorageTopologyError(f"storage endpoint file not found: {topology_file}") from exc
    except json.JSONDecodeError as exc:
        raise StorageTopologyError(f"invalid storage endpoint JSON: {exc}") from exc
    if not isinstance(document, dict) or type(document.get("version")) is not int or document["version"] not in (1, 2):
        raise StorageTopologyError("storage endpoint document must use version 1 or 2")
    nodes = document.get("nodes")
    if not isinstance(nodes, list) or not nodes:
        raise StorageTopologyError("storage endpoint document must contain nodes")
    endpoints = {"ipfs": [], "cluster": []}
    clusters_by_id: dict[str, str] = {}
    for index, node in enumerate(nodes):
        if not isinstance(node, dict):
            raise StorageTopologyError(f"nodes[{index}] must be an object")
        node_id = node.get("id")
        ipfs_url = node.get("ipfs_api_url")
        cluster_url = node.get("cluster_api_url")
        if not isinstance(node_id, str) or not node_id or node_id in clusters_by_id:
            raise StorageTopologyError(f"nodes[{index}] has an invalid or duplicate id")
        if not isinstance(ipfs_url, str) or not ipfs_url.startswith(("http://", "https://")):
            raise StorageTopologyError(f"nodes[{index}].ipfs_api_url must be an HTTP URL")
        if not isinstance(cluster_url, str) or not cluster_url.startswith(("http://", "https://")):
            raise StorageTopologyError(f"nodes[{index}].cluster_api_url must be an HTTP URL")
        clusters_by_id[node_id] = cluster_url.rstrip("/")
        endpoints["ipfs"].append(ipfs_url.rstrip("/"))
        endpoints["cluster"].append(cluster_url.rstrip("/"))
    if document["version"] == 2:
        order = document.get("add_order")
        if (not isinstance(order, list) or not all(isinstance(item, str) for item in order)
                or len(order) != len(nodes) or set(order) != clusters_by_id.keys()):
            raise StorageTopologyError("add_order must list each catalog node exactly once")
        endpoints["add_order"] = [clusters_by_id[item] for item in order]
    elif "add_order" in document:
        raise StorageTopologyError("add_order requires storage endpoint document version 2")
    return endpoints
