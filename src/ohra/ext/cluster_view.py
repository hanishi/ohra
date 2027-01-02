"""A live page of the cluster for a FastAPI app: its pods, and how the sharded entities are spread
over them.

    app.include_router(
        cluster_view(actors, dependencies=[Depends(require_admin)]), prefix="/cluster"
    )

Then open ``/cluster/`` on any node. ``dependencies`` guard the page and its data, which name the
pods, their addresses and where each entity belongs; ``[]`` leaves them open to everyone. The view
is read-only. On Kubernetes, with ``KubernetesApiServiceDiscovery`` and a bootstrap in the
``ManagementSettings``, it also shows the pods' names and the pods that have not joined. Requires
the ``web`` extra.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import asdict
from pathlib import Path
from typing import Annotated, Any

from fastapi import APIRouter, HTTPException, Query, params
from fastapi.responses import FileResponse

from ..cluster.core import Cluster
from ..cluster.sharding import ClusterSharding, ClusterShardingStats, GetClusterShardingStats
from ..discovery import DiscoveryTimeoutError
from ..management.cluster_http import members_json
from ..management.http import HttpError
from ..management.kubernetes import KubernetesApiError, KubernetesApiServiceDiscovery, Pod
from ..patterns import AskTimeoutError, ask
from ..remote import Address
from ..system import ActorSystem
from .fastapi import Actors

type Counts = dict[str, dict[str, int]]
"""The number of entities by node and shard."""

PAGE = Path(__file__).with_name("cluster_view.html")

_QUERY_TIMEOUT = 2.0
_COUNTS_KEPT = 1.0
_PODS_KEPT = 5.0
_NO_PODS_KEPT = 60.0  # a missing permission is logged as a warning by each request
_FAILED_PODS_KEPT = 5.0  # the API has answered before, so it is likely to again


class _Shared[T]:
    """One answer for everyone who asks while it is good: ``fetch`` returns it with the seconds
    it is good for."""

    def __init__(self, fetch: Callable[[], Awaitable[tuple[T, float]]]) -> None:
        self._fetch = fetch
        self._kept: tuple[T, float] | None = None
        self._lock = asyncio.Lock()

    async def get(self) -> T:
        async with self._lock:
            if self._kept is None or time.monotonic() >= self._kept[1]:
                answer, seconds = await self._fetch()
                self._kept = (answer, time.monotonic() + seconds)
            return self._kept[0]


class _View:
    """What one running system's viewers share."""

    def __init__(self, system: ActorSystem[Any]) -> None:
        self.system = system
        self.cluster = Cluster(system)
        self.sharding = ClusterSharding(system)
        self.pods = _Shared(self._fetch_pods)
        self._pods_listed = False
        self._counts: dict[str, _Shared[Counts | None]] = {}

    def types(self) -> list[str]:
        return sorted(self.sharding._regions)  # pyright: ignore[reportPrivateUsage]

    async def counts(self, type_name: str) -> Counts | None:
        """Every node's entity counts, or None when they are not all known: a node that does not
        answer leaves ``GetClusterShardingStats`` empty."""
        shared = self._counts.get(type_name)
        if shared is None:
            shared = self._counts[type_name] = _Shared(lambda: self._fetch_counts(type_name))
        return await shared.get()

    async def _fetch_counts(self, type_name: str) -> tuple[Counts | None, float]:
        region = self.sharding._regions[type_name]  # pyright: ignore[reportPrivateUsage]
        try:
            stats: ClusterShardingStats = await ask(
                region,
                lambda reply_to: GetClusterShardingStats(_QUERY_TIMEOUT, reply_to),
                timeout=_QUERY_TIMEOUT + 1,
            )
        except AskTimeoutError:
            return None, _COUNTS_KEPT
        if not stats.regions or any(r.failed for r in stats.regions.values()):
            return None, _COUNTS_KEPT
        return {node.root: r.stats for node, r in stats.regions.items()}, _COUNTS_KEPT

    async def _fetch_pods(self) -> tuple[list[Pod] | None, float]:
        settings = self.system.management.settings
        discovery, bootstrap = settings.discovery, settings.bootstrap
        if not isinstance(discovery, KubernetesApiServiceDiscovery) or bootstrap is None:
            return None, _NO_PODS_KEPT
        try:
            pods = await discovery.pods(bootstrap.service_name, 3.0)
        except (KubernetesApiError, DiscoveryTimeoutError, HttpError, OSError, ValueError):
            return None, _FAILED_PODS_KEPT if self._pods_listed else _NO_PODS_KEPT
        self._pods_listed = True
        return pods, _PODS_KEPT

    async def pods_json(self) -> list[dict[str, object]] | None:
        """The pods with the member each one is, or None when this node's own pod is not among
        them: then the addresses do not tell which pods have joined."""
        pods = await self.pods.get()
        if pods is None or not any(_is_at(p, self.cluster.self_address) for p in pods):
            return None
        members = [m.address for m in self.cluster.state.members]
        return [
            {**asdict(p), "node": next((a.root for a in members if _is_at(p, a)), None)}
            for p in pods
        ]


def _is_at(pod: Pod, address: Address) -> bool:
    """By IP, or by the pod's DNS name, which starts with the IP written with dashes."""
    return pod.ip is not None and (
        address.host == pod.ip or address.host.startswith(pod.ip.replace(".", "-") + ".")
    )


def cluster_view(actors: Actors[Any], *, dependencies: Sequence[params.Depends]) -> APIRouter:
    """The router of the cluster's live page. ``dependencies`` guard every route of it: pass the
    app's login check, or ``[]`` to leave the page open."""
    router = APIRouter(dependencies=list(dependencies))
    current: _View | None = None

    def view() -> _View:
        nonlocal current
        system = actors.system
        if system.cluster is None:
            raise HTTPException(503, "the cluster view needs an ActorSystem with a cluster")
        if current is None or current.system is not system:  # the app's lifespan ran again
            current = _View(system)
        return current

    def chosen(v: _View, type_name: str | None) -> str | None:
        types = v.types()
        if type_name is None:
            return types[0] if types else None
        if type_name not in types:
            raise HTTPException(404, f"Entity type [{type_name}] is not started on this node")
        return type_name

    @router.get("/", include_in_schema=False)
    async def page() -> FileResponse:
        return FileResponse(PAGE, media_type="text/html")

    @router.get("/state")
    async def state(
        type_name: Annotated[str | None, Query(alias="type")] = None,
    ) -> dict[str, Any]:
        v = view()
        name = chosen(v, type_name)
        counts = await v.counts(name) if name is not None else None
        pods = await v.pods_json()
        members = members_json(v.cluster)
        return {
            "self": members["selfNode"],
            "members": members["members"],
            "unreachable": members["unreachable"],
            "leader": members["leader"],
            "oldest": members["oldest"],
            "pods": pods,
            "types": v.types(),
            "type": name,
            "counts": counts,
        }

    @router.get("/where")
    async def where(
        entity_id: Annotated[str, Query(alias="id", min_length=1)],
        type_name: Annotated[str | None, Query(alias="type")] = None,
    ) -> dict[str, Any]:
        v = view()
        name = chosen(v, type_name)
        if name is None:
            raise HTTPException(404, "No entity type is started on this node")
        entity = v.sharding._entities[name]  # pyright: ignore[reportPrivateUsage]
        try:
            shard = entity.extractor.shard_id(entity_id)
        except Exception as e:  # the app's own extractor, given any text
            raise HTTPException(422, f"Entity type [{name}] has no shard for this id") from e
        counts = await v.counts(name)
        node = next((n for n, shards in (counts or {}).items() if shard in shards), None)
        return {"shard": shard, "node": node, "known": counts is not None}

    return router
