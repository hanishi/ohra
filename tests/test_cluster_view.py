"""ohra.ext.cluster_view: the members, the pods and the entity counts behind a FastAPI router, and
the page that draws them."""

from __future__ import annotations

import asyncio
import shutil
import subprocess
from contextlib import AsyncExitStack
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

fastapi = pytest.importorskip("fastapi")
httpx = pytest.importorskip("httpx")

from fastapi import Depends, FastAPI, HTTPException  # noqa: E402
from httpx import ASGITransport, AsyncClient  # noqa: E402

from ohra import (  # noqa: E402
    ActorSystem,
    Behaviors,
    ClusterBootstrapSettings,
    ClusterSharding,
    Entity,
    KubernetesApiServiceDiscovery,
    Management,
    ManagementSettings,
    ask,
)
from ohra.cluster.sharding import (  # noqa: E402
    ClusterShardingStats,
    HashCodeMessageExtractor,
    ShardRegionStats,
    shard_id_of,
)
from ohra.ext.cluster_view import PAGE, cluster_view  # noqa: E402
from ohra.management.kubernetes import KubernetesApiError, Pod  # noqa: E402
from ohra.ref import FunctionRef  # noqa: E402

from .cluster.test_cluster import all_up, unreachable_ports  # noqa: E402
from .cluster.test_cluster_sharding import (  # noqa: E402
    COUNTER,
    FAST_SHARDING,
    Count,
    counter,
    crash,
    hosted,
    node,
    ref,
    start,
)
from .util import eventually, free_port  # noqa: E402


def refuse() -> None:
    raise HTTPException(401)


def client(system: ActorSystem[Any], *dependencies: Any) -> AsyncClient:
    """The view mounted as an app mounts it, without the app's lifespan: the test owns the node."""
    app = FastAPI()
    actors = cast(Any, SimpleNamespace(system=system))
    app.include_router(cluster_view(actors, dependencies=dependencies), prefix="/cluster")
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")


def root(port: int) -> str:
    return f"ohra://c@127.0.0.1:{port}"


async def state(http: AsyncClient, **params: str) -> dict[str, Any]:
    response = await http.get("/cluster/state", params=params)
    assert response.status_code == 200
    return response.json()


async def two_nodes(
    stack: AsyncExitStack[Any], exiting_timeout: float = 2.0
) -> tuple[ActorSystem[Any], ActorSystem[Any]]:
    p1, p2 = free_port(), free_port()
    a, b = [await stack.enter_async_context(node(p, [p1], exiting_timeout)) for p in (p1, p2)]
    await eventually(lambda: all_up(a, 2) and all_up(b, 2), timeout=5)
    return a, b


async def count(system: ActorSystem[Any], ids: list[str]) -> None:
    await asyncio.gather(*(ask(ref(system, i), lambda r: Count(1, r), timeout=5) for i in ids))


async def test_state_counts_the_entities_of_every_node():
    async with AsyncExitStack() as stack:
        a, b = await two_nodes(stack)
        start(a), start(b)
        await count(a, [f"e{i}" for i in range(40)])
        async with client(a) as http:
            doc = await state(http)
        nodes = {a.cluster.self_address.root, b.cluster.self_address.root}  # type: ignore[union-attr]
        assert doc["self"] == a.cluster.self_address.root  # type: ignore[union-attr]
        assert {m["node"] for m in doc["members"]} == nodes == set(doc["counts"])
        assert sum(n for shards in doc["counts"].values() for n in shards.values()) == 40
        assert (doc["types"], doc["type"]) == (["Counter"], "Counter")
        assert doc["unreachable"] == [] and doc["leader"] in nodes and doc["oldest"] in nodes
        assert doc["pods"] is None  # no Kubernetes discovery


async def test_where_agrees_with_where_the_entity_runs():
    async with AsyncExitStack() as stack:
        a, b = await two_nodes(stack)
        regions = {n.cluster.self_address.root: start(n) for n in (a, b)}  # type: ignore[union-attr]
        ids = [f"e{i}" for i in range(10)]
        await count(a, ids)
        running = {i: n for n, region in regions.items() for i in await hosted(region)}
        async with client(a) as http:
            for i in ids:
                answer = (await http.get("/cluster/where", params={"id": i})).json()
                assert answer == {"shard": shard_id_of(i, 10), "node": running[i], "known": True}


class ByMatch(HashCodeMessageExtractor[Count]):
    def shard_id(self, entity_id: str) -> str:
        match, _player = entity_id.split("-")
        return match


async def test_where_uses_the_types_own_extractor():
    p = free_port()
    async with node(p, [p]) as a:
        await eventually(lambda: all_up(a, 1), timeout=5)
        ClusterSharding(a).init(
            Entity(COUNTER, counter)
            .with_settings(FAST_SHARDING)
            .with_message_extractor(ByMatch(10))
        )
        async with client(a) as http:
            answer = await http.get("/cluster/where", params={"type": "Counter", "id": "m7-p1"})
            assert answer.json()["shard"] == "m7"
            # an id half typed, which this extractor cannot split
            assert (await http.get("/cluster/where", params={"id": "m7"})).status_code == 422


async def test_where_takes_any_text_as_an_id():
    p = free_port()
    async with node(p, [p]) as a:
        await eventually(lambda: all_up(a, 1), timeout=5)
        start(a)
        async with client(a) as http:
            for i in ("a/b c", "カート", "%2F&id=x"):
                answer = (await http.get("/cluster/where", params={"id": i})).json()
                assert answer["shard"] == shard_id_of(i, 10)
            assert (await http.get("/cluster/where", params={"id": ""})).status_code == 422


async def test_a_node_that_does_not_answer_makes_the_counts_unknown(
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr("ohra.ext.cluster_view._QUERY_TIMEOUT", 0.2)
    async with AsyncExitStack() as stack:
        a, b = await two_nodes(stack, 0.3)
        start(a), start(b)
        await count(a, [f"e{i}" for i in range(20)])
        port = b.cluster.self_address.port  # type: ignore[union-attr]
        await crash(b)
        await eventually(lambda: unreachable_ports(a) == {port}, timeout=5)
        async with client(a) as http:
            doc = await state(http)
            assert doc["counts"] is None  # not zeros
            assert [u["node"] for u in doc["unreachable"]] == [root(port)]
            answer = (await http.get("/cluster/where", params={"id": "e1"})).json()
            assert answer == {"shard": shard_id_of("e1", 10), "node": None, "known": False}


async def test_a_shard_that_does_not_answer_makes_the_counts_unknown():
    p = free_port()
    async with node(p, [p]) as a:
        await eventually(lambda: all_up(a, 1), timeout=5)
        start(a)
        stats = ShardRegionStats({"1": 3}, frozenset({"2"}))
        answer_with(a, ClusterShardingStats({a.cluster.self_address: stats}))  # type: ignore[union-attr]
        async with client(a) as http:
            assert (await state(http))["counts"] is None


async def test_a_member_without_the_type_has_no_counts():
    """Only the nodes with the role host the type, and the other does not start it."""
    p1, p2 = free_port(), free_port()
    async with node(p1, [p1], roles=frozenset({"shop"})) as a, node(p2, [p1]) as b:
        await eventually(lambda: all_up(a, 2) and all_up(b, 2), timeout=5)
        ClusterSharding(a).init(
            Entity(COUNTER, counter).with_settings(FAST_SHARDING).with_role("shop")
        )
        await count(a, ["x"])
        async with client(a) as http:
            doc = await state(http)
        assert len(doc["members"]) == 2
        assert set(doc["counts"]) == {root(p1)}


async def test_state_before_any_type_is_started():
    p = free_port()
    async with node(p, [p]) as a, client(a) as http:
        await eventually(lambda: all_up(a, 1), timeout=5)
        doc = await state(http)
        assert (doc["types"], doc["type"], doc["counts"]) == ([], None, None)
        assert [m["node"] for m in doc["members"]] == [root(p)]


async def test_an_unknown_type_is_404():
    p = free_port()
    async with node(p, [p]) as a, client(a) as http:
        start(a)
        assert (await http.get("/cluster/state?type=Nope")).status_code == 404
        assert (await http.get("/cluster/where?type=Nope&id=x")).status_code == 404


async def test_dependencies_guard_the_data():
    p = free_port()
    async with node(p, [p]) as a, client(a, Depends(refuse)) as http:
        start(a)
        assert (await http.get("/cluster/state")).status_code == 401
        assert (await http.get("/cluster/where?id=x")).status_code == 401


def test_dependencies_must_be_given():
    with pytest.raises(TypeError, match="dependencies"):
        cast(Any, cluster_view)(SimpleNamespace(system=None))


async def test_a_system_without_a_cluster_is_503():
    async with ActorSystem(Behaviors.empty, "alone") as system, client(system) as http:
        for path in ("state", "where?id=x"):
            response = await http.get(f"/cluster/{path}")
            assert response.status_code == 503
            assert "ActorSystem with a cluster" in response.json()["detail"]


def answer_with(system: ActorSystem[Any], stats: ClusterShardingStats) -> list[Any]:
    """Stands in for the region, and returns the questions it gets."""
    asked: list[Any] = []

    def answer(msg: Any) -> None:
        asked.append(msg)
        msg.reply_to.tell(stats)

    ClusterSharding(system)._regions["Counter"] = FunctionRef("region", answer)
    return asked


async def test_viewers_share_one_answer():
    p = free_port()
    async with node(p, [p]) as a, client(a) as http:
        await eventually(lambda: all_up(a, 1), timeout=5)
        start(a)
        me = a.cluster.self_address  # type: ignore[union-attr]
        asked = answer_with(a, ClusterShardingStats({me: ShardRegionStats({"1": 3})}))
        docs = await asyncio.gather(*(state(http) for _ in range(5)))
        assert [d["counts"] for d in docs] == [{root(p): {"1": 3}}] * 5
        assert len(asked) == 1


def on_kubernetes(port: int) -> ActorSystem[Any]:
    return node(
        port,
        [port],
        management=ManagementSettings(
            hostname="127.0.0.1",
            port=0,
            discovery=KubernetesApiServiceDiscovery(),
            bootstrap=ClusterBootstrapSettings(service_name="shop"),
        ),
    )


def pod(name: str, ip: str | None) -> Pod:
    return Pod(name, ip, "Running", True, 0, None, "m1", False)


async def test_pods_are_matched_to_members(monkeypatch: pytest.MonkeyPatch):
    asked: list[str] = []

    async def pods(_self: Any, service_name: str, timeout: float) -> list[Pod]:
        asked.append(service_name)
        return [pod("in", "127.0.0.1"), pod("out", "10.9.9.9"), pod("new", None)]

    monkeypatch.setattr(KubernetesApiServiceDiscovery, "pods", pods)
    p = free_port()
    async with on_kubernetes(p) as a, client(a) as http:
        await eventually(lambda: all_up(a, 1), timeout=5)
        found = (await state(http))["pods"]
        assert [(x["name"], x["node"]) for x in found] == [
            ("in", root(p)),
            ("out", None),
            ("new", None),
        ]
        assert found[0]["ready"] is True and found[0]["machine"] == "m1"
        await state(http)
        assert asked == ["shop"]  # kept for a few seconds
        assert Management(a).uri is None  # the view needs no management endpoint


@pytest.mark.parametrize("case", ["refused", "no certificate", "no pod here"])
async def test_pods_are_left_out_when_they_cannot_be_trusted(
    case: str, monkeypatch: pytest.MonkeyPatch
):
    async def pods(_self: Any, service_name: str, timeout: float) -> list[Pod]:
        if case == "refused":
            raise KubernetesApiError("Forbidden")
        if case == "no certificate":
            raise FileNotFoundError("ca.crt")
        return [pod("out", "10.9.9.9")]

    monkeypatch.setattr(KubernetesApiServiceDiscovery, "pods", pods)
    p = free_port()
    async with on_kubernetes(p) as a, client(a) as http:
        await eventually(lambda: all_up(a, 1), timeout=5)
        assert (await state(http))["pods"] is None


async def test_the_pods_come_back_soon_after_one_failed_request(monkeypatch: pytest.MonkeyPatch):
    answers: list[Any] = [[pod("in", "127.0.0.1")], KubernetesApiError("Unable to reach"), None]
    answers[2] = answers[0]

    async def pods(_self: Any, service_name: str, timeout: float) -> list[Pod]:
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(KubernetesApiServiceDiscovery, "pods", pods)
    monkeypatch.setattr("ohra.ext.cluster_view._PODS_KEPT", 0.0)
    monkeypatch.setattr("ohra.ext.cluster_view._FAILED_PODS_KEPT", 0.0)
    p = free_port()
    async with on_kubernetes(p) as a, client(a) as http:
        await eventually(lambda: all_up(a, 1), timeout=5)
        seen = [(await state(http))["pods"] is not None for _ in range(3)]
        assert seen == [True, False, True]


# --- the page ------------------------------------------------------------------------------------


@pytest.mark.skipif(shutil.which("node") is None, reason="needs node")
def test_the_page_functions():
    root_dir = Path(__file__).resolve().parents[1]
    subprocess.run(["node", "tests/cluster_view_check.mjs"], check=True, cwd=root_dir)


async def test_the_page_is_served_behind_the_dependencies():
    system = cast(Any, None)  # the page itself needs no cluster
    async with client(system) as http:
        response = await http.get("/cluster/")
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/html")
        assert response.text == PAGE.read_text(encoding="utf-8")
        bare = await http.get("/cluster")  # its data is found relative to the slash
        assert bare.status_code == 307 and bare.headers["location"].endswith("/cluster/")
    async with client(system, Depends(refuse)) as http:
        assert (await http.get("/cluster/")).status_code == 401


def test_the_page_stands_alone():
    """No other host, no absolute path (the app may be behind a prefix), and no HTML made from
    data."""
    page = PAGE.read_text(encoding="utf-8")
    for banned in (
        "http:", "https:", 'fetch("/', "fetch('/", "fetch(`/",
        "innerHTML", "outerHTML", "insertAdjacentHTML", "document.write",
    ):  # fmt: skip
        assert banned not in page
