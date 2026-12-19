"""Ported from Apache Pekko's ClusterShardingHealthCheckSpec (cluster-sharding/src/test/scala/org/
apache/pekko/cluster/sharding/ClusterShardingHealthCheckSpec.scala): the seven cases, with a
TestProbe standing in for the shard region, on a cluster node that has not joined, as the spec's
system. The node runs on ManualTime, so ``disabled_after`` and the ask timeout pass on its clock
where the Scala sleeps.

ohra's own tests after them:

- a name with no region on this node fails the check, and Management reports the failure;
- overlapping calls both complete, and a registration seen by one stays seen;
- the INFO line names only the regions still to register;
- on a real two-node cluster the check passes once the region has registered with its
  coordinator.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager

import pytest

from ohra import ActorSystem, Behaviors, ClusterShardingHealthCheck
from ohra import ClusterShardingHealthCheckSettings
from ohra.cluster import ClusterSettings, Join
from ohra.cluster.core import Cluster
from ohra.cluster.sharding.shard import GetShardRegionStatus, ShardRegionStatus
from ohra.management.health import HealthChecks, HealthCheckSettings
from ohra.testkit import ManualTime, TestProbe
from ohra.testkit.manual_time import ExplicitlyTriggeredScheduler

from ...util import free_port
from ..test_cluster import FAST, FAST_SHUTDOWN
from ..test_cluster_sharding import COUNTER, node, start
from .test_ddata_shard_coordinator import Node

LOGGER = "ohra.cluster.sharding.health_check"


def settings(
    *names: str, timeout: float = 1.0, disabled_after: float = 10.0
) -> ClusterShardingHealthCheckSettings:
    return ClusterShardingHealthCheckSettings(frozenset(names), timeout, disabled_after)


@asynccontextmanager
async def unjoined() -> AsyncGenerator[Node]:
    """A cluster node on ManualTime that has not joined a cluster."""
    async with ActorSystem(
        Behaviors.ignore,
        "c",
        address=("127.0.0.1", free_port()),
        cluster=ClusterSettings(**FAST),
        shutdown=FAST_SHUTDOWN,
        scheduler=ExplicitlyTriggeredScheduler(),
    ) as system:
        yield Node(system, ManualTime(system))


def probe_check(
    node: Node, s: ClusterShardingHealthCheckSettings
) -> tuple[ClusterShardingHealthCheck, TestProbe[GetShardRegionStatus]]:
    region: TestProbe[GetShardRegionStatus] = node.probe()
    return ClusterShardingHealthCheck(node.system, s, lambda _: region.ref), region


async def answer(region: TestProbe[GetShardRegionStatus], type_name: str, ok: bool) -> None:
    query = await region.expect_message_type(GetShardRegionStatus)
    query.reply_to.tell(ShardRegionStatus(type_name, ok))


# --- ClusterShardingHealthCheckSpec --------------------------------------------------------------


async def test_passes_if_no_checks_configured():
    async with unjoined() as n:
        check, _ = probe_check(n, settings())
        assert await check()


async def test_passes_if_all_regions_return_true():
    async with unjoined() as n:
        check, region = probe_check(n, settings("cat"))
        response = asyncio.ensure_future(check())
        await answer(region, "cat", True)
        assert await response


async def test_fails_if_all_regions_return_false():
    async with unjoined() as n:
        check, region = probe_check(n, settings("cat"))
        response = asyncio.ensure_future(check())
        await answer(region, "cat", False)
        assert not await response


async def test_fails_if_a_subset_of_regions_returns_false():
    async with unjoined() as n:
        check, region = probe_check(n, settings("cat", "dog"))
        response = asyncio.ensure_future(check())
        await answer(region, "cat", True)
        await answer(region, "dog", False)
        assert not await response


async def test_times_out(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.DEBUG, logger=LOGGER)
    async with unjoined() as n:
        assert n.manual is not None
        check, region = probe_check(n, settings("cat", timeout=0.1))
        response = asyncio.ensure_future(check())
        await region.expect_message_type(GetShardRegionStatus)
        # don't reply
        await n.manual.time_passes(0.1)
        assert not await response
        debug = [r for r in caplog.records if r.name == LOGGER]
        assert [(r.levelno, r.getMessage()) for r in debug] == [
            (logging.DEBUG, "Shard regions [cat] did not respond in time. Failing health check.")
        ]


async def test_always_passes_after_all_regions_have_reported_registered():
    async with unjoined() as n:
        check, region = probe_check(n, settings("cat"))
        response = asyncio.ensure_future(check())
        await answer(region, "cat", True)
        assert await response

        second = asyncio.ensure_future(check())
        await region.expect_no_message(0.1)
        assert await second


async def test_always_passes_after_disabled_after():
    """Review focus 3: the clock starts at the first call made while Up."""
    disabled_after = 0.1
    async with unjoined() as n:
        assert n.manual is not None
        check, region = probe_check(n, settings("cat", disabled_after=disabled_after))
        # first check will always be performed
        response1 = asyncio.ensure_future(check())
        await answer(region, "cat", False)
        assert not await response1

        await n.manual.time_passes(disabled_after + 0.1)

        # and it will not start the clock until member up
        response2 = asyncio.ensure_future(check())
        await answer(region, "cat", False)
        assert not await response2

        await n.manual.time_passes(disabled_after + 0.1)

        cluster = Cluster(n.system)
        cluster.manager.tell(Join(cluster.self_address))
        for _ in range(100):
            if cluster.self_member.status == "up":
                break
            await n.manual.time_passes(0.02)
        assert cluster.self_member.status == "up"

        # first check after member up will trigger start of clock
        response3 = asyncio.ensure_future(check())
        await answer(region, "cat", False)
        assert not await response3

        # still within disabled_after of it
        await n.manual.time_passes(disabled_after / 2)
        response4 = asyncio.ensure_future(check())
        await answer(region, "cat", False)
        assert not await response4

        await n.manual.time_passes(disabled_after / 2 + 0.1)

        # and now it has exceeded the disabled-after duration
        response5 = asyncio.ensure_future(check())
        await region.expect_no_message(0.1)
        assert await response5


# --- ohra's own ----------------------------------------------------------------------------------


async def test_a_name_without_a_region_on_this_node_fails_the_check():
    """Review focus 1: the default lookup raises, as Pekko's ``shardRegion(name)`` throws, and
    Management turns that into a failed readiness check."""
    async with unjoined() as n:
        check = ClusterShardingHealthCheck(n.system, settings("cat"))
        with pytest.raises(LookupError):
            await check()
        health = HealthChecks(HealthCheckSettings())
        health.add_readiness_check("sharding", check)
        reason = await health.ready()
        assert reason is not None and reason.startswith("Check [sharding] failed:")


async def test_overlapping_calls_keep_a_registration_seen_by_one():
    """Review focus 2: two probes in flight at once; the one that sees the region registered
    makes every later call pass, though the other saw it unregistered."""
    async with unjoined() as n:
        check, region = probe_check(n, settings("cat"))
        first = asyncio.ensure_future(check())
        second = asyncio.ensure_future(check())
        await answer(region, "cat", True)
        await answer(region, "cat", False)
        assert await first
        assert not await second

        third = asyncio.ensure_future(check())
        await region.expect_no_message(0.1)
        assert await third


async def test_logs_the_regions_still_to_register(caplog: pytest.LogCaptureFixture):
    """Review focus 4."""
    caplog.set_level(logging.INFO, logger=LOGGER)
    async with unjoined() as n:
        check, region = probe_check(n, settings("cat", "dog"))
        response = asyncio.ensure_future(check())
        await answer(region, "cat", True)
        await answer(region, "dog", False)
        assert not await response
        logged = [r for r in caplog.records if r.name == LOGGER]
        assert [(r.levelno, r.getMessage()) for r in logged] == [
            (
                logging.INFO,
                "Not all shard regions have registered with coordinator. Still to register: [dog]",
            )
        ]


async def test_passes_once_the_region_has_registered_with_the_coordinator():
    """Review focus 5: two real nodes with sharding started; the second's check fails before it
    has joined and passes once its region has registered with the coordinator singleton."""
    p1, p2 = free_port(), free_port()
    async with AsyncExitStack() as stack:
        first = await stack.enter_async_context(node(p1, [p1]))
        start(first)
        second = await stack.enter_async_context(node(p2, [p1]))
        start(second)
        checks = [ClusterShardingHealthCheck(n, settings(COUNTER.name)) for n in (first, second)]
        assert Cluster(second).self_member.status in ("removed", "joining")
        assert not await checks[1]()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 5
        while not all([await c() for c in checks]):
            assert loop.time() < deadline, "the regions did not register in time"
            await asyncio.sleep(0.02)


def test_settings_have_pekkos_defaults_and_reject_non_positive_durations():
    assert ClusterShardingHealthCheckSettings() == ClusterShardingHealthCheckSettings(
        frozenset(), 5.0, 10.0
    )
    with pytest.raises(ValueError):
        ClusterShardingHealthCheckSettings(timeout=0)
    with pytest.raises(ValueError):
        ClusterShardingHealthCheckSettings(disabled_after=-1)
