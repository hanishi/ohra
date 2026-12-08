"""The cluster's remote watcher, Apache Pekko's ``ClusterRemoteWatcher``
(cluster/src/main/scala/org/apache/pekko/cluster/ClusterRemoteWatcher.scala), behavior by behavior:
members are watched without ``use_unsafe_remote_features_outside_cluster`` and never heartbeated,
a removed member is quarantined (at once if downed, else after ``quarantine_removed_node_after``)
and its watchees are ``Terminated``, a new incarnation quarantines the old one, a watch of a
removed node is answered at once, and a node that becomes a member is taken over. Pekko has no
spec of its own for the class; its cluster death-watch specs are ported in
``test_cluster_death_watch.py``."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack
from dataclasses import dataclass, replace
from typing import Any

import pytest

from ohra import (
    ActorContext,
    ActorSystem,
    Behavior,
    Behaviors,
    ManagementSettings,
    Signal,
    Terminated,
    remotable,
)
from ohra.cluster.core import Cluster, ClusterSettings, Down, Join, Leave
from ohra.remote import Address, RemoteSettings
from ohra.remote.remote_watcher import Stats
from ohra.signals import address_terminated
from ohra.stream import DONE, ActorSink, Keep, Source
from tests.remote.test_remote_death_watch import (
    SETTINGS,
    WatchIt,
    association,
    parent,
    prober,
    remote,
    remote_watcher_stats,
    spawn,
    stopped,
    watching,
)

from ..util import eventually, free_port
from .test_cluster import FAST, FAST_SHUTDOWN, all_up, crash, unreachable_ports
from .test_sbr_cluster import partition

UNSAFE = replace(SETTINGS, use_unsafe_remote_features_outside_cluster=True)


def member(
    port: int,
    seeds: list[int],
    remote: RemoteSettings = SETTINGS,
    name: str = "c",
    **settings: Any,
) -> ActorSystem[Any]:
    """A cluster node whose guardian spawns and stops children on request."""
    return ActorSystem(
        parent(),
        name,
        address=("127.0.0.1", port),
        cluster=ClusterSettings(
            seed_nodes=tuple(Address(name, "127.0.0.1", p) for p in seeds), **{**FAST, **settings}
        ),
        shutdown=FAST_SHUTDOWN,
        management=ManagementSettings(hostname="127.0.0.1", port=0),
        remote=remote,
    )


async def members(
    stack: AsyncExitStack, n: int, **settings: Any
) -> tuple[list[ActorSystem[Any]], list[int]]:
    """``n`` members, all Up."""
    ports = [free_port() for _ in range(n)]
    nodes = [await stack.enter_async_context(member(p, [ports[0]], **settings)) for p in ports]
    await eventually(lambda: all(all_up(m, n) for m in nodes), timeout=5)
    return nodes, ports


def address(port: int) -> Address:
    return Address("c", "127.0.0.1", port)


def signals(got: list[Terminated]) -> Behavior[Any]:
    """Watches on request and records each Terminated signal itself."""

    def on_message(ctx: ActorContext[Any], msg: Any) -> Behavior[Any]:
        if isinstance(msg, WatchIt):
            ctx.watch(msg.watchee)
        return Behaviors.same

    def on_signal(_: ActorContext[Any], sig: Signal) -> Behavior[Any]:
        if isinstance(sig, Terminated):
            got.append(sig)
        return Behaviors.same

    return Behaviors.receive(on_message).receive_signal(on_signal)


async def test_a_cluster_node_watches_a_members_actor_without_the_flag():
    async with AsyncExitStack() as stack:
        (a, b), _ = await members(stack, 2)
        events: list[object] = []
        watcher = await spawn(a, "watcher", prober(events))
        subject = await spawn(b, "subject")
        ref = remote(a, subject.path, subject.uid)
        watcher.tell(WatchIt(ref))
        await watching(a, Stats.counts(1, 0))
        await stopped(b, subject)
        await eventually(lambda: events == [ref])


async def test_members_are_not_heartbeated():
    async with AsyncExitStack() as stack:
        (a, b), _ = await members(stack, 2)
        watcher = await spawn(a, "watcher", prober([]))
        subject = await spawn(b, "subject")
        watcher.tell(WatchIt(remote(a, subject.path, subject.uid)))
        await watching(a, Stats.counts(1, 0))
        assert (await remote_watcher_stats(a)).watching_addresses == frozenset()


async def test_a_downed_member_terminates_its_watchees_and_is_quarantined_at_once(
    caplog: pytest.LogCaptureFixture,
):
    caplog.set_level(logging.WARNING, logger="ohra")
    async with AsyncExitStack() as stack:
        (a, b, c), (pa, pb, pc) = await members(stack, 3)
        got: list[Terminated] = []
        watcher = await spawn(a, "watcher", signals(got))
        subject = await spawn(b, "subject")
        ref = remote(a, subject.path, subject.uid)
        watcher.tell(WatchIt(ref))
        await watching(a, Stats.counts(1, 0))
        b_uid = Cluster(b).self_unique_address.uid
        partition(a, {pb})
        partition(c, {pb})
        partition(b, {pa, pc})
        await eventually(lambda: unreachable_ports(a) == {pb}, timeout=5)
        Cluster(a).manager.tell(Down(address(pb)))
        await eventually(lambda: [t.ref for t in got] == [ref], timeout=5)
        assert address_terminated(got[0])
        state = association(a, b).state
        assert state.is_quarantined(b_uid) and not state.quarantined_but_harmless(b_uid)
        assert "Reason: Cluster member removed, previous status [Down]" in caplog.text


async def left_unheard(
    stack: AsyncExitStack, **settings: Any
) -> tuple[ActorSystem[Any], ActorSystem[Any], int]:
    """a and b up; b leaves, and once a sees it Exiting a stops hearing from it, so b's shutdown
    flush cannot quarantine it first. Returns once a has removed b: a, b and b's old uid."""
    (a, b), (_, pb) = await members(stack, 2, **settings)
    b_uid = Cluster(b).self_unique_address.uid
    Cluster(b).manager.tell(Leave(address(pb)))
    await eventually(
        lambda: any(
            m.unique_address.port == pb and m.status == "exiting" for m in Cluster(a).state.members
        ),
        timeout=5,
    )
    partition(a, {pb})
    await eventually(lambda: all_up(a, 1), timeout=5)
    return a, b, b_uid


async def test_a_member_that_left_is_quarantined_after_quarantine_removed_node_after():
    async with AsyncExitStack() as stack:
        a, b, b_uid = await left_unheard(stack, quarantine_removed_node_after=0.5)
        assert not association(a, b).state.is_quarantined(b_uid)
        await eventually(lambda: association(a, b).state.is_quarantined(b_uid), timeout=3)
        assert association(a, b).state.quarantined_but_harmless(b_uid)


async def test_a_new_incarnation_quarantines_the_old_one_at_once(
    caplog: pytest.LogCaptureFixture,
):
    caplog.set_level(logging.INFO, logger="ohra")
    async with AsyncExitStack() as stack:
        (a, b, c), (_, pb, pc) = await members(stack, 3, quarantine_removed_node_after=30)
        b_uid = Cluster(b).self_unique_address.uid
        Cluster(b).manager.tell(Leave(address(pb)))
        await eventually(
            lambda: any(
                m.unique_address.port == pb and m.status == "exiting"
                for m in Cluster(a).state.members
            ),
            timeout=5,
        )
        # a never hears from that port again, so its association keeps b's uid: b's shutdown
        # flush does not quarantine it, and b2's handshake never completes with a
        partition(a, {pb})
        # c too: a c that still holds b as exiting refuses b2's join until b is removed, as
        # Pekko's does, and b2 joins only on a retry
        await eventually(lambda: all_up(a, 2) and all_up(c, 2), timeout=5)
        await asyncio.wait_for(b.when_terminated(), timeout=5)
        await stack.enter_async_context(member(pb, [pc], quarantine_removed_node_after=30))
        await eventually(lambda: association(a, b).state.is_quarantined(b_uid), timeout=5)
        assert association(a, b).state.quarantined_but_harmless(b_uid)
        # a's own record: c logs the same reason when it ignores the quarantine (b2's uid is
        # current there), and may log b_uid's association stopped for another reason
        assert any(
            f"having UID [{b_uid}] has been stopped" in r.getMessage()
            and r.getMessage().endswith("Reason: Cluster member removed, new incarnation joined")
            for r in caplog.records
        )


async def test_watching_a_removed_member_terminates_at_once():
    async with AsyncExitStack() as stack:
        (a, b), (_, pb) = await members(stack, 2)
        subject = await spawn(b, "subject")
        ref = remote(a, subject.path, subject.uid)
        await crash(b)
        await eventually(lambda: unreachable_ports(a) == {pb}, timeout=5)
        Cluster(a).manager.tell(Down(address(pb)))
        await eventually(lambda: all_up(a, 1), timeout=5)
        events: list[object] = []
        watcher = await spawn(a, "watcher", prober(events))
        watcher.tell(WatchIt(ref))
        await eventually(lambda: events == [ref])
        assert await remote_watcher_stats(a) == Stats.EMPTY


async def test_a_watch_of_a_non_member_without_the_flag_is_dropped(
    caplog: pytest.LogCaptureFixture,
):
    caplog.set_level(logging.WARNING)
    async with AsyncExitStack() as stack:
        (a,), _ = await members(stack, 1)
        r = await stack.enter_async_context(
            ActorSystem(parent(), "r", address=("127.0.0.1", free_port()), remote=SETTINGS)
        )
        subject = await spawn(r, "subject")
        watcher = await spawn(a, "watcher", prober([]))
        watcher.tell(WatchIt(remote(a, subject.path, subject.uid)))
        await eventually(lambda: "Dropped remote Watch: disabled for [" in caplog.text)
        assert await remote_watcher_stats(a) == Stats.EMPTY


async def test_a_sharding_path_may_be_watched_outside_the_cluster():
    async with AsyncExitStack() as stack:
        (a,), _ = await members(stack, 1)
        pr = free_port()
        r = await stack.enter_async_context(
            ActorSystem(parent(), "c", address=("127.0.0.1", pr), remote=SETTINGS)
        )
        partition(a, {pr})  # r's answer, a DeathWatchNotification for no actor, never arrives
        watcher = await spawn(a, "watcher", prober([]))
        root = r.path.removesuffix("/user")
        watcher.tell(WatchIt(remote(a, f"{root}/system/sharding/x", 7)))
        await watching(a, Stats.counts(1, 1))


async def test_the_cluster_takes_over_a_node_that_becomes_a_member():
    async with AsyncExitStack() as stack:
        pa, pc = free_port(), free_port()
        a = await stack.enter_async_context(member(pa, [pa], remote=UNSAFE))
        c = await stack.enter_async_context(member(pc, [], remote=UNSAFE))
        await eventually(lambda: all_up(a, 1), timeout=5)
        watcher = await spawn(a, "watcher", prober([]))
        subject = await spawn(c, "subject")
        watcher.tell(WatchIt(remote(a, subject.path, subject.uid)))
        await watching(a, Stats.counts(1, 1))
        Cluster(c).manager.tell(Join(address(pa)))
        await watching(a, Stats.counts(1, 0), timeout=5)


async def test_a_watch_made_while_the_member_is_joining_terminates_when_it_is_removed(
    caplog: pytest.LogCaptureFixture,
):
    caplog.set_level(logging.WARNING)
    async with AsyncExitStack() as stack:
        pa, pc = free_port(), free_port()
        a = await stack.enter_async_context(member(pa, [pa], min_nr_of_members=3))
        c = await stack.enter_async_context(member(pc, [pa], min_nr_of_members=3))
        await eventually(lambda: len(Cluster(a).state.members) == 2, timeout=5)
        events: list[object] = []
        watcher = await spawn(a, "watcher", prober(events))
        subject = await spawn(c, "subject")
        ref = remote(a, subject.path, subject.uid)
        watcher.tell(WatchIt(ref))
        await eventually(lambda: "Dropped remote Watch: disabled for [" in caplog.text)
        Cluster(a).manager.tell(Down(address(pc)))
        await eventually(lambda: events == [ref], timeout=5)


async def test_a_pending_delayed_quarantine_dies_with_the_watcher(
    caplog: pytest.LogCaptureFixture,
):
    async with AsyncExitStack() as stack:
        (a, b), (_, pb) = await members(stack, 2, quarantine_removed_node_after=1.0)
        Cluster(b).manager.tell(Leave(address(pb)))
        await eventually(lambda: all_up(a, 1), timeout=5)
        with caplog.at_level(logging.DEBUG, logger="ohra.dead_letters"):
            a.terminate()  # with b's delayed quarantine pending
            await a.when_terminated()
            await asyncio.sleep(1.2)  # past the delay: a timer that outlived its watcher fires
        assert "_DelayedQuarantine" not in caplog.text


async def test_the_watcher_does_not_unsubscribe_from_a_stopped_cluster(
    caplog: pytest.LogCaptureFixture,
):
    async with AsyncExitStack() as stack:
        (a,), _ = await members(stack, 1)
        with caplog.at_level(logging.DEBUG, logger="ohra.dead_letters"):
            a.terminate()
            await a.when_terminated()
        assert not [
            r
            for r in caplog.records
            if "Unsubscribe" in r.getMessage() and "/system/remote-watcher" in r.getMessage()
        ]


@remotable
@dataclass(frozen=True)
class MemberSinkDone:
    pass


async def test_actor_sink_on_a_cluster_node_completes_when_a_members_actor_stops():
    suspended = asyncio.Event()

    async def never() -> AsyncGenerator[int, None]:
        suspended.set()
        await asyncio.Event().wait()  # never set: suspended mid-pull
        yield 0

    async with AsyncExitStack() as stack:
        (a, b), _ = await members(stack, 2)
        subject = await spawn(b, "subject")
        sink = ActorSink.actor_ref(
            remote(a, subject.path, subject.uid), MemberSinkDone(), lambda e: e
        )
        done = Source.from_async_iterable(never).watch_termination(Keep.right).to(sink).run(a)
        await suspended.wait()
        await stopped(b, subject)
        assert await asyncio.wait_for(done, 3) is DONE
