"""Remote watch across a cluster, after Apache Pekko's cluster death-watch specs:

- ClusterDeathWatchSpec (cluster/src/multi-jvm/): "receive Terminated when watched node becomes
  Down/Removed", "not be able to watch an actor before node joins cluster, ClusterRemoteWatcher
  takes over from RemoteWatcher" and "get a terminated when trying to watch actor after node was
  downed". Not ported: "be able to shutdown system when using remote deployed actor on node that
  crash", since ohra has no remote deployment.
- ClusterDeathWatchNotificationSpec (cluster/src/test/): Terminated after ordinary messages, when
  the actor stops, when its system shuts down and when its node leaves.
- ClusterWatcherNoClusterWatcheeSpec (cluster/src/multi-jvm/): a cluster node watching a plain
  remoting node and the reverse, with and without ``use_unsafe_remote_features_outside_cluster``.
  Its classic-transport variants are not ported: ohra has no classic remoting.
- AttemptSysMsgRedeliverySpec (cluster/src/multi-jvm/): system messages are redelivered after a
  cut link heals.

Nodes run in one process at millisecond settings; a cut link is an inbound blackhole."""

from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack
from dataclasses import dataclass
from typing import Any

import pytest

from ohra import ActorContext, ActorRef, ActorSystem, Behavior, Behaviors, Signal, remotable
from ohra.cluster.core import Cluster, Down, Join, Leave
from ohra.remote.remote_watcher import Stats
from ohra.remote.throttler import Direction, Unthrottled
from ohra.signals import PostStop
from tests.remote.test_remote_death_watch import (
    SETTINGS,
    Stop,
    WatchIt,
    assert_cleanup,
    parent,
    prober,
    remote,
    remote_watcher_stats,
    settled,
    spawn,
    stopped,
    watching,
)

from ..util import eventually, free_port
from .test_cluster import all_up, unreachable_ports
from .test_cluster_remote_watcher import UNSAFE, address, member, members
from .test_sbr_cluster import partition


def cut_off(nodes: list[ActorSystem[Any]], ports: list[int], port: int) -> None:
    """Pekko's markNodeAsUnavailable, as a cut link: the node at ``port`` and the others stop
    hearing each other."""
    for node, p in zip(nodes, ports, strict=True):
        partition(node, {port} if p != port else set(ports) - {port})


# --- ClusterDeathWatchSpec -----------------------------------------------------------------------


async def test_receive_terminated_when_watched_node_becomes_down_removed():
    async with AsyncExitStack() as stack:
        nodes, ports = await members(stack, 4)
        first, second, third, _ = nodes
        subject2 = await spawn(second, "subject")
        subject3 = await spawn(third, "subject")
        path2 = remote(first, subject2.path, subject2.uid)
        path3 = remote(first, subject3.path, subject3.uid)
        events: list[object] = []
        observer = await spawn(first, "observer1", prober(events))
        observer.tell(WatchIt(path2))
        observer.tell(WatchIt(path3))
        await watching(first, Stats.counts(2, 0))
        cut_off(nodes, ports, ports[1])
        await eventually(lambda: ports[1] in unreachable_ports(first), timeout=5)
        await asyncio.sleep(0.3)  # Pekko's expectNoMessage: unreachable is not removed
        assert events == []
        Cluster(third).manager.tell(Down(address(ports[1])))
        await eventually(lambda: events == [path2], timeout=5)
        cut_off(nodes, ports, ports[2])
        await eventually(lambda: ports[2] in unreachable_ports(first), timeout=5)
        Cluster(first).manager.tell(Down(address(ports[2])))
        await eventually(lambda: events == [path2, path3], timeout=5)


async def test_cluster_remote_watcher_takes_over_from_remote_watcher_when_node_joins():
    async with AsyncExitStack() as stack:
        (first, fourth), (p1, p4) = await members(stack, 2)
        p5 = free_port()
        fifth = await stack.enter_async_context(member(p5, []))
        subject5 = await spawn(fifth, "subject5")
        ref5 = remote(first, subject5.path, subject5.uid)
        events: list[object] = []
        watcher = await spawn(first, "watcher", prober(events))
        watcher.tell(WatchIt(ref5))
        # fifth is not cluster member, watch is dropped
        await watching(first, Stats.EMPTY)
        Cluster(fifth).manager.tell(Join(address(p1)))
        await eventually(lambda: all(all_up(n, 3) for n in (first, fourth, fifth)), timeout=5)
        subject6 = await spawn(fifth, "subject6")
        ref6 = remote(first, subject6.path, subject6.uid)
        watcher.tell(WatchIt(ref6))
        await watching(first, Stats.counts(1, 0))
        stats = await remote_watcher_stats(first)
        assert (ref6, watcher) in stats.watching_refs
        assert (ref5, watcher) not in stats.watching_refs
        assert address(p5) not in stats.watching_addresses
        cut_off([first, fourth, fifth], [p1, p4, p5], p5)
        await eventually(lambda: p5 in unreachable_ports(fourth), timeout=5)
        Cluster(fourth).manager.tell(Down(address(p5)))
        # subject5 is not in the remote watcher's books: its Terminated comes from the watcher's
        # own subscription to AddressTerminated
        await eventually(lambda: set(events) == {ref5, ref6}, timeout=5)
        await assert_cleanup(first)


async def test_get_terminated_when_trying_to_watch_actor_after_node_was_downed():
    async with AsyncExitStack() as stack:
        nodes, ports = await members(stack, 2)
        first, second = nodes
        subject = await spawn(second, "subject6")
        ref = remote(first, subject.path, subject.uid)
        events: list[object] = []
        watcher = await spawn(first, "watcher", prober(events))
        watcher.tell(WatchIt(ref))
        await watching(first, Stats.counts(1, 0))
        cut_off(nodes, ports, ports[1])
        await eventually(lambda: ports[1] in unreachable_ports(first), timeout=5)
        Cluster(first).manager.tell(Down(address(ports[1])))
        await eventually(lambda: events == [ref], timeout=5)
        # the node is long gone (downed)
        watcher.tell(WatchIt(ref))
        await eventually(lambda: events == [ref, ref], timeout=5)


# --- ClusterDeathWatchNotificationSpec -----------------------------------------------------------

MESSAGES = [str(i) for i in range(1, 101)]


@remotable
@dataclass(frozen=True)
class SenderEcho:
    reply_to: ActorRef[str]
    text: str


def sender(receiver: ActorRef[str], send_on_stop: list[str]) -> Behavior[Any]:
    """Pekko's Sender: echoes, and sends ``send_on_stop`` to ``receiver`` in PostStop."""

    def on_message(_: ActorContext[Any], msg: Any) -> Behavior[Any]:
        if isinstance(msg, SenderEcho):
            msg.reply_to.tell(msg.text)
        return Behaviors.same

    def on_signal(_: ActorContext[Any], sig: Signal) -> Behavior[Any]:
        if sig is PostStop:
            for m in send_on_stop:
                receiver.tell(m)
        return Behaviors.same

    return Behaviors.receive(on_message).receive_signal(on_signal)


async def watched_sender(
    receiving: ActorSystem[Any], sending: ActorSystem[Any], name: str
) -> tuple[ActorRef[Any], ActorRef[Any], Any, list[object]]:
    """A Sender on ``sending`` and a receiver on ``receiving`` that watches it: the receiver, the
    sender as ``sending`` knows it, the sender as the receiver knows it, and what the receiver
    got."""
    events: list[object] = []
    receiver = await spawn(receiving, f"receiver-{name}", prober(events))
    sent = await spawn(
        sending, name, sender(remote(sending, receiver.path, receiver.uid), MESSAGES)
    )
    ref = remote(receiving, sent.path, sent.uid)
    receiver.tell(WatchIt(ref))
    return receiver, sent, ref, events


async def establish(
    receiving: ActorSystem[Any],
    receivers: list[ActorRef[Any]],
    refs: list[Any],
    logs: list[list[object]],
) -> None:
    """Pekko's "make it likely that the watch has been established", made certain: the remote
    watcher holds every watch, then each sender echoes."""
    await watching(receiving, Stats.counts(len(refs), 0))
    for receiver, ref, log, i in zip(receivers, refs, logs, range(len(refs)), strict=True):
        ref.tell(SenderEcho(receiver, f"echo{i}"))
        await eventually(lambda log=log, i=i: log == [f"echo{i}"])
        log.clear()


async def test_receive_terminated_after_ordinary_messages():
    async with AsyncExitStack() as stack:
        (system1, system2, _), _ = await members(stack, 3)
        receiver, sent, ref, events = await watched_sender(system1, system2, "sender")
        await establish(system1, [receiver], [ref], [events])
        system2.tell(Stop(sent))
        await eventually(lambda: len(events) == len(MESSAGES) + 1, timeout=5)
        assert events == [*MESSAGES, ref]


async def three_senders(
    system1: ActorSystem[Any], other: ActorSystem[Any]
) -> list[tuple[Any, list[object], ActorRef[Any]]]:
    made = [await watched_sender(system1, other, f"sender{i}") for i in (1, 2, 3)]
    await establish(system1, [m[0] for m in made], [m[2] for m in made], [m[3] for m in made])
    return [(ref, events, receiver) for receiver, _, ref, events in made]


async def all_terminated_after_messages(
    watched: list[tuple[Any, list[object], ActorRef[Any]]],
) -> None:
    for n, (ref, events, receiver) in enumerate(watched):
        await eventually(lambda events=events: len(events) >= len(MESSAGES) + 1, timeout=5)
        await settled(receiver, events, n)
        assert events.count(ref) == 1 and [e for e in events if e != ref] == MESSAGES
        assert events[-1] == ref  # after the messages


# A leaving or terminating member's own cluster daemon publishes every other member removed as it
# stops, so its actors drop their remote watchers and send no DeathWatchNotification: the watcher's
# Terminated comes from the leader removing the member, one leader tick after it confirmed
# exiting, as in Pekko. The order after the messages holds by that margin, Pekko's 1 s by default.
MARGIN = {"leader_actions_interval": 0.5}


async def test_receive_terminated_after_ordinary_messages_when_system_is_shutdown():
    async with AsyncExitStack() as stack:
        (system1, system2, _), _ = await members(stack, 3, **MARGIN)
        watched = await three_senders(system1, system2)
        system2.terminate()
        await all_terminated_after_messages(watched)


async def test_receive_terminated_after_ordinary_messages_when_system_is_leaving():
    async with AsyncExitStack() as stack:
        (system1, _, system3), (_, _, p3) = await members(stack, 3, **MARGIN)
        watched = await three_senders(system1, system3)
        Cluster(system1).manager.tell(Leave(address(p3)))
        await all_terminated_after_messages(watched)


# --- ClusterWatcherNoClusterWatcheeSpec ----------------------------------------------------------


async def clustered_and_remoting(
    stack: AsyncExitStack, use_unsafe: bool
) -> tuple[ActorSystem[Any], ActorSystem[Any]]:
    settings = UNSAFE if use_unsafe else SETTINGS
    pc = free_port()
    clustered = await stack.enter_async_context(member(pc, [pc], remote=settings))
    await eventually(lambda: all_up(clustered, 1), timeout=5)
    remoting = await stack.enter_async_context(
        ActorSystem(parent(), "c", address=("127.0.0.1", free_port()), remote=settings)
    )
    return clustered, remoting


@pytest.mark.parametrize("use_unsafe", [True, False])
async def test_watch_from_cluster_to_non_cluster_remoting_watchee(use_unsafe: bool):
    async with AsyncExitStack() as stack:
        clustered, remoting = await clustered_and_remoting(stack, use_unsafe)
        watchee = await spawn(remoting, "watchee")
        ref = remote(clustered, watchee.path, watchee.uid)
        events: list[object] = []
        watcher = await spawn(clustered, "watcher", prober(events))
        watcher.tell(WatchIt(ref))
        if use_unsafe:
            await watching(clustered, Stats.counts(1, 1))
            assert (await remote_watcher_stats(clustered)).watching_refs == {(ref, watcher)}
        await stopped(remoting, watchee)
        if use_unsafe:
            await eventually(lambda: events == [ref], timeout=2)
        else:
            await asyncio.sleep(0.5)  # Pekko's expectNoMessage
            assert events == []


@pytest.mark.parametrize("use_unsafe", [True, False])
async def test_watch_from_non_cluster_remoting_to_cluster_watchee(use_unsafe: bool):
    async with AsyncExitStack() as stack:
        clustered, remoting = await clustered_and_remoting(stack, use_unsafe)
        watchee = await spawn(clustered, "watchee2")
        ref = remote(remoting, watchee.path, watchee.uid)
        events: list[object] = []
        watcher = await spawn(remoting, "watcher2", prober(events))
        watcher.tell(WatchIt(ref))
        if use_unsafe:
            await watching(remoting, Stats.counts(1, 1))
            assert (await remote_watcher_stats(remoting)).watching_refs == {(ref, watcher)}
        await stopped(clustered, watchee)
        if use_unsafe:
            await eventually(lambda: events == [ref], timeout=2)
        else:
            await asyncio.sleep(0.5)  # Pekko's expectNoMessage
            assert events == []


# --- AttemptSysMsgRedeliverySpec ---------------------------------------------------------------


async def test_redeliver_system_message_after_inactivity():
    async with AsyncExitStack() as stack:
        (first, second, third), (p1, p2, _) = await members(stack, 3)
        echo1 = await spawn(first, "echo")
        echo2 = await spawn(second, "echo")
        await spawn(third, "echo")
        partition(first, {p2})
        partition(second, {p1})
        on_first: list[object] = []
        on_second: list[object] = []
        on_third: list[object] = []
        second_from_first = remote(first, echo2.path, echo2.uid)
        second_from_third = remote(third, echo2.path, echo2.uid)
        first_from_second = remote(second, echo1.path, echo1.uid)
        (await spawn(first, "w", prober(on_first))).tell(WatchIt(second_from_first))
        (await spawn(third, "w", prober(on_third))).tell(WatchIt(second_from_third))
        (await spawn(second, "w", prober(on_second))).tell(WatchIt(first_from_second))
        await watching(first, Stats.counts(1, 0))
        await watching(second, Stats.counts(1, 0))
        await watching(third, Stats.counts(1, 0))
        for node, port in ((first, p2), (second, p1)):
            assert node.remoting is not None and node.remoting.throttler is not None
            node.remoting.throttler.set_throttle(
                "127.0.0.1", port, Direction.RECEIVE, Unthrottled()
            )
        for node in (first, second, third):
            node.tell(Stop(node.resolve(f"{node.path}/echo")))
        await eventually(lambda: on_first == [second_from_first], timeout=10)
        await eventually(lambda: on_third == [second_from_third], timeout=10)
        await eventually(lambda: on_second == [first_from_second], timeout=10)
