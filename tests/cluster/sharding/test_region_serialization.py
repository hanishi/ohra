"""A message the sharding region forwards to another node that cannot be serialized is logged and
dropped, as Apache Pekko's Artery Encoder (Codecs.scala) does, and the region goes on: its hosted
shards and its buffers are not disturbed. No Apache Pekko spec covers it, as a Pekko tell never
throws."""

from __future__ import annotations

import logging
from contextlib import AsyncExitStack
from dataclasses import dataclass
from unittest.mock import patch

import pytest

from ohra import (
    ActorContext,
    ActorRef,
    Behavior,
    Behaviors,
    ClusterSharding,
    Entity,
    EntityContext,
    EntityTypeKey,
    ShardingEnvelope,
    remotable,
)
from ohra.eventstream import Dropped, EventStream
from ohra.remote import remoting as remoting_module
from ohra.testkit import TestProbe

from ...util import eventually, free_port
from ..test_cluster import all_up
from ..test_cluster_sharding import FAST_SHARDING, Count, hosted, node
from .delivery.support import Node
from .delivery.test_reliable_delivery_sharding import logged


@dataclass(frozen=True)
class Bad:
    """Not ``@remotable``: it cannot cross to node 2."""

    text: str


@remotable
@dataclass(frozen=True)
class Big:
    text: str


type Msg = Count | Bad | Big

KEY = EntityTypeKey[Msg]("SerializationCounter")
ROLE = "host"
RESTARTED = r"restarting after"  # SerializationError or OversizedPayloadError
FAILED = r"Failed to serialize message \[ShardingEnvelope\]\."


def counter(_entity: EntityContext[Msg]) -> Behavior[Msg]:
    """Replies to a ``Count`` with its running total; ignores the rest."""

    def active(total: int) -> Behavior[Msg]:
        @Behaviors.receive
        def on_message(_ctx: ActorContext[Msg], msg: Msg) -> Behavior[Msg]:
            match msg:
                case Count(n, reply_to):
                    reply_to.tell(total + n)
                    return active(total + n)
                case Bad() | Big():
                    return Behaviors.same

        return on_message

    return active(0)


async def two_nodes(
    stack: AsyncExitStack, proxy: bool
) -> tuple[Node, list[ActorRef[ShardingEnvelope[Msg]]]]:
    """Two nodes, up, with sharding started on both. With ``proxy``, only node 2 hosts entities
    and node 1 runs a proxy region; without, both host them."""
    port1, port2 = free_port(), free_port()
    roles = frozenset({ROLE})
    systems = [
        await stack.enter_async_context(
            node(port1, [port1], roles=frozenset() if proxy else roles)
        ),
        await stack.enter_async_context(node(port2, [port1], roles=roles)),
    ]
    settings = FAST_SHARDING.with_role(ROLE)
    regions: list[ActorRef[ShardingEnvelope[Msg]]] = [
        ClusterSharding(s).init(Entity(KEY, counter).with_settings(settings)) for s in systems
    ]
    await eventually(lambda: all(all_up(s, 2) for s in systems), timeout=10)
    return Node(systems[0]), regions


async def test_a_message_that_cannot_be_serialized_for_another_node_is_logged_and_dropped(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="ohra.actor")
    async with AsyncExitStack() as stack:
        node1, regions = await two_nodes(stack, proxy=True)
        replies: TestProbe[int] = node1.create_test_probe()
        regions[0].tell(ShardingEnvelope("a", Count(1, replies.ref)))
        await replies.expect_message(1, 5.0)

        regions[0].tell(ShardingEnvelope("a", Bad("cannot cross")))
        await eventually(lambda: logged(caplog, FAILED) == 1, 5.0)

        regions[0].tell(ShardingEnvelope("a", Count(1, replies.ref)))
        await replies.expect_message(2, 5.0)
        assert logged(caplog, RESTARTED) == 0


async def test_the_entities_hosted_on_the_senders_node_keep_running(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="ohra.actor")
    async with AsyncExitStack() as stack:
        node1, regions = await two_nodes(stack, proxy=False)
        replies: TestProbe[int] = node1.create_test_probe()

        # a first Count to entities until one is on each node
        on_node: dict[int, str] = {}
        for n in range(20):
            entity_id = f"entity-{n}"
            regions[0].tell(ShardingEnvelope(entity_id, Count(1, replies.ref)))
            await replies.expect_message(1, 5.0)
            i = 0 if entity_id in await hosted(regions[0]) else 1
            on_node.setdefault(i, entity_id)
            if len(on_node) == 2:
                break
        local, remote = on_node[0], on_node[1]

        regions[0].tell(ShardingEnvelope(remote, Bad("cannot cross")))
        await eventually(lambda: logged(caplog, FAILED) == 1, 5.0)

        # the local entity was not restarted: its total goes on from 1
        regions[0].tell(ShardingEnvelope(local, Count(1, replies.ref)))
        await replies.expect_message(2, 5.0)
        assert logged(caplog, RESTARTED) == 0


async def test_a_buffered_message_that_cannot_be_serialized_does_not_lose_the_others(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="ohra.actor")
    async with AsyncExitStack() as stack:
        node1, regions = await two_nodes(stack, proxy=True)
        replies: TestProbe[int] = node1.create_test_probe()

        # node 1's region does not know the shard's home yet: all three are buffered, and sent
        # to node 2 together when the home arrives
        regions[0].tell(ShardingEnvelope("b", Count(1, replies.ref)))
        regions[0].tell(ShardingEnvelope("b", Bad("cannot cross")))
        regions[0].tell(ShardingEnvelope("b", Count(10, replies.ref)))

        await replies.expect_message(1, 5.0)
        await replies.expect_message(11, 5.0)
        assert logged(caplog, FAILED) == 1
        assert logged(caplog, RESTARTED) == 0


async def test_an_oversized_message_for_another_node_is_dropped(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="ohra.actor")
    async with AsyncExitStack() as stack:
        node1, regions = await two_nodes(stack, proxy=True)
        replies: TestProbe[int] = node1.create_test_probe()
        regions[0].tell(ShardingEnvelope("c", Count(1, replies.ref)))
        await replies.expect_message(1, 5.0)
        dropped: TestProbe[Dropped] = node1.create_test_probe()
        node1.system.event_stream.tell(EventStream.Subscribe(Dropped, dropped.ref))

        big = ShardingEnvelope[Msg]("c", Big("x" * 2**17))
        with patch.object(remoting_module, "MAX_FRAME", 2**16):
            regions[0].tell(big)
            d = await dropped.receive_message(5.0)
        assert (d.message, d.reason) == (
            big,
            f"Discarding oversized payload sent to {d.recipient}: max allowed size {2**16} "
            "bytes. Message type [ShardingEnvelope].",
        )
        assert logged(caplog, r"Failed to serialize oversized message \[ShardingEnvelope\]\.") == 1

        regions[0].tell(ShardingEnvelope("c", Count(1, replies.ref)))
        await replies.expect_message(2, 5.0)
        assert logged(caplog, RESTARTED) == 0
