"""Reliable delivery over sharding across two nodes, which no Apache Pekko spec covers. The
producer and its sharding producer controller are on node 1. In ``two_nodes``, node 2 has the role
``consumer`` and the entities are started with that role, so node 1 runs a proxy region and every
entity is on node 2; the last test runs both nodes without roles, so node 1 hosts entities too."""

from __future__ import annotations

import logging
from contextlib import AsyncExitStack
from dataclasses import dataclass
from typing import Any

import pytest

from ohra import (
    ActorRef,
    Behavior,
    ClusterSharding,
    ConsumerController,
    Done,
    Entity,
    EntityTypeKey,
    ShardingConsumerController,
    ShardingEnvelope,
    ShardingProducerController,
    remotable,
)
from ohra.patterns import DONE
from ohra.testkit import TestProbe

from ....util import eventually, free_port
from ...test_cluster import all_up
from ...test_cluster_sharding import FAST_SHARDING, hosted, node
from .support import Node
from .test_reliable_delivery_sharding import logged, to_probe


@remotable
@dataclass(frozen=True)
class RemoteJob:
    payload: str


type SequencedMessage = ConsumerController.SequencedMessage[Any]
type Delivery = ConsumerController.Delivery[Any]
type RequestNext = ShardingProducerController.RequestNext[Any]

ROLE = "consumer"
# a consumer controller that retries its Request every 2 s would resend an unserializable job
# and restart the region again while a test still looks at the first restart
NO_RETRY = ShardingConsumerController.Settings(
    consumer_controller_settings=ConsumerController.Settings(resend_interval_min=60.0)
)
TYPE_KEY = EntityTypeKey[SequencedMessage]("RemoteConsumer")


async def two_nodes(
    stack: AsyncExitStack,
) -> tuple[Node, ActorRef[ShardingEnvelope[SequencedMessage]], TestProbe[Delivery]]:
    """Node 1 and node 2, up, with sharding started on both: a proxy region on node 1, the
    entities on node 2, each delivering to the probe returned, which lives on node 2."""
    port1, port2 = free_port(), free_port()
    node1 = Node(
        await stack.enter_async_context(node(port1, [port1], acceptable_heartbeat_pause=3.0))
    )
    node2 = Node(
        await stack.enter_async_context(
            node(port2, [port1], roles=frozenset({ROLE}), acceptable_heartbeat_pause=3.0)
        )
    )
    deliveries: TestProbe[Delivery] = node2.create_test_probe()
    regions = [
        ClusterSharding(n.system).init(
            Entity(
                TYPE_KEY,
                lambda _: ShardingConsumerController.apply(to_probe(deliveries), NO_RETRY),
            ).with_settings(FAST_SHARDING.with_role(ROLE))
        )
        for n in (node1, node2)
    ]
    await eventually(lambda: all_up(node1.system, 2) and all_up(node2.system, 2), timeout=10)
    return node1, regions[0], deliveries


def spawn_controller(
    kit: Node,
    region: ActorRef[ShardingEnvelope[SequencedMessage]],
    name: str = "shardingController-1",
) -> ActorRef[ShardingProducerController.Command[Any]]:
    behavior: Behavior[ShardingProducerController.Command[Any]] = ShardingProducerController.apply(
        "p-1", region
    )
    return kit.spawn(behavior, name)


async def receive_and_confirm(deliveries: TestProbe[Delivery]) -> Delivery:
    delivery = await deliveries.receive_message(5.0)
    delivery.confirm_to.tell(ConsumerController.CONFIRMED)
    return delivery


async def test_messages_reach_entities_on_the_other_node_and_are_confirmed() -> None:
    async with AsyncExitStack() as stack:
        node1, region, deliveries = await two_nodes(stack)
        controller = spawn_controller(node1, region)
        producer: TestProbe[RequestNext] = node1.create_test_probe()
        controller.tell(ShardingProducerController.Start(producer.ref))

        sent = [(f"entity-{n % 2}", RemoteJob(f"msg-{n}")) for n in range(1, 7)]
        for entity_id, job in sent:
            (await producer.receive_message(5.0)).send_next_to.tell(
                ShardingEnvelope(entity_id, job)
            )

        received: dict[str, list[Any]] = {}
        for _ in sent:
            delivery = await receive_and_confirm(deliveries)
            received.setdefault(delivery.producer_id, []).append(delivery.message)
        # each message once, in order per entity
        assert received == {
            "p-1-entity-0": [RemoteJob("msg-2"), RemoteJob("msg-4"), RemoteJob("msg-6")],
            "p-1-entity-1": [RemoteJob("msg-1"), RemoteJob("msg-3"), RemoteJob("msg-5")],
        }

        reply: TestProbe[Done] = node1.create_test_probe()
        (await producer.receive_message(5.0)).ask_next_to.tell(
            ShardingProducerController.MessageWithConfirmation(
                "entity-1", RemoteJob("msg-7"), reply.ref
            )
        )
        assert (await receive_and_confirm(deliveries)).message == RemoteJob("msg-7")
        await reply.expect_message(DONE, 5.0)

        await node1.stop(controller)


async def test_a_stopped_producer_controller_is_seen_by_the_entity_on_the_other_node(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="ohra.actor")
    async with AsyncExitStack() as stack:
        node1, region, deliveries = await two_nodes(stack)
        controller = spawn_controller(node1, region)
        producer: TestProbe[RequestNext] = node1.create_test_probe()
        controller.tell(ShardingProducerController.Start(producer.ref))

        (await producer.receive_message(5.0)).send_next_to.tell(
            ShardingEnvelope("entity-1", RemoteJob("msg-1"))
        )
        assert (await receive_and_confirm(deliveries)).message == RemoteJob("msg-1")

        await node1.stop(controller)
        terminated = r"ProducerController for producerId \[p-1-entity-1\] terminated\."
        await eventually(lambda: logged(caplog, terminated) > 0, 5.0)

        # a new producer, under the same producerId
        controller2 = spawn_controller(node1, region, "shardingController-2")
        producer2: TestProbe[RequestNext] = node1.create_test_probe()
        controller2.tell(ShardingProducerController.Start(producer2.ref))
        (await producer2.receive_message(5.0)).send_next_to.tell(
            ShardingEnvelope("entity-1", RemoteJob("msg-2"))
        )
        delivery = await receive_and_confirm(deliveries)
        assert (delivery.producer_id, delivery.message) == ("p-1-entity-1", RemoteJob("msg-2"))

        await node1.stop(controller2)


@dataclass(frozen=True)
class LocalJob:
    """Not ``@remotable``: it cannot cross to node 2."""

    payload: str


async def test_a_job_that_cannot_be_serialized_restarts_the_region_and_holds_up_its_entity(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="ohra.actor")
    restarted = r"restarting after SerializationError\('LocalJob is not registered"
    async with AsyncExitStack() as stack:
        node1, region, deliveries = await two_nodes(stack)
        controller = spawn_controller(node1, region)
        producer: TestProbe[RequestNext] = node1.create_test_probe()
        controller.tell(ShardingProducerController.Start(producer.ref))

        (await producer.receive_message(5.0)).send_next_to.tell(
            ShardingEnvelope("entity-1", RemoteJob("msg-1"))
        )
        assert (await receive_and_confirm(deliveries)).message == RemoteJob("msg-1")

        # entity-1's producer controller tells the region on node 1, which fails at its tell to
        # node 2 and is restarted
        reply: TestProbe[Done] = node1.create_test_probe()
        (await producer.receive_message(5.0)).ask_next_to.tell(
            ShardingProducerController.MessageWithConfirmation(
                "entity-1", LocalJob("msg-2"), reply.ref
            )
        )
        await eventually(lambda: logged(caplog, restarted) >= 1, 5.0)

        # entities on other nodes go on
        (await producer.receive_message(5.0)).send_next_to.tell(
            ShardingEnvelope("entity-2", RemoteJob("msg-3"))
        )
        delivery = await receive_and_confirm(deliveries)
        assert (delivery.producer_id, delivery.message) == ("p-1-entity-2", RemoteJob("msg-3"))

        # entity-1's consumer controller sees msg-4 after a gap and asks for msg-2 again, which
        # fails the region again: msg-4 waits behind msg-2, and msg-2 is never confirmed
        (await producer.receive_message(5.0)).send_next_to.tell(
            ShardingEnvelope("entity-1", RemoteJob("msg-4"))
        )
        await eventually(lambda: logged(caplog, restarted) >= 2, 5.0)
        await deliveries.expect_no_message()
        await reply.expect_no_message()

        await node1.stop(controller)


async def test_a_job_that_cannot_be_serialized_restarts_the_entities_hosted_on_the_producers_node(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Today's behaviour, pinned: the region that fails on the unserializable job also hosts
    shards, and its restart stops them, so a local entity that had nothing to do with the job
    gets its unconfirmed message again. A region that caught the ``SerializationError`` would
    keep the local entity running, and this test would then expect no redelivery."""
    caplog.set_level(logging.DEBUG, logger="ohra.actor")
    restarted = r"restarting after SerializationError\('LocalJob is not registered"
    async with AsyncExitStack() as stack:
        # no roles: both nodes host shards, each entity delivering to its own node's probe
        port1, port2 = free_port(), free_port()
        nodes = [
            Node(
                await stack.enter_async_context(
                    node(port, [port1], acceptable_heartbeat_pause=3.0)
                )
            )
            for port in (port1, port2)
        ]
        probes: list[TestProbe[Delivery]] = [n.create_test_probe() for n in nodes]

        def entity(probe: TestProbe[Delivery]) -> Entity[SequencedMessage]:
            return Entity(
                TYPE_KEY, lambda _: ShardingConsumerController.apply(to_probe(probe), NO_RETRY)
            ).with_settings(FAST_SHARDING)

        regions = [ClusterSharding(n.system).init(entity(p)) for n, p in zip(nodes, probes)]
        await eventually(lambda: all(all_up(n.system, 2) for n in nodes), timeout=10)
        node1 = nodes[0]
        controller = spawn_controller(node1, regions[0])
        producer: TestProbe[RequestNext] = node1.create_test_probe()
        controller.tell(ShardingProducerController.Start(producer.ref))

        # a first message, confirmed, to entities until one is on each node
        on_node: dict[int, str] = {}
        for n in range(10):
            entity_id = f"entity-{n}"
            (await producer.receive_message(5.0)).send_next_to.tell(
                ShardingEnvelope(entity_id, RemoteJob("first"))
            )

            async def placed(entity_id: str = entity_id) -> int:
                for i, region in enumerate(regions):
                    if entity_id in await hosted(region):
                        return i
                raise AssertionError(f"{entity_id} not started yet")

            i = await producer.await_assert(placed, 5.0)
            await receive_and_confirm(probes[i])
            on_node.setdefault(i, entity_id)
            if len(on_node) == 2:
                break
        local, remote = on_node[0], on_node[1]

        # the local entity has a delivery it has not confirmed
        (await producer.receive_message(5.0)).send_next_to.tell(
            ShardingEnvelope(local, RemoteJob("unconfirmed"))
        )
        unconfirmed = await probes[0].receive_message(5.0)

        # the job for the remote entity fails node 1's region, whose restart stops its shards
        (await producer.receive_message(5.0)).send_next_to.tell(
            ShardingEnvelope(remote, LocalJob("cannot cross"))
        )
        await eventually(lambda: logged(caplog, restarted) >= 1, 5.0)

        # the next message starts the local entity again, which gets the unconfirmed one first
        (await producer.receive_message(5.0)).send_next_to.tell(
            ShardingEnvelope(local, RemoteJob("next"))
        )
        again = await receive_and_confirm(probes[0])
        assert (again.message, again.seq_nr) == (unconfirmed.message, unconfirmed.seq_nr)
        assert (await receive_and_confirm(probes[0])).message == RemoteJob("next")

        await node1.stop(controller)
