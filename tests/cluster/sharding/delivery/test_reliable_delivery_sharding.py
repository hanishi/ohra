"""Apache Pekko's ReliableDeliveryShardingSpec. Two tests need no cluster: a probe stands in
for the region, and the test tells the child producer controllers the ``Request`` their consumer
controller would send, with manual time keeping the controllers' timers from firing. The others
run on a one-node cluster in real time, the consumer controllers' flow control window 20 as the
spec's config sets it."""

from __future__ import annotations

import itertools
import logging
import re
from collections.abc import Callable
from contextlib import AsyncExitStack
from typing import Any

import pytest

from ohra import (
    ActorRef,
    Behavior,
    Behaviors,
    ClusterSharding,
    ConsumerController,
    CurrentShardRegionState,
    Done,
    Entity,
    EntityTypeKey,
    GetShardRegionState,
    ShardingConsumerController,
    ShardingEnvelope,
    ShardingProducerController,
)
from ohra.delivery.producer_controller import Request
from ohra.testkit import ActorTestKit, FishingOutcome, FishingOutcomes, TestProbe

from ....delivery.support import Job, TestConsumer
from ....util import eventually
from ...test_cluster_sharding import FAST_SHARDING
from . import support
from .support import Node, TestShardingProducer

type SequencedMessage = ConsumerController.SequencedMessage[Job]
type RequestNext = ShardingProducerController.RequestNext[Job]

PRODUCER_ID = "p-1"


def spawn_controller(
    testkit: ActorTestKit, region: ActorRef[ShardingEnvelope[SequencedMessage]]
) -> ActorRef[ShardingProducerController.Command[Job]]:
    behavior: Behavior[ShardingProducerController.Command[Job]] = ShardingProducerController.apply(
        PRODUCER_ID, region
    )
    return testkit.spawn(behavior, "shardingController-1")


async def next_sequenced(
    probe: TestProbe[ShardingEnvelope[SequencedMessage]],
) -> SequencedMessage:
    return (await probe.receive_message()).message


async def test_includes_demand_information_in_request_next() -> None:
    async with ActorTestKit(manual_time=True) as testkit:
        sharding_probe: TestProbe[ShardingEnvelope[SequencedMessage]] = testkit.create_test_probe()
        controller = spawn_controller(testkit, sharding_probe.ref)
        producer_probe: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(ShardingProducerController.Start(producer_probe.ref))

        next1 = await producer_probe.receive_message()
        assert next1.entities_with_demand == frozenset()
        assert next1.buffered_for_entities_without_demand == {}

        next1.send_next_to.tell(ShardingEnvelope("entity-1", Job("msg-1")))
        # for the first message no RequestNext until initial roundtrip
        await producer_probe.expect_no_message()

        seq1 = await next_sequenced(sharding_probe)
        assert seq1.message == Job("msg-1")
        seq1.producer_controller.tell(Request(0, 5, True, False))

        next2 = await producer_probe.receive_message()
        assert next2.entities_with_demand == {"entity-1"}
        assert next2.buffered_for_entities_without_demand == {}

        next2.send_next_to.tell(ShardingEnvelope("entity-1", Job("msg-2")))
        next3 = await producer_probe.receive_message()
        # could be sent immediately since had demand, and Request(requestUpToSeqNr-5)
        assert next3.entities_with_demand == {"entity-1"}
        assert next3.buffered_for_entities_without_demand == {}

        next3.send_next_to.tell(ShardingEnvelope("entity-1", Job("msg-3")))
        next4 = await producer_probe.receive_message()
        assert next4.entities_with_demand == {"entity-1"}
        assert next4.buffered_for_entities_without_demand == {}

        next4.send_next_to.tell(ShardingEnvelope("entity-1", Job("msg-4")))
        next5 = await producer_probe.receive_message()
        assert next5.entities_with_demand == {"entity-1"}
        assert next5.buffered_for_entities_without_demand == {}

        next5.send_next_to.tell(ShardingEnvelope("entity-1", Job("msg-5")))
        # no more demand Request(requestUpToSeqNr-5)
        await producer_probe.expect_no_message()
        # but we can anyway send more, which will be buffered
        next5.send_next_to.tell(ShardingEnvelope("entity-1", Job("msg-6")))

        await sharding_probe.receive_message()
        await sharding_probe.receive_message()
        await sharding_probe.receive_message()
        seq5 = await next_sequenced(sharding_probe)
        assert seq5.message == Job("msg-5")

        next6 = await producer_probe.receive_message()
        assert next6.entities_with_demand == frozenset()
        assert next6.buffered_for_entities_without_demand == {"entity-1": 1}

        # and we can send to another entity
        next6.send_next_to.tell(ShardingEnvelope("entity-2", Job("msg-7")))
        await producer_probe.expect_no_message()
        seq7 = await next_sequenced(sharding_probe)
        assert seq7.message == Job("msg-7")
        seq7.producer_controller.tell(Request(0, 5, True, False))

        next8 = await producer_probe.receive_message()
        assert next8.entities_with_demand == {"entity-2"}
        assert next8.buffered_for_entities_without_demand == {"entity-1": 1}

        # when new demand the buffered messages will be be sent
        seq5.producer_controller.tell(Request(5, 10, True, False))

        def fish(envelope: ShardingEnvelope[SequencedMessage]) -> FishingOutcome:
            match envelope:
                case ShardingEnvelope(
                    "entity-1", ConsumerController.SequencedMessage(message=Job("msg-6"))
                ):
                    return FishingOutcomes.complete()
                case ShardingEnvelope(
                    "entity-1", ConsumerController.SequencedMessage(message=Job())
                ):
                    # A redelivery can race with the renewed demand, so tolerate buffered msg-6
                    # arriving after duplicate earlier messages.
                    return FishingOutcomes.continue_and_ignore()
                case other:
                    return FishingOutcomes.fail(
                        f"Unexpected message while waiting for buffered msg-6: [{other}]"
                    )

        fished = await sharding_probe.fish_for_message(
            3.0, fish, "waiting for buffered msg-6 after renewed demand"
        )
        assert fished[-1].message.message == Job("msg-6")

        next9 = await producer_probe.receive_message()
        assert next9.entities_with_demand == {"entity-1", "entity-2"}
        assert next9.buffered_for_entities_without_demand == {}

        await testkit.stop(controller)


async def test_allows_a_restart_of_the_producer() -> None:
    async with ActorTestKit(manual_time=True) as testkit:
        sharding_probe: TestProbe[ShardingEnvelope[SequencedMessage]] = testkit.create_test_probe()
        controller = spawn_controller(testkit, sharding_probe.ref)
        producer_probe: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(ShardingProducerController.Start(producer_probe.ref))

        (await producer_probe.receive_message()).send_next_to.tell(
            ShardingEnvelope("entity-1", Job("msg-1"))
        )
        seq1 = await next_sequenced(sharding_probe)
        assert seq1.message == Job("msg-1")
        seq1.producer_controller.tell(Request(0, 5, True, False))

        (await producer_probe.receive_message()).send_next_to.tell(
            ShardingEnvelope("entity-1", Job("msg-2"))
        )
        assert (await next_sequenced(sharding_probe)).message == Job("msg-2")

        # restart producer, new Start
        producer_probe2: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(ShardingProducerController.Start(producer_probe2.ref))

        (await producer_probe2.receive_message()).send_next_to.tell(
            ShardingEnvelope("entity-1", Job("msg-3"))
        )
        assert (await next_sequenced(sharding_probe)).message == Job("msg-3")

        await testkit.stop(controller)


# --- on a one-node cluster ----------------------------------------------------------------

CONSUMER_SETTINGS = ShardingConsumerController.Settings(
    consumer_controller_settings=ConsumerController.Settings(flow_control_window=20)
)

type Region = ActorRef[ShardingEnvelope[SequencedMessage]]


def init_consumers(
    kit: Node,
    consumer_behavior: Callable[[ActorRef[ConsumerController.Start[Job]]], Behavior[Any]],
) -> Region:
    """Sharding of entities that are each a ``ShardingConsumerController`` over
    ``consumer_behavior``."""
    type_key = EntityTypeKey[SequencedMessage]("TestConsumer-1")
    entity = Entity(
        type_key,
        lambda _: ShardingConsumerController.apply(consumer_behavior, CONSUMER_SETTINGS),
    )
    return ClusterSharding(kit.system).init(entity.with_settings(FAST_SHARDING))


def spawn_sharding_controller(
    kit: Node,
    region: Region,
    producer_id: str = PRODUCER_ID,
    name: str = "shardingController-1",
    settings: ShardingProducerController.Settings | None = None,
) -> ActorRef[ShardingProducerController.Command[Job]]:
    behavior: Behavior[ShardingProducerController.Command[Job]] = ShardingProducerController.apply(
        producer_id, region, None, settings
    )
    return kit.spawn(behavior, name)


def to_probe(
    probe: TestProbe[ConsumerController.Delivery[Job]],
) -> Callable[[ActorRef[ConsumerController.Start[Job]]], Behavior[Any]]:
    """An entity whose consumer is ``probe``."""

    def consumer(cc: ActorRef[ConsumerController.Start[Job]]) -> Behavior[Any]:
        cc.tell(ConsumerController.Start(probe.ref))
        return Behaviors.empty

    return consumer


async def test_illustrates_sharding_usage() -> None:
    async with AsyncExitStack() as stack:
        kit = await support.single_node(stack)
        consumer_end_probe: TestProbe[TestConsumer.Collected] = kit.create_test_probe()
        sharding = init_consumers(
            kit,
            lambda c: TestConsumer.apply(
                TestConsumer.DEFAULT_CONSUMER_DELAY, 42, consumer_end_probe.ref, c
            ),
        )

        sharding_producer_controller = spawn_sharding_controller(kit, sharding)
        producer = kit.spawn(
            TestShardingProducer.apply(sharding_producer_controller), "shardingProducer-1"
        )

        # expecting 3 end messages, one for each entity: "entity-0", "entity-1", "entity-2"
        await consumer_end_probe.receive_messages(3, 30.0)

        await kit.stop(producer)
        await kit.stop(sharding_producer_controller)


async def test_illustrates_sharding_usage_with_several_producers() -> None:
    async with AsyncExitStack() as stack:
        kit = await support.single_node(stack)
        consumer_end_probe: TestProbe[TestConsumer.Collected] = kit.create_test_probe()
        sharding = init_consumers(
            kit,
            lambda c: TestConsumer.apply(
                TestConsumer.DEFAULT_CONSUMER_DELAY, 42, consumer_end_probe.ref, c
            ),
        )

        # note different producerId
        sharding_controller1 = spawn_sharding_controller(
            kit, sharding, "p1-1", "shardingController1-1"
        )
        producer1 = kit.spawn(
            TestShardingProducer.apply(sharding_controller1), "shardingProducer1-1"
        )

        sharding_controller2 = spawn_sharding_controller(
            kit, sharding, "p2-1", "shardingController2-1"
        )
        producer2 = kit.spawn(
            TestShardingProducer.apply(sharding_controller2), "shardingProducer2-1"
        )

        # expecting 3 end messages, one for each entity: "entity-0", "entity-1", "entity-2"
        end_messages = await consumer_end_probe.receive_messages(3, 30.0)
        # verify that they received messages from both producers
        assert {p for m in end_messages for p in m.producer_ids} == {
            "p1-1-entity-0",
            "p1-1-entity-1",
            "p1-1-entity-2",
            "p2-1-entity-0",
            "p2-1-entity-1",
            "p2-1-entity-2",
        }

        await kit.stop(producer1)
        await kit.stop(producer2)
        await kit.stop(sharding_controller1)
        await kit.stop(sharding_controller2)


async def test_replies_to_message_with_confirmation() -> None:
    async with AsyncExitStack() as stack:
        kit = await support.single_node(stack)
        consumer_end_probe: TestProbe[TestConsumer.Collected] = kit.create_test_probe()
        sharding = init_consumers(
            kit,
            lambda c: TestConsumer.apply(
                TestConsumer.DEFAULT_CONSUMER_DELAY, 3, consumer_end_probe.ref, c
            ),
        )

        sharding_producer_controller = spawn_sharding_controller(kit, sharding)

        producer_probe: TestProbe[RequestNext] = kit.create_test_probe()
        sharding_producer_controller.tell(ShardingProducerController.Start(producer_probe.ref))

        reply_probe: TestProbe[Done] = kit.create_test_probe()

        async def send(entity_id: str, payload: str) -> None:
            (await producer_probe.receive_message()).ask_next_to.tell(
                ShardingProducerController.MessageWithConfirmation(
                    entity_id, Job(payload), reply_probe.ref
                )
            )

        await send("entity-0", "msg-1")
        await send("entity-0", "msg-2")
        await send("entity-1", "msg-3")
        await send("entity-0", "msg-4")

        await consumer_end_probe.receive_message()  # entity-0 received 3 messages
        await consumer_end_probe.expect_no_message()

        await send("entity-1", "msg-5")
        await send("entity-1", "msg-6")
        await consumer_end_probe.receive_message()  # entity-1 received 3 messages

        await kit.stop(sharding_producer_controller)


async def test_delivers_unconfirmed_if_the_sharding_consumer_controller_is_terminated() -> None:
    # for example if ShardingConsumerController is rebalanced, but no more messages are sent to
    # the entity
    async with AsyncExitStack() as stack:
        kit = await support.single_node(stack)
        consumer_incarnation = itertools.count()
        consumer_probes: list[TestProbe[ConsumerController.Delivery[Job]]] = [
            kit.create_test_probe() for _ in range(3)
        ]

        def consumer(cc: ActorRef[ConsumerController.Start[Job]]) -> Behavior[Any]:
            cc.tell(ConsumerController.Start(consumer_probes[next(consumer_incarnation)].ref))
            return Behaviors.empty

        region = init_consumers(kit, consumer)

        sharding_producer_controller = spawn_sharding_controller(
            kit,
            region,
            settings=ShardingProducerController.Settings(
                resend_first_unconfirmed_idle_timeout=1.5
            ),
        )
        producer_probe: TestProbe[RequestNext] = kit.create_test_probe()
        sharding_producer_controller.tell(ShardingProducerController.Start(producer_probe.ref))

        async def send(entity_id: str, payload: str) -> None:
            (await producer_probe.receive_message()).send_next_to.tell(
                ShardingEnvelope(entity_id, Job(payload))
            )

        await send("entity-1", "msg-1")
        delivery1 = await consumer_probes[0].receive_message()
        assert delivery1.message == Job("msg-1")
        delivery1.confirm_to.tell(ConsumerController.CONFIRMED)

        await send("entity-1", "msg-2")
        delivery2 = await consumer_probes[0].receive_message()
        assert delivery2.message == Job("msg-2")
        delivery2.confirm_to.tell(ConsumerController.CONFIRMED)

        await send("entity-1", "msg-3")
        delivery3 = await consumer_probes[0].receive_message()
        assert delivery3.message == Job("msg-3")
        # msg-3 not Confirmed

        async def expect_msg_3_or_4(
            probe: TestProbe[ConsumerController.Delivery[Job]], max: float | None = None
        ) -> None:
            delivery3_or_4 = await probe.receive_message(max)
            match delivery3_or_4.message:
                case Job("msg-3"):
                    # It is possible the ProducerController re-sends msg-3 again before it has
                    # processed its acknowledgement. If the ConsumerController restarts between
                    # sending the acknowledgement and receiving that re-sent msg-3, it will
                    # deliver msg-3 a second time. We then expect msg-4 next:
                    delivery3_or_4.confirm_to.tell(ConsumerController.CONFIRMED)
                    delivery4 = await probe.receive_message()
                    assert delivery4.message == Job("msg-4")
                case Job("msg-4"):
                    pass  # OK!
                case other:
                    raise AssertionError(other)

        consumer_probes[0].stop()
        # let it terminate
        state_probe: TestProbe[CurrentShardRegionState] = kit.create_test_probe()

        async def no_entities() -> None:
            region.tell(GetShardRegionState(state_probe.ref))
            state = await state_probe.receive_message()
            assert not state.failed  # every shard answered
            assert state.entity_ids == frozenset()

        await state_probe.await_assert(no_entities)

        await send("entity-1", "msg-4")
        delivery3b = await consumer_probes[1].receive_message()
        # msg-3 is redelivered
        assert delivery3b.message == Job("msg-3")
        delivery3b.confirm_to.tell(ConsumerController.CONFIRMED)
        await expect_msg_3_or_4(consumer_probes[1])

        # redeliver also when no more messages are sent, after the idle timeout
        consumer_probes[1].stop()
        await expect_msg_3_or_4(consumer_probes[2], 5.0)

        consumer_probes[2].stop()
        await kit.stop(sharding_producer_controller)


def logged(caplog: pytest.LogCaptureFixture, pattern: str) -> int:
    """How many captured log messages match ``pattern``."""
    return sum(1 for r in caplog.records if re.search(pattern, r.getMessage()))


async def test_cleans_up_an_unused_producer_controller(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger="ohra.actor")
    async with AsyncExitStack() as stack:
        kit = await support.single_node(stack)
        consumer_probe: TestProbe[ConsumerController.Delivery[Job]] = kit.create_test_probe()
        region = init_consumers(kit, to_probe(consumer_probe))

        sharding_producer_controller = spawn_sharding_controller(
            kit, region, settings=ShardingProducerController.Settings(cleanup_unused_after=1.0)
        )
        producer_probe: TestProbe[RequestNext] = kit.create_test_probe()
        sharding_producer_controller.tell(ShardingProducerController.Start(producer_probe.ref))

        (await producer_probe.receive_message()).send_next_to.tell(
            ShardingEnvelope("entity-1", Job("msg-1"))
        )
        delivery1 = await consumer_probe.receive_message()
        assert delivery1.message == Job("msg-1")
        delivery1.confirm_to.tell(ConsumerController.CONFIRMED)

        (await producer_probe.receive_message()).send_next_to.tell(
            ShardingEnvelope("entity-1", Job("msg-2"))
        )
        delivery2 = await consumer_probe.receive_message()
        # entity-1's idle clock starts at this confirmation, so count its cleanups from here
        cleaned_up = r"Cleanup unused \[p-1-entity-1\]"
        cleaned_up_before = logged(caplog, cleaned_up)
        assert delivery2.message == Job("msg-2")
        delivery2.confirm_to.tell(ConsumerController.CONFIRMED)

        (await producer_probe.receive_message()).send_next_to.tell(
            ShardingEnvelope("entity-2", Job("msg-3"))
        )
        delivery3 = await consumer_probe.receive_message()
        assert delivery3.message == Job("msg-3")
        # msg-3 not Confirmed

        next4 = await producer_probe.receive_message()
        assert next4.entities_with_demand == {"entity-1", "entity-2"}

        await eventually(lambda: logged(caplog, cleaned_up) > cleaned_up_before, 3.0)

        next4.send_next_to.tell(ShardingEnvelope("entity-2", Job("msg-4")))
        next5 = await producer_probe.receive_message()
        assert next5.entities_with_demand == {"entity-2"}  # entity-1 removed

        delivery3.confirm_to.tell(ConsumerController.CONFIRMED)
        delivery4 = await consumer_probe.receive_message()
        assert delivery4.message == Job("msg-4")
        delivery4.confirm_to.tell(ConsumerController.CONFIRMED)

        # send to entity-1 again
        next5.send_next_to.tell(ShardingEnvelope("entity-1", Job("msg-5")))
        delivery5 = await consumer_probe.receive_message()
        assert delivery5.message == Job("msg-5")
        delivery5.confirm_to.tell(ConsumerController.CONFIRMED)

        consumer_probe.stop()
        await kit.stop(sharding_producer_controller)


async def test_cleans_up_the_consumer_controller_when_the_producer_controller_is_terminated(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="ohra.actor")
    async with AsyncExitStack() as stack:
        kit = await support.single_node(stack)
        consumer_probe: TestProbe[ConsumerController.Delivery[Job]] = kit.create_test_probe()
        region = init_consumers(kit, to_probe(consumer_probe))

        sharding_producer_controller1 = spawn_sharding_controller(kit, region)
        producer_probe: TestProbe[RequestNext] = kit.create_test_probe()
        sharding_producer_controller1.tell(ShardingProducerController.Start(producer_probe.ref))

        (await producer_probe.receive_message()).send_next_to.tell(
            ShardingEnvelope("entity-1", Job("msg-1"))
        )
        delivery1 = await consumer_probe.receive_message()
        assert delivery1.message == Job("msg-1")
        delivery1.confirm_to.tell(ConsumerController.CONFIRMED)

        (await producer_probe.receive_message()).send_next_to.tell(
            ShardingEnvelope("entity-1", Job("msg-2"))
        )
        delivery2 = await consumer_probe.receive_message()
        assert delivery2.message == Job("msg-2")
        delivery2.confirm_to.tell(ConsumerController.CONFIRMED)
        await producer_probe.receive_message()

        terminated = r"ProducerController for producerId \[.*\] terminated\."
        await kit.stop(sharding_producer_controller1)
        await eventually(lambda: logged(caplog, terminated) > 0, 3.0)

        sharding_producer_controller2 = spawn_sharding_controller(kit, region)
        sharding_producer_controller2.tell(ShardingProducerController.Start(producer_probe.ref))

        starting = r"Starting ConsumerController"
        started = logged(caplog, starting)
        (await producer_probe.receive_message()).send_next_to.tell(
            ShardingEnvelope("entity-1", Job("msg-3"))
        )
        await eventually(lambda: logged(caplog, starting) > started, 3.0)
        delivery3 = await consumer_probe.receive_message()
        assert delivery3.message == Job("msg-3")
        delivery3.confirm_to.tell(ConsumerController.CONFIRMED)

        (await producer_probe.receive_message()).send_next_to.tell(
            ShardingEnvelope("entity-1", Job("msg-4"))
        )
        delivery4 = await consumer_probe.receive_message()
        assert delivery4.message == Job("msg-4")
        delivery4.confirm_to.tell(ConsumerController.CONFIRMED)

        consumer_probe.stop()
        await kit.stop(sharding_producer_controller2)
