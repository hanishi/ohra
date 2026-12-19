"""ohra's own tests: one for each candidate defect in Apache Pekko's sharding delivery controllers
(ShardingProducerControllerImpl.scala, SPC, and ShardingConsumerControllerImpl.scala, SCC), each
asserting what a user of the controllers expects. Each comment names the Scala lines. On the
producer side a probe stands in for the region, the test plays the child producer controllers'
consumer side, and manual time moves the timers; on the consumer side probes stand in for the
producer controllers. So each test controls the order its race needs."""

from __future__ import annotations

import logging
from typing import Any

import pytest

from ohra import (
    DONE,
    ActorRef,
    Behavior,
    ConsumerController,
    Done,
    DurableProducerQueue,
    ProducerController,
    ShardingConsumerController,
    ShardingEnvelope,
    ShardingProducerController,
)
from ohra.delivery.producer_controller import Ack, Request
from ohra.testkit import ActorTestKit, ManualTime, TestProbe
from ohra.testkit.manual_time import ExplicitlyTriggeredScheduler

from ....delivery import support as delivery_support
from ....delivery.support import Job
from ....util import eventually
from .test_reliable_delivery_sharding import logged, to_probe

type SequencedMessage = ConsumerController.SequencedMessage[Job]
type RequestNext = ShardingProducerController.RequestNext[Job]
type Command = ShardingProducerController.Command[Job]
type Region = TestProbe[ShardingEnvelope[SequencedMessage]]
type State = DurableProducerQueue.State[Job]

PRODUCER_ID = "p-1"


def spawn_controller(
    testkit: ActorTestKit,
    region: Region,
    settings: ShardingProducerController.Settings | None = None,
    durable: Behavior[DurableProducerQueue.Command[Job]] | None = None,
) -> ActorRef[Command]:
    behavior: Behavior[Command] = ShardingProducerController.apply(
        PRODUCER_ID, region.ref, durable, settings
    )
    return testkit.spawn(behavior, "shardingController")


def durable_queue(state_holder: list[State]) -> Behavior[DurableProducerQueue.Command[Job]]:
    return delivery_support.test_durable_producer_queue(0.0, state_holder)


async def next_sequenced(region: Region) -> SequencedMessage:
    return (await region.receive_message()).message


def scheduler(testkit: ActorTestKit) -> ExplicitlyTriggeredScheduler:
    return ManualTime(testkit.system).scheduler


async def entity_1_idle(
    testkit: ActorTestKit, region: Region, caplog: pytest.LogCaptureFixture
) -> tuple[RequestNext, ActorRef[Any]]:
    """msg-1 sent to entity-1 and confirmed, with no further demand from it; returns the
    producer's ``RequestNext`` and entity-1's producer controller."""
    caplog.set_level(5, logger="ohra.actor")  # the controller traces each Ack it receives
    controller = spawn_controller(
        testkit, region, ShardingProducerController.Settings(cleanup_unused_after=1.0)
    )
    producer: TestProbe[RequestNext] = testkit.create_test_probe()
    controller.tell(ShardingProducerController.Start(producer.ref))
    next1 = await producer.receive_message()
    next1.send_next_to.tell(ShardingEnvelope("entity-1", Job("msg-1")))
    seq1 = await next_sequenced(region)
    assert seq1.message == Job("msg-1")
    seq1.producer_controller.tell(Request(1, 1, True, False))
    await eventually(lambda: logged(caplog, r"Received Ack, confirmed \[1\]") > 0, 5.0)
    return next1, seq1.producer_controller


async def test_d1_a_message_right_after_its_entity_is_cleaned_up_is_delivered(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # SPC:515 stops the child and SPC:523 forgets it, then SPC:348-351 spawns a new child under
    # the name of the one still stopping
    async with ActorTestKit(manual_time=True) as testkit:
        region: Region = testkit.create_test_probe()
        next1, _ = await entity_1_idle(testkit, region, caplog)

        # CleanupUnused and the envelope back to back
        scheduler(testkit).time_passes(1.0)
        next1.send_next_to.tell(ShardingEnvelope("entity-1", Job("msg-2")))

        seq2 = await next_sequenced(region)
        assert seq2.message == Job("msg-2")
        assert seq2.first  # from a new producer controller

        next1.send_next_to.tell(ShardingEnvelope("entity-2", Job("msg-3")))
        assert (await next_sequenced(region)).message == Job("msg-3")  # the controller lives


@pytest.mark.parametrize("entity_id", ["durable", "a/b", "$x"])
async def test_d2_any_entity_id_works_with_a_durable_queue(entity_id: str) -> None:
    # SPC:252 names the durable queue "durable", and SPC:350 names each child by its entity id
    async with ActorTestKit(manual_time=True) as testkit:
        region: Region = testkit.create_test_probe()
        controller = spawn_controller(testkit, region, durable=durable_queue([]))
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(ShardingProducerController.Start(producer.ref))

        (await producer.receive_message()).send_next_to.tell(
            ShardingEnvelope(entity_id, Job("msg-1"))
        )
        envelope = await region.receive_message()
        assert envelope.entity_id == entity_id
        assert envelope.message.message == Job("msg-1")


async def test_d3_first_messages_to_new_entities_count_against_the_buffer(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # SPC:343-364 buffers the first message for a new entity without SPC:329's check
    async with ActorTestKit(manual_time=True) as testkit:
        region: Region = testkit.create_test_probe()
        controller = spawn_controller(
            testkit, region, ShardingProducerController.Settings(buffer_size=2)
        )
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(ShardingProducerController.Start(producer.ref))
        next1 = await producer.receive_message()

        # three new entities, before any of their producer controllers has asked for one
        for n in range(1, 4):
            next1.send_next_to.tell(ShardingEnvelope(f"entity-{n}", Job(f"msg-{n}")))

        # as for an existing entity
        await producer.expect_terminated(controller)
        assert logged(caplog, r"Buffer is full, size \[2\]\.") > 0


async def test_d4_a_restart_with_more_unconfirmed_than_the_buffer_delivers_them_all() -> None:
    # SPC:160-166 stashes every loaded unconfirmed message in a stash of buffer_size, and
    # SPC:329 then counts them against the buffer
    async with ActorTestKit(manual_time=True) as testkit:
        region: Region = testkit.create_test_probe()

        def sent(seq_nr: int, entity_id: str) -> DurableProducerQueue.MessageSent[Job]:
            return DurableProducerQueue.MessageSent(
                seq_nr, Job(f"msg-{seq_nr}"), False, entity_id, delivery_support.TEST_TIMESTAMP
            )

        loaded: State = DurableProducerQueue.State(
            4, 0, {}, (sent(1, "entity-1"), sent(2, "entity-2"), sent(3, "entity-1"))
        )
        controller = spawn_controller(
            testkit,
            region,
            ShardingProducerController.Settings(buffer_size=1),
            durable_queue([loaded]),
        )
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(ShardingProducerController.Start(producer.ref))

        # each entity's first, in either order
        first = {m.message: m for m in [await next_sequenced(region) for _ in range(2)]}
        assert first.keys() == {Job("msg-1"), Job("msg-2")}
        # entity-1 asks for more
        first[Job("msg-1")].producer_controller.tell(Request(1, 5, True, False))
        assert (await next_sequenced(region)).message == Job("msg-3")


async def test_d5_a_confirmation_after_the_ask_timed_out_still_replies() -> None:
    # SPC:574-579 only logs the timeout, and the Unconfirmed waits for a RequestNext (SPC:446)
    # that never comes while the entity has demand, so no Done, no stored confirmation, and
    # SPC:510 never cleans the entity up
    async with ActorTestKit(manual_time=True) as testkit:
        time = ManualTime(testkit.system)
        region: Region = testkit.create_test_probe()
        controller = spawn_controller(
            testkit,
            region,
            ShardingProducerController.Settings(
                internal_ask_timeout=1.0, resend_first_unconfirmed_idle_timeout=2.0
            ),
        )
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(ShardingProducerController.Start(producer.ref))
        reply: TestProbe[Done] = testkit.create_test_probe()
        (await producer.receive_message()).ask_next_to.tell(
            ShardingProducerController.MessageWithConfirmation("entity-1", Job("msg-1"), reply.ref)
        )
        seq1 = await next_sequenced(region)
        seq1.producer_controller.tell(Request(0, 5, True, False))
        assert (await producer.receive_message()).entities_with_demand == {"entity-1"}

        await time.time_passes(1.0)  # the ask times out
        seq1.producer_controller.tell(Ack(1))  # then the entity confirms

        await time.time_passes(2.0)
        await reply.expect_message(DONE)


async def test_d6_a_store_that_times_out_keeps_the_order_and_the_controller() -> None:
    # SPC:536-550 stores each message as it comes, and SPC:413 retries a store that timed out
    # after a later one has completed: the later one is sent first, and the queue, which takes
    # only its current or previous seqNr, never acknowledges the retry
    async with ActorTestKit(manual_time=True) as testkit:
        time = ManualTime(testkit.system)
        region: Region = testkit.create_test_probe()
        state_holder: list[State] = []
        controller = spawn_controller(
            testkit,
            region,
            ShardingProducerController.Settings(
                producer_controller_settings=ProducerController.Settings(
                    durable_queue_request_timeout=1.0
                )
            ),
            delivery_support.losing_first_store_reply(durable_queue(state_holder), 1),
        )
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(ShardingProducerController.Start(producer.ref))
        next1 = await producer.receive_message()
        next1.send_next_to.tell(ShardingEnvelope("entity-1", Job("msg-1")))
        next1.send_next_to.tell(ShardingEnvelope("entity-1", Job("msg-2")))

        await time.time_passes(1.0)  # the store of msg-1 times out and is retried
        seq1 = await next_sequenced(region)
        assert seq1.message == Job("msg-1")
        seq1.producer_controller.tell(Request(1, 5, True, False))
        assert (await next_sequenced(region)).message == Job("msg-2")

        await time.time_passes(10.0)  # past every retry
        next1.send_next_to.tell(ShardingEnvelope("entity-2", Job("msg-3")))
        assert (await next_sequenced(region)).message == Job("msg-3")  # the controller lives


async def test_d7_a_recreated_producer_controller_is_not_lost_to_the_stopping_consumer_controller(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # SCC:118-127 tells the old ConsumerController DeliverThenStop, but SCC:98-100 keeps sending
    # it the producer id's messages, so those of the producer controller recreated under that id
    # are lost when it stops
    caplog.set_level(logging.DEBUG, logger="ohra.actor")
    async with ActorTestKit() as testkit:
        consumer: TestProbe[ConsumerController.Delivery[Job]] = testkit.create_test_probe()
        entity = testkit.spawn(ShardingConsumerController.apply(to_probe(consumer)), "entity-1")
        producer_id = f"{PRODUCER_ID}-entity-1"
        old: TestProbe[Any] = testkit.create_test_probe()
        new: TestProbe[Any] = testkit.create_test_probe()

        def seq_msg(n: int, payload: str, controller: TestProbe[Any]) -> SequencedMessage:
            return ConsumerController.SequencedMessage(
                producer_id, n, Job(payload), n == 1, True, controller.ref
            )

        entity.tell(seq_msg(1, "msg-1", old))
        delivery1 = await consumer.receive_message()
        assert delivery1.message == Job("msg-1")
        # msg-1 not confirmed yet

        old.stop()  # the old producer controller was cleaned up
        terminated = r"ProducerController for producerId \[.*\] terminated\."
        await eventually(lambda: logged(caplog, terminated) > 0)

        # the new producer controller's first message reaches the old ConsumerController after
        # its last confirmation
        entity.tell(seq_msg(1, "msg-2", new))
        delivery1.confirm_to.tell(ConsumerController.CONFIRMED)
        delivery2 = await consumer.receive_message()
        assert delivery2.message == Job("msg-2")

        delivery2.confirm_to.tell(ConsumerController.CONFIRMED)
        entity.tell(seq_msg(2, "msg-3", new))
        delivery3 = await consumer.receive_message()
        assert delivery3.message == Job("msg-3")


async def test_d7_messages_held_past_the_buffer_are_dropped_not_failing_the_entity(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # ohra's hold of D7 must not fail the entity when the new producer controller's messages
    # (and its resends) outgrow the buffer while the old ConsumerController waits for its
    # consumer: past the buffer they are dropped, as reliable delivery resends them
    caplog.set_level(logging.DEBUG, logger="ohra.actor")
    async with ActorTestKit() as testkit:
        consumer: TestProbe[ConsumerController.Delivery[Job]] = testkit.create_test_probe()
        entity = testkit.spawn(
            ShardingConsumerController.apply(
                to_probe(consumer), ShardingConsumerController.Settings(buffer_size=2)
            ),
            "entity-1",
        )
        producer_id = f"{PRODUCER_ID}-entity-1"
        old: TestProbe[Any] = testkit.create_test_probe()
        new: TestProbe[Any] = testkit.create_test_probe()

        def seq_msg(n: int, payload: str, controller: TestProbe[Any]) -> SequencedMessage:
            return ConsumerController.SequencedMessage(
                producer_id, n, Job(payload), n == 1, True, controller.ref
            )

        entity.tell(seq_msg(1, "msg-1", old))
        delivery1 = await consumer.receive_message()

        old.stop()
        terminated = r"ProducerController for producerId \[.*\] terminated\."
        await eventually(lambda: logged(caplog, terminated) > 0)

        # held until the old ConsumerController has stopped: a resend of the first, then one
        # more than the buffer
        for msg in (
            seq_msg(1, "msg-2", new),
            seq_msg(1, "msg-2", new),
            seq_msg(2, "msg-3", new),
            seq_msg(3, "msg-4", new),
        ):
            entity.tell(msg)
        delivery1.confirm_to.tell(ConsumerController.CONFIRMED)

        delivery2 = await consumer.receive_message()
        assert delivery2.message == Job("msg-2")
        delivery2.confirm_to.tell(ConsumerController.CONFIRMED)
        delivery3 = await consumer.receive_message()
        assert delivery3.message == Job("msg-3")
        assert logged(caplog, r"discarding message because buffer is full") == 1


async def test_d8_a_stale_request_next_from_a_cleaned_up_entity_is_not_credited(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # SPC:473 assumes it does not happen in practice: a RequestNext in flight from a child that
    # was cleaned up carries the same producerId as the entity's new child, so its message is
    # asked of the stopped child (lost), and the new child's Ack confirms it (SPC:605-607)
    async with ActorTestKit(manual_time=True) as testkit:
        region: Region = testkit.create_test_probe()
        next1, old_child = await entity_1_idle(testkit, region, caplog)

        # the old child gets demand and asks for more just as it is cleaned up, and the producer
        # sends to the entity again
        old_child.tell(Request(1, 5, True, False))
        scheduler(testkit).time_passes(1.0)
        next1.send_next_to.tell(ShardingEnvelope("entity-1", Job("msg-2")))

        seq2 = await next_sequenced(region)
        assert seq2.message == Job("msg-2")
        assert seq2.producer_controller != old_child
