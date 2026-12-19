"""Apache Pekko's DurableShardingSpec, on a one-node cluster in real time. The durable queue is
Pekko's TestDurableProducerQueue (``support.test_durable_producer_queue``) rather than the
spec's EventSourcedProducerQueue, so where Pekko expects a write on the journal probe these tests
wait for the queue's state to show it: a stored ``MessageSent`` as a higher ``current_seq_nr``, a
stored confirmation as the entity's entry in ``confirmed_seq_nr``."""

from __future__ import annotations

from contextlib import AsyncExitStack

import pytest

from ohra import (
    ActorRef,
    Behavior,
    DONE,
    ConsumerController,
    Done,
    DurableProducerQueue,
    ShardingEnvelope,
    ShardingProducerController,
)
from ohra.testkit import TestProbe

from ....delivery import support as delivery_support
from ....delivery.support import Job
from ....util import eventually
from . import support
from .support import Node
from .test_reliable_delivery_sharding import Region, RequestNext, init_consumers, logged, to_probe

PRODUCER_ID = "p-1"

type State = DurableProducerQueue.State[Job]

# Pekko's 20 s wait for a resend (issue #30489) becomes a short idle timeout
SETTINGS = ShardingProducerController.Settings(resend_first_unconfirmed_idle_timeout=1.0)


def spawn_durable_controller(
    kit: Node, region: Region, state_holder: list[State], name: str
) -> ActorRef[ShardingProducerController.Command[Job]]:
    durable: Behavior[DurableProducerQueue.Command[Job]] = (
        delivery_support.test_durable_producer_queue(0.0, state_holder)
    )
    behavior: Behavior[ShardingProducerController.Command[Job]] = ShardingProducerController.apply(
        PRODUCER_ID, region, durable, SETTINGS
    )
    return kit.spawn(behavior, name)


def confirmed_seq_nr(state_holder: list[State], entity_id: str) -> int:
    return state_holder[0].confirmed_seq_nr.get(entity_id, (0, 0))[0]


async def test_loads_initial_state_and_resends_unconfirmed(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # the consumer controller's trace log shows a message has reached it
    caplog.set_level(5, logger="ohra.actor")
    async with AsyncExitStack() as stack:
        kit = await support.single_node(stack)
        consumer_probe: TestProbe[ConsumerController.Delivery[Job]] = kit.create_test_probe()
        region = init_consumers(kit, to_probe(consumer_probe))
        state_holder: list[State] = []

        controller = spawn_durable_controller(kit, region, state_holder, "shardingController-1")
        producer_probe: TestProbe[RequestNext] = kit.create_test_probe()
        controller.tell(ShardingProducerController.Start(producer_probe.ref))

        for n in range(1, 5):
            (await producer_probe.receive_message()).send_next_to.tell(
                ShardingEnvelope("entity-1", Job(f"msg-{n}"))
            )
            # MessageSent stored
            await eventually(lambda n=n: state_holder[0].current_seq_nr == n + 1, timeout=5.0)

        # nothing confirmed yet
        assert state_holder[0].confirmed_seq_nr == {}

        delivery1 = await consumer_probe.receive_message()
        delivery1.confirm_to.tell(ConsumerController.CONFIRMED)
        await eventually(lambda: confirmed_seq_nr(state_holder, "entity-1") == 1, timeout=5.0)

        delivery2 = await consumer_probe.receive_message()
        delivery2.confirm_to.tell(ConsumerController.CONFIRMED)
        await eventually(lambda: confirmed_seq_nr(state_holder, "entity-1") == 2, timeout=5.0)

        await producer_probe.receive_message()

        # let the initial messages reach the ShardingConsumerController before stopping
        # ShardingProducerController
        delivery3 = await consumer_probe.receive_message()
        assert delivery3.message == Job("msg-3")
        assert delivery3.seq_nr == 3
        await eventually(
            lambda: logged(caplog, r"Received SequencedMessage seqNr \[4\], stashing") > 0,
            timeout=5.0,
        )

        await kit.stop(controller)

        controller2 = spawn_durable_controller(kit, region, state_holder, "shardingController2-1")
        controller2.tell(ShardingProducerController.Start(producer_probe.ref))

        # delivery3 and delivery4 are still from old shardingProducerController, that were
        # queued in ConsumerController
        delivery3.confirm_to.tell(ConsumerController.CONFIRMED)

        delivery4 = await consumer_probe.receive_message()
        assert delivery4.message == Job("msg-4")
        assert delivery4.seq_nr == 4
        # the confirmation of msg-3 went to the old dead shardingProducerController, and
        # therefore was not stored
        assert confirmed_seq_nr(state_holder, "entity-1") == 2
        delivery4.confirm_to.tell(ConsumerController.CONFIRMED)

        # now the unconfirmed are redelivered
        redelivery3 = await consumer_probe.receive_message()
        assert redelivery3.message == Job("msg-3")
        assert redelivery3.seq_nr == 1  # new ProducerController and there starting at 1
        # the confirmation of msg-4 was not stored either
        assert confirmed_seq_nr(state_holder, "entity-1") == 2
        redelivery3.confirm_to.tell(ConsumerController.CONFIRMED)
        await eventually(lambda: confirmed_seq_nr(state_holder, "entity-1") == 3, timeout=5.0)

        redelivery4 = await consumer_probe.receive_message()
        assert redelivery4.message == Job("msg-4")
        assert redelivery4.seq_nr == 2
        redelivery4.confirm_to.tell(ConsumerController.CONFIRMED)
        await eventually(lambda: confirmed_seq_nr(state_holder, "entity-1") == 4, timeout=5.0)

        next5 = await producer_probe.receive_message()
        next5.send_next_to.tell(ShardingEnvelope("entity-1", Job("msg-5")))
        await eventually(lambda: state_holder[0].current_seq_nr == 6, timeout=5.0)

        delivery5 = await consumer_probe.receive_message(5.0)
        assert delivery5.message == Job("msg-5")
        assert delivery5.seq_nr == 3
        delivery5.confirm_to.tell(ConsumerController.CONFIRMED)
        await eventually(lambda: confirmed_seq_nr(state_holder, "entity-1") == 5, timeout=5.0)

        await kit.stop(controller2)


async def test_replies_to_message_with_confirmation_after_storage() -> None:
    async with AsyncExitStack() as stack:
        kit = await support.single_node(stack)
        consumer_probe: TestProbe[ConsumerController.Delivery[Job]] = kit.create_test_probe()
        region = init_consumers(kit, to_probe(consumer_probe))
        state_holder: list[State] = []

        controller = spawn_durable_controller(kit, region, state_holder, "shardingController-1")
        producer_probe: TestProbe[RequestNext] = kit.create_test_probe()
        controller.tell(ShardingProducerController.Start(producer_probe.ref))

        reply_probe: TestProbe[Done] = kit.create_test_probe()
        (await producer_probe.receive_message()).ask_next_to.tell(
            ShardingProducerController.MessageWithConfirmation(
                "entity-1", Job("msg-1"), reply_probe.ref
            )
        )
        await reply_probe.expect_message(DONE)
        # stored before the reply
        assert state_holder[0].current_seq_nr == 2

        (await producer_probe.receive_message()).ask_next_to.tell(
            ShardingProducerController.MessageWithConfirmation(
                "entity-2", Job("msg-2"), reply_probe.ref
            )
        )
        await reply_probe.expect_message(DONE)
        assert state_holder[0].current_seq_nr == 3

        await kit.stop(controller)
