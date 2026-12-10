"""Apache Pekko's ReliableDeliverySpec: every test, without ReliableDeliveryChunkedSpec, as
chunking is not ported. A producer controller and a consumer controller on one node, with Pekko's
TestProducer and TestConsumer, running in real time as Pekko's do; each test ends on the
consumer's ``Collected``."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import pytest

from ohra import ActorRef, Behavior, ConsumerController, ProducerController
from ohra.testkit import ActorTestKit, TestProbe

from . import support

# as the spec's config: flow-control-window = 20
SETTINGS = ConsumerController.Settings(flow_control_window=20)
PRODUCER_ID = "p-1"
CONSUMER_DELAY = support.TestConsumer.DEFAULT_CONSUMER_DELAY
PRODUCER_DELAY = support.TestProducer.DEFAULT_PRODUCER_DELAY
Job = support.Job

type Collected = support.TestConsumer.Collected
type ConsumerCommand = ConsumerController.Command[support.Job]
type ProducerCommand = ProducerController.Command[support.Job]


@asynccontextmanager
async def kit() -> AsyncGenerator[ActorTestKit]:
    async with ActorTestKit() as testkit:
        yield testkit


def spawn_consumer_controller(testkit: ActorTestKit) -> ActorRef[ConsumerCommand]:
    behavior: Behavior[ConsumerCommand] = ConsumerController.apply(settings=SETTINGS)
    return testkit.spawn(behavior)


def spawn_producer_controller(testkit: ActorTestKit) -> ActorRef[ProducerCommand]:
    behavior: Behavior[ProducerCommand] = ProducerController.apply(PRODUCER_ID)
    return testkit.spawn(behavior)


async def with_delays(producer_delay: float, consumer_delay: float) -> None:
    """Pekko's ``testWithDelays``."""
    async with kit() as testkit:
        consumer_end_probe: TestProbe[Collected] = testkit.create_test_probe()
        consumer_controller = spawn_consumer_controller(testkit)
        testkit.spawn(
            support.TestConsumer.apply(
                consumer_delay, 42, consumer_end_probe.ref, consumer_controller
            )
        )

        producer_controller = spawn_producer_controller(testkit)
        producer = testkit.spawn(support.TestProducer.apply(producer_delay, producer_controller))

        consumer_controller.tell(
            ConsumerController.RegisterToProducerController(producer_controller)
        )

        await consumer_end_probe.receive_message(5.0)

        await testkit.stop(producer)
        await testkit.stop(producer_controller)
        await testkit.stop(consumer_controller)


async def test_illustrate_point_to_point_usage() -> None:
    await with_delays(PRODUCER_DELAY, CONSUMER_DELAY)


@pytest.mark.xfail(
    strict=True,
    reason="ohra handles a watched actor's Terminated (and a watch_with message) as a system "
    "message, before the user messages already queued; Apache Pekko's watchedActorTerminated "
    "enqueues it behind them. The TestConsumer confirms 42 and stops, so the consumer "
    "controller stops before it reads Confirmed for 42, and the ask for 42 is never replied.",
)
async def test_illustrate_point_to_point_usage_with_ask() -> None:
    async with kit() as testkit:
        consumer_end_probe: TestProbe[Collected] = testkit.create_test_probe()
        consumer_controller = spawn_consumer_controller(testkit)
        testkit.spawn(
            support.TestConsumer.apply(
                CONSUMER_DELAY, 42, consumer_end_probe.ref, consumer_controller
            )
        )

        reply_probe: TestProbe[int] = testkit.create_test_probe()

        producer_controller = spawn_producer_controller(testkit)
        producer = testkit.spawn(
            support.TestProducerWithAsk.apply(PRODUCER_DELAY, reply_probe.ref, producer_controller)
        )

        consumer_controller.tell(
            ConsumerController.RegisterToProducerController(producer_controller)
        )

        message_count = (await consumer_end_probe.receive_message(5.0)).message_count
        assert set(await reply_probe.receive_messages(message_count, 5.0)) == set(range(1, 43))

        await testkit.stop(producer)
        await testkit.stop(producer_controller)
        await testkit.stop(consumer_controller)


async def test_slow_producer_and_fast_consumer() -> None:
    await with_delays(producer_delay=0.030, consumer_delay=0.0)


async def test_fast_producer_and_slow_consumer() -> None:
    await with_delays(producer_delay=0.0, consumer_delay=0.030)


async def test_fast_producer_and_fast_consumer() -> None:
    await with_delays(producer_delay=0.0, consumer_delay=0.0)


async def test_allow_replacement_of_destination() -> None:
    async with kit() as testkit:
        consumer_end_probe: TestProbe[Collected] = testkit.create_test_probe()
        consumer_controller = spawn_consumer_controller(testkit)
        testkit.spawn(
            support.TestConsumer.apply(
                CONSUMER_DELAY, 42, consumer_end_probe.ref, consumer_controller
            )
        )

        producer_controller = spawn_producer_controller(testkit)
        producer = testkit.spawn(support.TestProducer.apply(PRODUCER_DELAY, producer_controller))

        consumer_controller.tell(
            ConsumerController.RegisterToProducerController(producer_controller)
        )

        await consumer_end_probe.receive_message(5.0)
        await consumer_end_probe.expect_terminated(consumer_controller)

        consumer_end_probe2: TestProbe[Collected] = testkit.create_test_probe()
        consumer_controller2 = spawn_consumer_controller(testkit)
        testkit.spawn(
            support.TestConsumer.apply(
                CONSUMER_DELAY, 42, consumer_end_probe2.ref, consumer_controller2
            )
        )
        consumer_controller2.tell(
            ConsumerController.RegisterToProducerController(producer_controller)
        )

        await consumer_end_probe2.receive_message(5.0)

        await testkit.stop(producer)
        await testkit.stop(producer_controller)
        await testkit.stop(consumer_controller2)


async def test_allow_replacement_of_producer() -> None:
    async with kit() as testkit:
        consumer_probe: TestProbe[ConsumerController.Delivery[support.Job]] = (
            testkit.create_test_probe()
        )
        consumer_controller = spawn_consumer_controller(testkit)
        consumer_controller.tell(ConsumerController.Start(consumer_probe.ref))

        producer_controller1 = spawn_producer_controller(testkit)
        producer_probe1: TestProbe[ProducerController.RequestNext[support.Job]] = (
            testkit.create_test_probe()
        )
        producer_controller1.tell(ProducerController.Start(producer_probe1.ref))

        producer_controller1.tell(ProducerController.RegisterConsumer(consumer_controller))

        (await producer_probe1.receive_message()).send_next_to.tell(Job("msg-1"))
        delivery1 = await consumer_probe.receive_message()
        assert delivery1.message == Job("msg-1")
        delivery1.confirm_to.tell(ConsumerController.CONFIRMED)

        (await producer_probe1.receive_message()).send_next_to.tell(Job("msg-2"))
        delivery2 = await consumer_probe.receive_message()
        assert delivery2.message == Job("msg-2")
        delivery2.confirm_to.tell(ConsumerController.CONFIRMED)

        # replace producer
        await testkit.stop(producer_controller1)
        await producer_probe1.expect_terminated(producer_controller1)
        producer_controller2 = spawn_producer_controller(testkit)
        producer_probe2: TestProbe[ProducerController.RequestNext[support.Job]] = (
            testkit.create_test_probe()
        )
        producer_controller2.tell(ProducerController.Start(producer_probe2.ref))
        producer_controller2.tell(ProducerController.RegisterConsumer(consumer_controller))

        (await producer_probe2.receive_message()).send_next_to.tell(Job("msg-3"))
        delivery3 = await consumer_probe.receive_message()
        assert delivery3.message == Job("msg-3")
        delivery3.confirm_to.tell(ConsumerController.CONFIRMED)

        (await producer_probe2.receive_message()).send_next_to.tell(Job("msg-4"))
        delivery4 = await consumer_probe.receive_message()
        assert delivery4.message == Job("msg-4")
        delivery4.confirm_to.tell(ConsumerController.CONFIRMED)

        await testkit.stop(producer_controller2)
        await testkit.stop(consumer_controller)
