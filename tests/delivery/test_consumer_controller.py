"""Apache Pekko's ConsumerControllerSpec: every test but those of chunked messages, which are not
ported. The producer controller is a probe; ManualTime fires the resend timers where the Pekko
test waits for one."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any, cast

from ohra import ActorRef, Behavior, ConsumerController, ProducerController
from ohra.delivery.producer_controller import Ack, Request, Resend
from ohra.receptionist import Find, Listing, Receptionist, ServiceKey
from ohra.testkit import ActorTestKit, ManualTime, TestProbe

from . import support

# as the spec's config: flow-control-window = 20, resend-interval-min = 1s
SETTINGS = ConsumerController.Settings(flow_control_window=20, resend_interval_min=1.0)
WINDOW = SETTINGS.flow_control_window
PRODUCER_ID = "p-1"
CONFIRMED = ConsumerController.CONFIRMED

type Delivery = ConsumerController.Delivery[support.Job]


@asynccontextmanager
async def kit() -> AsyncGenerator[tuple[ActorTestKit, ManualTime]]:
    async with ActorTestKit(manual_time=True) as testkit:
        yield testkit, ManualTime(testkit.system)


def spawn_consumer_controller(
    testkit: ActorTestKit, settings: ConsumerController.Settings = SETTINGS
) -> ActorRef[Any]:
    """Pekko's ``spawn(ConsumerController[Job]()).unsafeUpcast[InternalCommand]``: the tests send
    it Confirmed too."""
    behavior: Behavior[ConsumerController.Command[support.Job]] = ConsumerController.apply(
        settings=settings
    )
    return cast(ActorRef[Any], testkit.spawn(behavior))


def seq_msg(
    n: int, producer_controller: TestProbe[Any], ack: bool = False
) -> ConsumerController.SequencedMessage[support.Job]:
    return support.sequenced_message(PRODUCER_ID, n, producer_controller.ref, ack)


async def expect_delivery(consumer: TestProbe[Delivery]) -> Delivery:
    return cast(Delivery, await consumer.expect_message_type(ConsumerController.Delivery))


async def test_resend_register_consumer() -> None:
    async with kit() as (testkit, time):
        consumer_controller = spawn_consumer_controller(testkit)
        producer_controller: TestProbe[Any] = testkit.create_test_probe()

        consumer_controller.tell(
            ConsumerController.RegisterToProducerController(producer_controller.ref)
        )
        await producer_controller.expect_message(
            ProducerController.RegisterConsumer(consumer_controller)
        )
        # expected resend
        await time.time_passes(1.0)
        await producer_controller.expect_message(
            ProducerController.RegisterConsumer(consumer_controller)
        )

        await testkit.stop(consumer_controller)


async def test_resend_register_consumer_when_changed_to_a_different_producer_controller() -> None:
    async with kit() as (testkit, time):
        consumer: TestProbe[Delivery] = testkit.create_test_probe()
        consumer_controller = spawn_consumer_controller(testkit)
        producer_controller1: TestProbe[Any] = testkit.create_test_probe()

        consumer_controller.tell(ConsumerController.Start(consumer.ref))
        consumer_controller.tell(
            ConsumerController.RegisterToProducerController(producer_controller1.ref)
        )
        await producer_controller1.expect_message(
            ProducerController.RegisterConsumer(consumer_controller)
        )
        consumer_controller.tell(seq_msg(1, producer_controller1))

        # change producer
        producer_controller2: TestProbe[Any] = testkit.create_test_probe()
        consumer_controller.tell(
            ConsumerController.RegisterToProducerController(producer_controller2.ref)
        )
        await producer_controller2.expect_message(
            ProducerController.RegisterConsumer(consumer_controller)
        )
        (await consumer.receive_message()).confirm_to.tell(CONFIRMED)
        # expected resend
        await time.time_passes(1.0)
        await producer_controller2.expect_message(
            ProducerController.RegisterConsumer(consumer_controller)
        )

        await testkit.stop(consumer_controller)


async def test_resend_initial_request() -> None:
    async with kit() as (testkit, time):
        consumer_controller = spawn_consumer_controller(testkit)
        producer_controller: TestProbe[Any] = testkit.create_test_probe()

        consumer_controller.tell(seq_msg(1, producer_controller))

        consumer: TestProbe[Delivery] = testkit.create_test_probe()
        consumer_controller.tell(ConsumerController.Start(consumer.ref))

        await producer_controller.expect_message(Request(0, 20, True, False))
        consumer_controller.tell(CONFIRMED)
        await producer_controller.expect_message(Request(1, 20, True, False))

        await time.time_passes(1.0)
        await producer_controller.expect_message(Request(1, 20, True, True))

        await testkit.stop(consumer_controller)


async def test_send_request_after_half_window_size() -> None:
    async with kit() as (testkit, time):
        window_size = 20
        consumer_controller = spawn_consumer_controller(testkit)
        producer_controller: TestProbe[Any] = testkit.create_test_probe()

        consumer: TestProbe[Delivery] = testkit.create_test_probe()
        consumer_controller.tell(ConsumerController.Start(consumer.ref))

        for n in range(1, window_size // 2):
            consumer_controller.tell(seq_msg(n, producer_controller))

        await producer_controller.expect_message(Request(0, window_size, True, False))
        for n in range(1, window_size // 2):
            await expect_delivery(consumer)
            consumer_controller.tell(CONFIRMED)
            if n == 1:
                await producer_controller.expect_message(Request(1, window_size, True, False))

        await time.expect_no_message_for(0.1, producer_controller)

        consumer_controller.tell(seq_msg(window_size // 2, producer_controller))

        await expect_delivery(consumer)
        await time.expect_no_message_for(0.1, producer_controller)
        consumer_controller.tell(CONFIRMED)
        await producer_controller.expect_message(
            Request(window_size // 2, window_size + window_size // 2, True, False)
        )

        await testkit.stop(consumer_controller)


async def test_detect_lost_message() -> None:
    async with kit() as (testkit, _time):
        consumer_controller = spawn_consumer_controller(testkit)
        producer_controller: TestProbe[Any] = testkit.create_test_probe()

        consumer: TestProbe[Delivery] = testkit.create_test_probe()
        consumer_controller.tell(ConsumerController.Start(consumer.ref))

        consumer_controller.tell(seq_msg(1, producer_controller))
        await expect_delivery(consumer)
        consumer_controller.tell(CONFIRMED)

        await producer_controller.expect_message(Request(0, 20, True, False))
        await producer_controller.expect_message(Request(1, 20, True, False))

        consumer_controller.tell(seq_msg(2, producer_controller))
        await expect_delivery(consumer)
        consumer_controller.tell(CONFIRMED)

        consumer_controller.tell(seq_msg(5, producer_controller))
        await producer_controller.expect_message(Resend(3))

        consumer_controller.tell(seq_msg(3, producer_controller))
        consumer_controller.tell(seq_msg(4, producer_controller))
        consumer_controller.tell(seq_msg(5, producer_controller))

        assert (await expect_delivery(consumer)).seq_nr == 3
        consumer_controller.tell(CONFIRMED)
        assert (await expect_delivery(consumer)).seq_nr == 4
        consumer_controller.tell(CONFIRMED)
        assert (await expect_delivery(consumer)).seq_nr == 5
        consumer_controller.tell(CONFIRMED)

        await testkit.stop(consumer_controller)


async def test_resend_request() -> None:
    async with kit() as (testkit, time):
        consumer_controller = spawn_consumer_controller(testkit)
        producer_controller: TestProbe[Any] = testkit.create_test_probe()

        consumer: TestProbe[Delivery] = testkit.create_test_probe()
        consumer_controller.tell(ConsumerController.Start(consumer.ref))

        consumer_controller.tell(seq_msg(1, producer_controller))
        await expect_delivery(consumer)
        consumer_controller.tell(CONFIRMED)

        await producer_controller.expect_message(Request(0, 20, True, False))
        await producer_controller.expect_message(Request(1, 20, True, False))

        consumer_controller.tell(seq_msg(2, producer_controller))
        await expect_delivery(consumer)
        consumer_controller.tell(CONFIRMED)
        await time.time_passes(1.0)
        await producer_controller.expect_message(Request(2, 20, True, True))

        consumer_controller.tell(seq_msg(3, producer_controller))
        assert (await expect_delivery(consumer)).seq_nr == 3
        consumer_controller.tell(CONFIRMED)
        await time.time_passes(1.0)
        await producer_controller.expect_message(Request(3, 20, True, True))

        # exponential back, so now it should be more than 1 sec
        await time.expect_no_message_for(1.1, producer_controller)
        await time.time_passes(0.4)
        await producer_controller.expect_message(Request(3, 20, True, True))

        await testkit.stop(consumer_controller)


async def test_stash_while_waiting_for_consumer_confirmation() -> None:
    async with kit() as (testkit, time):
        consumer_controller = spawn_consumer_controller(testkit)
        producer_controller: TestProbe[Any] = testkit.create_test_probe()

        consumer: TestProbe[Delivery] = testkit.create_test_probe()
        consumer_controller.tell(ConsumerController.Start(consumer.ref))

        consumer_controller.tell(seq_msg(1, producer_controller))
        await expect_delivery(consumer)
        consumer_controller.tell(CONFIRMED)

        await producer_controller.expect_message(Request(0, 20, True, False))
        await producer_controller.expect_message(Request(1, 20, True, False))

        consumer_controller.tell(seq_msg(2, producer_controller))
        await expect_delivery(consumer)
        consumer_controller.tell(seq_msg(3, producer_controller))
        consumer_controller.tell(seq_msg(4, producer_controller))
        await time.expect_no_message_for(0.1, consumer)

        consumer_controller.tell(CONFIRMED)
        assert (await expect_delivery(consumer)).seq_nr == 3
        consumer_controller.tell(CONFIRMED)
        assert (await expect_delivery(consumer)).seq_nr == 4
        consumer_controller.tell(CONFIRMED)

        consumer_controller.tell(seq_msg(5, producer_controller))
        consumer_controller.tell(seq_msg(6, producer_controller))
        consumer_controller.tell(seq_msg(7, producer_controller))

        # ProducerController may resend unconfirmed
        consumer_controller.tell(seq_msg(5, producer_controller))
        consumer_controller.tell(seq_msg(6, producer_controller))
        consumer_controller.tell(seq_msg(7, producer_controller))
        consumer_controller.tell(seq_msg(8, producer_controller))

        assert (await expect_delivery(consumer)).seq_nr == 5
        consumer_controller.tell(CONFIRMED)
        assert (await expect_delivery(consumer)).seq_nr == 6
        consumer_controller.tell(CONFIRMED)
        assert (await expect_delivery(consumer)).seq_nr == 7
        consumer_controller.tell(CONFIRMED)
        assert (await expect_delivery(consumer)).seq_nr == 8
        consumer_controller.tell(CONFIRMED)

        await time.expect_no_message_for(0.1, consumer)

        await testkit.stop(consumer_controller)


async def test_optionally_ack_messages() -> None:
    async with kit() as (testkit, _time):
        consumer_controller = spawn_consumer_controller(testkit)
        producer_controller: TestProbe[Any] = testkit.create_test_probe()

        consumer: TestProbe[Delivery] = testkit.create_test_probe()
        consumer_controller.tell(ConsumerController.Start(consumer.ref))

        consumer_controller.tell(seq_msg(1, producer_controller, ack=True))
        await expect_delivery(consumer)
        consumer_controller.tell(CONFIRMED)

        await producer_controller.expect_message(Request(0, 20, True, False))
        await producer_controller.expect_message(Request(1, 20, True, False))

        consumer_controller.tell(seq_msg(2, producer_controller, ack=True))
        await expect_delivery(consumer)
        consumer_controller.tell(CONFIRMED)
        await producer_controller.expect_message(Ack(2))

        consumer_controller.tell(seq_msg(3, producer_controller, ack=True))
        consumer_controller.tell(seq_msg(4, producer_controller, ack=False))
        consumer_controller.tell(seq_msg(5, producer_controller, ack=True))

        assert (await expect_delivery(consumer)).seq_nr == 3
        consumer_controller.tell(CONFIRMED)
        await producer_controller.expect_message(Ack(3))
        assert (await expect_delivery(consumer)).seq_nr == 4
        consumer_controller.tell(CONFIRMED)
        assert (await expect_delivery(consumer)).seq_nr == 5
        consumer_controller.tell(CONFIRMED)
        await producer_controller.expect_message(Ack(5))

        await testkit.stop(consumer_controller)


async def test_allow_restart_of_consumer() -> None:
    async with kit() as (testkit, _time):
        consumer_controller = spawn_consumer_controller(testkit)
        producer_controller: TestProbe[Any] = testkit.create_test_probe()

        consumer1: TestProbe[Delivery] = testkit.create_test_probe()
        consumer_controller.tell(ConsumerController.Start(consumer1.ref))

        consumer_controller.tell(seq_msg(1, producer_controller))
        await expect_delivery(consumer1)
        consumer_controller.tell(CONFIRMED)

        await producer_controller.expect_message(Request(0, 20, True, False))
        await producer_controller.expect_message(Request(1, 20, True, False))

        consumer_controller.tell(seq_msg(2, producer_controller))
        await expect_delivery(consumer1)
        consumer_controller.tell(CONFIRMED)

        consumer_controller.tell(seq_msg(3, producer_controller))
        assert (await expect_delivery(consumer1)).seq_nr == 3

        # restart consumer, before Confirmed(3)
        consumer2: TestProbe[Delivery] = testkit.create_test_probe()
        consumer_controller.tell(ConsumerController.Start(consumer2.ref))

        assert (await expect_delivery(consumer2)).seq_nr == 3
        consumer_controller.tell(CONFIRMED)

        consumer_controller.tell(seq_msg(4, producer_controller))
        assert (await expect_delivery(consumer2)).seq_nr == 4
        consumer_controller.tell(CONFIRMED)

        await testkit.stop(consumer_controller)


async def test_stop_consumer_controller_when_consumer_is_stopped() -> None:
    async with kit() as (testkit, _time):
        consumer_controller = spawn_consumer_controller(testkit)
        producer_controller: TestProbe[Any] = testkit.create_test_probe()

        consumer1: TestProbe[Delivery] = testkit.create_test_probe()
        consumer_controller.tell(ConsumerController.Start(consumer1.ref))

        consumer_controller.tell(seq_msg(1, producer_controller))
        await expect_delivery(consumer1)
        consumer_controller.tell(CONFIRMED)

        consumer1.stop()
        await testkit.create_test_probe().expect_terminated(consumer_controller)


async def test_stop_consumer_controller_when_consumer_is_stopped_before_first_message() -> None:
    async with kit() as (testkit, _time):
        consumer_controller = spawn_consumer_controller(testkit)

        consumer1: TestProbe[Delivery] = testkit.create_test_probe()
        consumer_controller.tell(ConsumerController.Start(consumer1.ref))

        consumer1.stop()
        await testkit.create_test_probe().expect_terminated(consumer_controller)


async def test_deduplicate_resend_of_first_message() -> None:
    async with kit() as (testkit, time):
        consumer_controller = spawn_consumer_controller(testkit)
        producer_controller: TestProbe[Any] = testkit.create_test_probe()

        consumer: TestProbe[Delivery] = testkit.create_test_probe()
        consumer_controller.tell(ConsumerController.Start(consumer.ref))

        consumer_controller.tell(seq_msg(1, producer_controller))
        await producer_controller.expect_message(Request(0, 20, True, False))
        # that Request will typically cancel the resending of first, but in unlucky timing it may
        # happen
        consumer_controller.tell(seq_msg(1, producer_controller))
        (await consumer.receive_message()).confirm_to.tell(CONFIRMED)
        await producer_controller.expect_message(Request(1, 20, True, False))
        consumer_controller.tell(seq_msg(1, producer_controller))
        # deduplicated, not delivered again
        await time.expect_no_message_for(0.1, consumer)

        # but if the ProducerController is changed it will not be deduplicated
        producer_controller2: TestProbe[Any] = testkit.create_test_probe()
        consumer_controller.tell(seq_msg(1, producer_controller2))
        await producer_controller2.expect_message(Request(0, 20, True, False))
        (await consumer.receive_message()).confirm_to.tell(CONFIRMED)
        await producer_controller2.expect_message(Request(1, 20, True, False))

        await testkit.stop(consumer_controller)


async def test_request_window_after_first() -> None:
    async with kit() as (testkit, _time):
        consumer_controller = spawn_consumer_controller(testkit)
        producer_controller: TestProbe[Any] = testkit.create_test_probe()

        consumer: TestProbe[Delivery] = testkit.create_test_probe()
        consumer_controller.tell(ConsumerController.Start(consumer.ref))

        consumer_controller.tell(seq_msg(1, producer_controller))
        await producer_controller.expect_message(Request(0, WINDOW, True, False))
        (await consumer.receive_message()).confirm_to.tell(CONFIRMED)

        # and if the ProducerController is changed
        producer_controller2: TestProbe[Any] = testkit.create_test_probe()
        consumer_controller.tell(seq_msg(23, producer_controller2).as_first())
        await producer_controller2.expect_message(Request(0, 23 + WINDOW - 1, True, False))
        (await consumer.receive_message()).confirm_to.tell(CONFIRMED)

        producer_controller3: TestProbe[Any] = testkit.create_test_probe()
        consumer_controller.tell(seq_msg(7, producer_controller3).as_first())
        await producer_controller3.expect_message(Request(0, 7 + WINDOW - 1, True, False))
        (await consumer.receive_message()).confirm_to.tell(CONFIRMED)

        await testkit.stop(consumer_controller)


async def test_handle_first_message_when_waiting_for_lost() -> None:
    async with kit() as (testkit, _time):
        consumer_controller = spawn_consumer_controller(testkit)
        producer_controller: TestProbe[Any] = testkit.create_test_probe()

        consumer: TestProbe[Delivery] = testkit.create_test_probe()

        # while waiting for Start the SequencedMessage will be stashed
        consumer_controller.tell(seq_msg(44, producer_controller))
        consumer_controller.tell(seq_msg(41, producer_controller).as_first())
        consumer_controller.tell(seq_msg(45, producer_controller))

        consumer_controller.tell(ConsumerController.Start(consumer.ref))
        # unstashed 44, 41, 45
        # 44 is not first so will trigger a full Resend, and also clears stashed messages
        await producer_controller.expect_message(Resend(0))
        consumer_controller.tell(seq_msg(41, producer_controller).as_first())
        consumer_controller.tell(seq_msg(42, producer_controller))
        consumer_controller.tell(seq_msg(43, producer_controller))
        consumer_controller.tell(seq_msg(44, producer_controller))
        consumer_controller.tell(seq_msg(45, producer_controller))

        # and 41 is first, which will trigger the initial Request
        await producer_controller.expect_message(Request(0, 60, True, False))

        assert (await expect_delivery(consumer)).seq_nr == 41
        consumer_controller.tell(CONFIRMED)
        await producer_controller.expect_message(Request(41, 60, True, False))

        for n in (42, 43, 44, 45):
            assert (await expect_delivery(consumer)).seq_nr == n
            consumer_controller.tell(CONFIRMED)

        consumer_controller.tell(seq_msg(46, producer_controller))
        assert (await expect_delivery(consumer)).seq_nr == 46
        consumer_controller.tell(CONFIRMED)

        await testkit.stop(consumer_controller)


async def test_send_ack_when_stopped() -> None:
    async with kit() as (testkit, _time):
        consumer_controller = spawn_consumer_controller(testkit)
        producer_controller: TestProbe[Any] = testkit.create_test_probe()

        consumer1: TestProbe[Delivery] = testkit.create_test_probe()
        consumer_controller.tell(ConsumerController.Start(consumer1.ref))

        consumer_controller.tell(seq_msg(1, producer_controller))
        await expect_delivery(consumer1)
        await producer_controller.expect_message_type(Request)
        consumer_controller.tell(CONFIRMED)
        await producer_controller.expect_message_type(Request)

        consumer_controller.tell(seq_msg(2, producer_controller))
        await expect_delivery(consumer1)
        consumer_controller.tell(CONFIRMED)

        consumer_controller.tell(seq_msg(3, producer_controller))
        await expect_delivery(consumer1)

        # now we know that the ConsumerController has received Confirmed for 2,
        # and 3 is still not confirmed
        await testkit.stop(consumer_controller)
        await producer_controller.expect_message(Ack(2))


async def test_support_graceful_stopping() -> None:
    async with kit() as (testkit, _time):
        consumer_controller = spawn_consumer_controller(testkit)
        producer_controller: TestProbe[Any] = testkit.create_test_probe()

        consumer: TestProbe[Delivery] = testkit.create_test_probe()
        consumer_controller.tell(ConsumerController.Start(consumer.ref))

        consumer_controller.tell(seq_msg(1, producer_controller))
        await expect_delivery(consumer)
        await producer_controller.expect_message_type(Request)
        consumer_controller.tell(CONFIRMED)
        await producer_controller.expect_message_type(Request)

        consumer_controller.tell(seq_msg(2, producer_controller))
        assert (await expect_delivery(consumer)).message == support.Job("msg-2")
        consumer_controller.tell(seq_msg(3, producer_controller))
        consumer_controller.tell(seq_msg(4, producer_controller))

        consumer_controller.tell(ConsumerController.DeliverThenStop())

        consumer_controller.tell(CONFIRMED)  # 2
        assert (await expect_delivery(consumer)).message == support.Job("msg-3")
        consumer_controller.tell(seq_msg(5, producer_controller))
        consumer_controller.tell(CONFIRMED)
        assert (await expect_delivery(consumer)).message == support.Job("msg-4")
        consumer_controller.tell(CONFIRMED)
        assert (await expect_delivery(consumer)).message == support.Job("msg-5")
        consumer_controller.tell(CONFIRMED)

        await consumer.expect_terminated(consumer_controller)

        await testkit.stop(consumer_controller)
        # one Ack from postStop, and another from Behaviors.stopped callback after final Confirmed
        await producer_controller.expect_message(Ack(4))
        await producer_controller.expect_message(Ack(5))


async def test_without_resending_accept_lost_message() -> None:
    async with kit() as (testkit, _time):
        consumer_controller = spawn_consumer_controller(
            testkit,
            ConsumerController.Settings(
                flow_control_window=20, resend_interval_min=1.0, only_flow_control=True
            ),
        )
        producer_controller: TestProbe[Any] = testkit.create_test_probe()

        consumer: TestProbe[Delivery] = testkit.create_test_probe()
        consumer_controller.tell(ConsumerController.Start(consumer.ref))

        consumer_controller.tell(seq_msg(1, producer_controller))
        await expect_delivery(consumer)
        consumer_controller.tell(CONFIRMED)

        await producer_controller.expect_message(
            Request(0, 20, support_resend=False, via_timeout=False)
        )
        await producer_controller.expect_message(
            Request(1, 20, support_resend=False, via_timeout=False)
        )

        # skipping 2
        consumer_controller.tell(seq_msg(3, producer_controller))
        assert (await expect_delivery(consumer)).seq_nr == 3
        consumer_controller.tell(CONFIRMED)
        consumer_controller.tell(seq_msg(4, producer_controller))
        assert (await expect_delivery(consumer)).seq_nr == 4
        consumer_controller.tell(CONFIRMED)

        # skip many
        consumer_controller.tell(seq_msg(35, producer_controller))
        assert (await expect_delivery(consumer)).seq_nr == 35
        consumer_controller.tell(CONFIRMED)

        await testkit.stop(consumer_controller)


async def test_discard_a_full_stash_while_registering_to_a_new_producer_controller() -> None:
    """Each stashed message from the old producer controller is discarded and unstashes the
    next: with a large window the chain is as long as the stash, and the controller lives."""
    async with kit() as (testkit, _time):
        window = 400
        consumer_controller = spawn_consumer_controller(
            testkit,
            ConsumerController.Settings(flow_control_window=window, resend_interval_min=1.0),
        )
        producer_controller1: TestProbe[Any] = testkit.create_test_probe()
        producer_controller2: TestProbe[Any] = testkit.create_test_probe()

        consumer: TestProbe[Delivery] = testkit.create_test_probe()
        consumer_controller.tell(ConsumerController.Start(consumer.ref))

        consumer_controller.tell(seq_msg(1, producer_controller1))
        await expect_delivery(consumer)
        consumer_controller.tell(
            ConsumerController.RegisterToProducerController(producer_controller2.ref)
        )
        await producer_controller2.expect_message(
            ProducerController.RegisterConsumer(consumer_controller)
        )
        for n in range(2, window + 1):
            consumer_controller.tell(seq_msg(n, producer_controller1))
        consumer_controller.tell(CONFIRMED)

        consumer_controller.tell(seq_msg(1, producer_controller2))
        await producer_controller2.expect_message(Request(0, window, True, False))
        assert (await expect_delivery(consumer)).seq_nr == 1

        await testkit.stop(consumer_controller)


async def test_registers_with_the_receptionist_under_its_service_key() -> None:
    async with kit() as (testkit, _time):
        key: ServiceKey[ConsumerController.Command[support.Job]] = ServiceKey("consumers")
        behavior: Behavior[ConsumerController.Command[support.Job]] = ConsumerController.apply(
            key, SETTINGS
        )
        consumer_controller = testkit.spawn(behavior)
        listings: TestProbe[Listing[ConsumerController.Command[support.Job]]] = (
            testkit.create_test_probe()
        )
        receptionist = Receptionist(testkit.system).ref

        async def registered() -> None:
            receptionist.tell(Find(key, listings.ref))
            listing = await listings.receive_message()
            assert listing.service_instances == frozenset({consumer_controller})

        await listings.await_assert(registered)

        await testkit.stop(consumer_controller)
