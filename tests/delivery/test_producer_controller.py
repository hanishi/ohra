"""Apache Pekko's ProducerControllerSpec: every test but "chunk large messages", as chunking is not
ported. The consumer controller is a probe and the test tells the producer controller its
Request, Resend and Ack; ManualTime fires the resend-first timer where the Pekko test waits for
it. The tests after them cover Resend(0), ResendFirstUnconfirmed, the window expanded without
resends, and ``ProducerController._apply``, Pekko's overload with a custom send."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any, cast

from ohra import ActorRef, Behavior, ConsumerController, ProducerController
from ohra.delivery.producer_controller import Ack, Request, Resend, ResendFirstUnconfirmed
from ohra.testkit import ActorTestKit, ManualTime, TestProbe

from . import support

PRODUCER_ID = "p-1"
Job = support.Job

type RequestNext = ProducerController.RequestNext[support.Job]
type SequencedMessage = ConsumerController.SequencedMessage[support.Job]
type ConsumerCommand = ConsumerController.Command[support.Job]
MessageWithConfirmation = ProducerController.MessageWithConfirmation


@asynccontextmanager
async def kit() -> AsyncGenerator[tuple[ActorTestKit, ManualTime]]:
    async with ActorTestKit(manual_time=True) as testkit:
        yield testkit, ManualTime(testkit.system)


def spawn_producer_controller(testkit: ActorTestKit) -> ActorRef[Any]:
    """Pekko's ``spawn(ProducerController[Job](producerId, None)).unsafeUpcast[InternalCommand]``:
    the tests send it Request, Resend and Ack too."""
    behavior: Behavior[ProducerController.Command[support.Job]] = ProducerController.apply(
        PRODUCER_ID
    )
    return cast(ActorRef[Any], testkit.spawn(behavior))


def seq_msg(n: int, producer_controller: ActorRef[Any], ack: bool = False) -> SequencedMessage:
    return support.sequenced_message(PRODUCER_ID, n, producer_controller, ack)


async def test_resend_lost_initial_sequenced_message() -> None:
    async with kit() as (testkit, time):
        consumer_controller: TestProbe[ConsumerCommand] = testkit.create_test_probe()
        producer_controller = spawn_producer_controller(testkit)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.Start(producer.ref))

        producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller.ref))

        send_to = (await producer.receive_message()).send_next_to
        send_to.tell(Job("msg-1"))

        await consumer_controller.expect_message(seq_msg(1, producer_controller))

        # the ConsumerController will send initial `Request` back, but if that is lost or if the
        # first `SequencedMessage` is lost the ProducerController will resend the SequencedMessage
        await time.time_passes(1.0)
        await consumer_controller.expect_message(seq_msg(1, producer_controller))

        producer_controller.tell(Request(1, 10, True, False))
        await time.expect_no_message_for(1.1, consumer_controller)

        await testkit.stop(producer_controller)


async def test_resend_lost_sequenced_message_when_receiving_resend() -> None:
    async with kit() as (testkit, _time):
        consumer_controller: TestProbe[ConsumerCommand] = testkit.create_test_probe()
        producer_controller = spawn_producer_controller(testkit)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.Start(producer.ref))

        producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller.ref))

        (await producer.receive_message()).send_next_to.tell(Job("msg-1"))
        await consumer_controller.expect_message(seq_msg(1, producer_controller))

        producer_controller.tell(Request(1, 10, True, False))

        (await producer.receive_message()).send_next_to.tell(Job("msg-2"))
        await consumer_controller.expect_message(seq_msg(2, producer_controller))

        (await producer.receive_message()).send_next_to.tell(Job("msg-3"))
        await consumer_controller.expect_message(seq_msg(3, producer_controller))
        (await producer.receive_message()).send_next_to.tell(Job("msg-4"))
        await consumer_controller.expect_message(seq_msg(4, producer_controller))

        # let's say 3 is lost, when 4 is received the ConsumerController detects the gap and
        # sends Resend(3)
        producer_controller.tell(Resend(3))

        await consumer_controller.expect_message(seq_msg(3, producer_controller))
        await consumer_controller.expect_message(seq_msg(4, producer_controller))

        (await producer.receive_message()).send_next_to.tell(Job("msg-5"))
        await consumer_controller.expect_message(seq_msg(5, producer_controller))

        await testkit.stop(producer_controller)


async def test_resend_last_lost_sequenced_message_when_receiving_request() -> None:
    async with kit() as (testkit, _time):
        consumer_controller: TestProbe[ConsumerCommand] = testkit.create_test_probe()
        producer_controller = spawn_producer_controller(testkit)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.Start(producer.ref))

        producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller.ref))

        (await producer.receive_message()).send_next_to.tell(Job("msg-1"))
        await consumer_controller.expect_message(seq_msg(1, producer_controller))

        producer_controller.tell(Request(1, 10, True, False))

        (await producer.receive_message()).send_next_to.tell(Job("msg-2"))
        await consumer_controller.expect_message(seq_msg(2, producer_controller))

        (await producer.receive_message()).send_next_to.tell(Job("msg-3"))
        await consumer_controller.expect_message(seq_msg(3, producer_controller))
        (await producer.receive_message()).send_next_to.tell(Job("msg-4"))
        await consumer_controller.expect_message(seq_msg(4, producer_controller))

        # let's say 3 and 4 are lost, and no more messages are sent from producer
        # ConsumerController will resend Request periodically
        producer_controller.tell(Request(2, 10, True, True))

        await consumer_controller.expect_message(seq_msg(3, producer_controller))
        await consumer_controller.expect_message(seq_msg(4, producer_controller))

        (await producer.receive_message()).send_next_to.tell(Job("msg-5"))
        await consumer_controller.expect_message(seq_msg(5, producer_controller))

        await testkit.stop(producer_controller)


async def test_support_registration_of_new_consumer_controller() -> None:
    async with kit() as (testkit, time):
        producer_controller = spawn_producer_controller(testkit)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.Start(producer.ref))

        consumer_controller1: TestProbe[ConsumerCommand] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller1.ref))

        (await producer.receive_message()).send_next_to.tell(Job("msg-1"))
        await consumer_controller1.expect_message(seq_msg(1, producer_controller))

        producer_controller.tell(Request(1, 10, True, False))

        (await producer.receive_message()).send_next_to.tell(Job("msg-2"))
        (await producer.receive_message()).send_next_to.tell(Job("msg-3"))

        consumer_controller2: TestProbe[ConsumerCommand] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller2.ref))

        await consumer_controller2.expect_message(seq_msg(2, producer_controller).as_first())
        await time.expect_no_message_for(0.1, consumer_controller2)
        # if no Request confirming the first (seqNr=2) it will resend it
        await time.time_passes(0.9)
        await consumer_controller2.expect_message(seq_msg(2, producer_controller).as_first())

        producer_controller.tell(Request(2, 10, True, False))
        # then the other unconfirmed should be resent
        await consumer_controller2.expect_message(seq_msg(3, producer_controller))

        (await producer.receive_message()).send_next_to.tell(Job("msg-4"))
        await consumer_controller2.expect_message(seq_msg(4, producer_controller))

        await testkit.stop(producer_controller)


async def test_reply_to_message_with_confirmation() -> None:
    async with kit() as (testkit, _time):
        consumer_controller: TestProbe[ConsumerCommand] = testkit.create_test_probe()
        producer_controller = spawn_producer_controller(testkit)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.Start(producer.ref))

        producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller.ref))

        reply_to: TestProbe[int] = testkit.create_test_probe()

        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-1"), reply_to.ref)
        )
        await consumer_controller.expect_message(seq_msg(1, producer_controller, ack=True))
        producer_controller.tell(Request(1, 10, True, False))
        await reply_to.expect_message(1)

        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-2"), reply_to.ref)
        )
        await consumer_controller.expect_message(seq_msg(2, producer_controller, ack=True))
        producer_controller.tell(Ack(2))
        await reply_to.expect_message(2)

        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-3"), reply_to.ref)
        )
        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-4"), reply_to.ref)
        )
        await consumer_controller.expect_message(seq_msg(3, producer_controller, ack=True))
        await consumer_controller.expect_message(seq_msg(4, producer_controller, ack=True))
        # Ack(3 lost, but Ack(4) triggers reply for 3 and 4
        producer_controller.tell(Ack(4))
        await reply_to.expect_message(3)
        await reply_to.expect_message(4)

        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-5"), reply_to.ref)
        )
        await consumer_controller.expect_message(seq_msg(5, producer_controller, ack=True))
        # Ack(5) lost, but eventually a Request will trigger the reply
        producer_controller.tell(Request(5, 15, True, False))
        await reply_to.expect_message(5)

        await testkit.stop(producer_controller)


async def test_allow_restart_of_producer() -> None:
    async with kit() as (testkit, _time):
        consumer_controller: TestProbe[ConsumerCommand] = testkit.create_test_probe()
        producer_controller = spawn_producer_controller(testkit)
        producer1: TestProbe[RequestNext] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.Start(producer1.ref))

        producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller.ref))

        (await producer1.receive_message()).send_next_to.tell(Job("msg-1"))
        await consumer_controller.expect_message(seq_msg(1, producer_controller))
        producer_controller.tell(Request(1, 10, True, False))

        (await producer1.receive_message()).send_next_to.tell(Job("msg-2"))
        await consumer_controller.expect_message(seq_msg(2, producer_controller))

        assert (await producer1.receive_message()).current_seq_nr == 3

        # restart producer, new Start
        producer2: TestProbe[RequestNext] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.Start(producer2.ref))

        (await producer2.receive_message()).send_next_to.tell(Job("msg-3"))
        await consumer_controller.expect_message(seq_msg(3, producer_controller))

        (await producer2.receive_message()).send_next_to.tell(Job("msg-4"))
        await consumer_controller.expect_message(seq_msg(4, producer_controller))

        await testkit.stop(producer_controller)


async def test_without_resends_not_resend_last_lost_sequenced_message_when_receiving_request() -> (
    None
):
    async with kit() as (testkit, time):
        consumer_controller: TestProbe[ConsumerCommand] = testkit.create_test_probe()
        producer_controller = spawn_producer_controller(testkit)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.Start(producer.ref))

        producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller.ref))

        (await producer.receive_message()).send_next_to.tell(Job("msg-1"))
        await consumer_controller.expect_message(seq_msg(1, producer_controller))

        producer_controller.tell(Request(1, 10, support_resend=False, via_timeout=False))

        (await producer.receive_message()).send_next_to.tell(Job("msg-2"))
        await consumer_controller.expect_message(seq_msg(2, producer_controller))

        (await producer.receive_message()).send_next_to.tell(Job("msg-3"))
        await consumer_controller.expect_message(seq_msg(3, producer_controller))
        (await producer.receive_message()).send_next_to.tell(Job("msg-4"))
        await consumer_controller.expect_message(seq_msg(4, producer_controller))

        # let's say 3 and 4 are lost, and no more messages are sent from producer
        # ConsumerController will resend Request periodically
        producer_controller.tell(Request(2, 10, support_resend=False, via_timeout=True))

        # but 3 and 4 are not resent because supportResend = false
        await time.expect_no_message_for(0.1, consumer_controller)

        (await producer.receive_message()).send_next_to.tell(Job("msg-5"))
        await consumer_controller.expect_message(seq_msg(5, producer_controller))

        await testkit.stop(producer_controller)


async def test_without_resends_reply_to_message_with_confirmation_for_lost_messages() -> None:
    async with kit() as (testkit, _time):
        consumer_controller: TestProbe[ConsumerCommand] = testkit.create_test_probe()
        producer_controller = spawn_producer_controller(testkit)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.Start(producer.ref))

        producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller.ref))

        reply_to: TestProbe[int] = testkit.create_test_probe()

        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-1"), reply_to.ref)
        )
        await consumer_controller.expect_message(seq_msg(1, producer_controller, ack=True))
        producer_controller.tell(Request(1, 10, support_resend=False, via_timeout=False))
        await reply_to.expect_message(1)

        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-2"), reply_to.ref)
        )
        await consumer_controller.expect_message(seq_msg(2, producer_controller, ack=True))
        producer_controller.tell(Ack(2))
        await reply_to.expect_message(2)

        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-3"), reply_to.ref)
        )
        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-4"), reply_to.ref)
        )
        await consumer_controller.expect_message(seq_msg(3, producer_controller, ack=True))
        await consumer_controller.expect_message(seq_msg(4, producer_controller, ack=True))
        # Ack(3 lost, but Ack(4) triggers reply for 3 and 4
        producer_controller.tell(Ack(4))
        await reply_to.expect_message(3)
        await reply_to.expect_message(4)

        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-5"), reply_to.ref)
        )
        await consumer_controller.expect_message(seq_msg(5, producer_controller, ack=True))
        # Ack(5) lost, but eventually a Request will trigger the reply
        producer_controller.tell(Request(5, 15, support_resend=False, via_timeout=False))
        await reply_to.expect_message(5)

        await testkit.stop(producer_controller)


async def test_custom_send_is_replaced_by_a_registered_consumer_controller() -> None:
    async with kit() as (testkit, time):
        sent_to: TestProbe[ConsumerCommand] = testkit.create_test_probe()
        behavior: Behavior[ProducerController.Command[support.Job]] = ProducerController._apply(  # pyright: ignore[reportPrivateUsage]
            PRODUCER_ID, None, None, sent_to.ref.tell
        )
        producer_controller = cast(ActorRef[Any], testkit.spawn(behavior))
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.Start(producer.ref))

        # no RegisterConsumer needed: the SequencedMessages go to the custom send
        (await producer.receive_message()).send_next_to.tell(Job("msg-1"))
        await sent_to.expect_message(seq_msg(1, producer_controller))

        # as Pekko's receiveRegisterConsumer, registering replaces the send function
        consumer_controller: TestProbe[ConsumerCommand] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller.ref))
        await consumer_controller.expect_message(seq_msg(1, producer_controller))

        producer_controller.tell(Request(1, 10, True, False))
        (await producer.receive_message()).send_next_to.tell(Job("msg-2"))
        await consumer_controller.expect_message(seq_msg(2, producer_controller))
        await time.expect_no_message_for(0.1, sent_to)

        await testkit.stop(producer_controller)


async def send_three_with_two_unconfirmed(
    testkit: ActorTestKit,
) -> tuple[ActorRef[Any], TestProbe[RequestNext], TestProbe[ConsumerCommand]]:
    """msg-1 confirmed by a Request, msg-2 and msg-3 sent and unconfirmed."""
    consumer_controller: TestProbe[ConsumerCommand] = testkit.create_test_probe()
    producer_controller = spawn_producer_controller(testkit)
    producer: TestProbe[RequestNext] = testkit.create_test_probe()
    producer_controller.tell(ProducerController.Start(producer.ref))
    producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller.ref))

    (await producer.receive_message()).send_next_to.tell(Job("msg-1"))
    await consumer_controller.expect_message(seq_msg(1, producer_controller))
    producer_controller.tell(Request(1, 10, True, False))
    (await producer.receive_message()).send_next_to.tell(Job("msg-2"))
    await consumer_controller.expect_message(seq_msg(2, producer_controller))
    (await producer.receive_message()).send_next_to.tell(Job("msg-3"))
    await consumer_controller.expect_message(seq_msg(3, producer_controller))
    return producer_controller, producer, consumer_controller


async def test_resend_from_zero_marks_the_first_unconfirmed_as_first() -> None:
    async with kit() as (testkit, _time):
        (
            producer_controller,
            _producer,
            consumer_controller,
        ) = await send_three_with_two_unconfirmed(testkit)

        # a ConsumerController that received a SequencedMessage that wasn't first asks for all
        producer_controller.tell(Resend(0))
        await consumer_controller.expect_message(seq_msg(2, producer_controller))
        await consumer_controller.expect_message(seq_msg(3, producer_controller))

        # the first unconfirmed is first from now on
        producer_controller.tell(Resend(2))
        await consumer_controller.expect_message(seq_msg(2, producer_controller).as_first())
        await consumer_controller.expect_message(seq_msg(3, producer_controller))

        await testkit.stop(producer_controller)


async def test_resend_first_unconfirmed() -> None:
    async with kit() as (testkit, time):
        (
            producer_controller,
            _producer,
            consumer_controller,
        ) = await send_three_with_two_unconfirmed(testkit)

        producer_controller.tell(ResendFirstUnconfirmed())
        await consumer_controller.expect_message(seq_msg(2, producer_controller))
        await time.expect_no_message_for(0.1, consumer_controller)

        await testkit.stop(producer_controller)


async def test_without_resends_expand_the_requested_window_when_all_were_lost() -> None:
    async with kit() as (testkit, time):
        consumer_controller: TestProbe[ConsumerCommand] = testkit.create_test_probe()
        producer_controller = spawn_producer_controller(testkit)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.Start(producer.ref))
        producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller.ref))

        (await producer.receive_message()).send_next_to.tell(Job("msg-1"))
        await consumer_controller.expect_message(seq_msg(1, producer_controller))
        producer_controller.tell(Request(1, 3, support_resend=False, via_timeout=False))
        (await producer.receive_message()).send_next_to.tell(Job("msg-2"))
        await consumer_controller.expect_message(seq_msg(2, producer_controller))
        (await producer.receive_message()).send_next_to.tell(Job("msg-3"))
        await consumer_controller.expect_message(seq_msg(3, producer_controller))
        # requested up to 3: no more demand
        await time.expect_no_message_for(0.1, producer)

        # 2 and 3 lost: the retried Request asks up to 3 again, at current 4 the window is
        # expanded to 4 + (3 - 1) = 6
        producer_controller.tell(Request(1, 3, support_resend=False, via_timeout=True))
        for n in (4, 5, 6):
            request_next = await producer.receive_message()
            assert request_next.current_seq_nr == n
            request_next.send_next_to.tell(Job(f"msg-{n}"))
            await consumer_controller.expect_message(seq_msg(n, producer_controller))
        await time.expect_no_message_for(0.1, producer)

        await testkit.stop(producer_controller)


async def test_custom_send_ignores_a_register_consumer_during_initialization() -> None:
    async with kit() as (testkit, time):
        sent_to: TestProbe[ConsumerCommand] = testkit.create_test_probe()
        behavior: Behavior[ProducerController.Command[support.Job]] = ProducerController._apply(  # pyright: ignore[reportPrivateUsage]
            PRODUCER_ID, None, None, sent_to.ref.tell
        )
        producer_controller = cast(ActorRef[Any], testkit.spawn(behavior))
        consumer_controller: TestProbe[ConsumerCommand] = testkit.create_test_probe()
        producer: TestProbe[RequestNext] = testkit.create_test_probe()

        # registered before Start: the controller is still initializing
        producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller.ref))
        producer_controller.tell(ProducerController.Start(producer.ref))

        (await producer.receive_message()).send_next_to.tell(Job("msg-1"))
        await sent_to.expect_message(seq_msg(1, producer_controller))
        await time.expect_no_message_for(0.1, consumer_controller)

        await testkit.stop(producer_controller)
