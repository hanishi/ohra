"""Apache Pekko's DurableProducerControllerSpec: every test but "store chunked messages" and "load
initial state but don't resend partially stored chunked messages", as chunking is not ported. The
durable queue is Pekko's TestDurableProducerQueue (``support.test_durable_producer_queue``), the
consumer controller a probe; ManualTime keeps the resend-first timer and the durable queue's ask
timeouts from firing. The tests after them cover the load and store retries, their giving up and
the durable queue stopping, with a durable queue that forwards its commands to a probe."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any, cast

import pytest

from ohra import (
    ActorContext,
    ActorRef,
    Behavior,
    Behaviors,
    ConsumerController,
    DurableProducerQueue,
    ProducerController,
)
from ohra.delivery import producer_controller as producer_controller_module
from ohra.delivery.producer_controller import Ack, Request
from ohra.testkit import ActorTestKit, ManualTime, TestProbe

from . import support

PRODUCER_ID = "p-1"
NO_QUALIFIER = DurableProducerQueue.NO_QUALIFIER
TEST_TIMESTAMP = support.TEST_TIMESTAMP
Job = support.Job
State = DurableProducerQueue.State
MessageSent = DurableProducerQueue.MessageSent
MessageWithConfirmation = ProducerController.MessageWithConfirmation

type RequestNext = ProducerController.RequestNext[support.Job]
type SequencedMessage = ConsumerController.SequencedMessage[support.Job]
type ConsumerCommand = ConsumerController.Command[support.Job]
type DurableQueueCommand = DurableProducerQueue.Command[support.Job]


@asynccontextmanager
async def kit() -> AsyncGenerator[tuple[ActorTestKit, ManualTime]]:
    async with ActorTestKit(manual_time=True) as testkit:
        yield testkit, ManualTime(testkit.system)


def spawn_producer_controller(
    testkit: ActorTestKit,
    durable: Behavior[DurableQueueCommand],
    settings: ProducerController.Settings | None = None,
) -> ActorRef[Any]:
    """Pekko's ``spawn(ProducerController[Job](producerId, Some(durable)))``, upcast: the tests
    send it Request and Ack too."""
    behavior: Behavior[ProducerController.Command[support.Job]] = ProducerController.apply(
        PRODUCER_ID, durable, settings
    )
    return cast(ActorRef[Any], testkit.spawn(behavior))


def seq_msg(n: int, producer_controller: ActorRef[Any], ack: bool = False) -> SequencedMessage:
    return support.sequenced_message(PRODUCER_ID, n, producer_controller, ack)


async def test_load_initial_state_and_resend_unconfirmed() -> None:
    async with kit() as (testkit, time):
        consumer_controller: TestProbe[ConsumerCommand] = testkit.create_test_probe()

        initial: State[support.Job] = State(
            current_seq_nr=5,
            highest_confirmed_seq_nr=2,
            confirmed_seq_nr={NO_QUALIFIER: (2, TEST_TIMESTAMP)},
            unconfirmed=(
                MessageSent(3, Job("msg-3"), False, NO_QUALIFIER, TEST_TIMESTAMP),
                MessageSent(4, Job("msg-4"), False, NO_QUALIFIER, TEST_TIMESTAMP),
            ),
        )
        durable: Behavior[DurableQueueCommand] = support.test_durable_producer_queue(
            0.0, [initial]
        )

        producer_controller = spawn_producer_controller(testkit, durable)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.Start(producer.ref))

        producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller.ref))

        # no request to producer since it has unconfirmed to begin with
        await time.expect_no_message_for(0.1, producer)

        await consumer_controller.expect_message(seq_msg(3, producer_controller).as_first())
        await time.expect_no_message_for(0.05, consumer_controller)
        producer_controller.tell(Request(3, 13, True, False))
        await consumer_controller.expect_message(seq_msg(4, producer_controller))

        send_to = (await producer.receive_message()).send_next_to
        send_to.tell(Job("msg-5"))
        await consumer_controller.expect_message(seq_msg(5, producer_controller))

        await testkit.stop(producer_controller)


async def test_store_confirmations() -> None:
    async with kit() as (testkit, _time):
        consumer_controller: TestProbe[ConsumerCommand] = testkit.create_test_probe()

        state_holder: list[State[support.Job]] = [State.empty()]
        durable: Behavior[DurableQueueCommand] = support.test_durable_producer_queue(
            0.0, state_holder, lambda _: False
        )

        producer_controller = spawn_producer_controller(testkit, durable)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.Start(producer.ref))

        producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller.ref))

        def stored(expected: State[support.Job]) -> None:
            assert state_holder[0] == expected

        (await producer.receive_message()).send_next_to.tell(Job("msg-1"))
        await consumer_controller.expect_message(seq_msg(1, producer_controller))
        await producer.await_assert(
            lambda: stored(
                State(
                    2,
                    0,
                    {},
                    (MessageSent(1, Job("msg-1"), False, NO_QUALIFIER, TEST_TIMESTAMP),),
                )
            )
        )
        producer_controller.tell(Request(1, 10, True, False))
        await producer.await_assert(
            lambda: stored(State(2, 1, {NO_QUALIFIER: (1, TEST_TIMESTAMP)}, ()))
        )

        reply_to: TestProbe[int] = testkit.create_test_probe()
        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-2"), reply_to.ref)
        )
        await consumer_controller.expect_message(seq_msg(2, producer_controller, ack=True))
        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-3"), reply_to.ref)
        )
        await consumer_controller.expect_message(seq_msg(3, producer_controller, ack=True))
        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-4"), reply_to.ref)
        )
        await consumer_controller.expect_message(seq_msg(4, producer_controller, ack=True))
        producer_controller.tell(Ack(3))
        await producer.await_assert(
            lambda: stored(
                State(
                    5,
                    3,
                    {NO_QUALIFIER: (3, TEST_TIMESTAMP)},
                    (MessageSent(4, Job("msg-4"), True, NO_QUALIFIER, TEST_TIMESTAMP),),
                )
            )
        )

        await testkit.stop(producer_controller)


async def test_reply_to_message_with_confirmation_after_storage() -> None:
    async with kit() as (testkit, _time):
        consumer_controller: TestProbe[ConsumerCommand] = testkit.create_test_probe()

        empty: State[support.Job] = State.empty()
        durable: Behavior[DurableQueueCommand] = support.test_durable_producer_queue(0.0, [empty])

        producer_controller = spawn_producer_controller(testkit, durable)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.Start(producer.ref))

        producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller.ref))

        reply_to: TestProbe[int] = testkit.create_test_probe()

        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-1"), reply_to.ref)
        )
        await reply_to.expect_message(1)

        await consumer_controller.expect_message(seq_msg(1, producer_controller, ack=True))
        producer_controller.tell(Request(1, 10, True, False))

        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-2"), reply_to.ref)
        )
        await reply_to.expect_message(2)

        await testkit.stop(producer_controller)


async def test_resume_correctly_after_restart_with_empty_unconfirmed_buffer() -> None:
    async with kit() as (testkit, _time):
        consumer_controller: TestProbe[ConsumerCommand] = testkit.create_test_probe()

        # Simulate a restart where all messages up to seqNr 4 were confirmed before shutdown.
        # The unconfirmed buffer is empty.
        initial: State[support.Job] = State(
            current_seq_nr=5,
            highest_confirmed_seq_nr=4,
            confirmed_seq_nr={NO_QUALIFIER: (4, TEST_TIMESTAMP)},
            unconfirmed=(),
        )
        durable: Behavior[DurableQueueCommand] = support.test_durable_producer_queue(
            0.0, [initial]
        )

        producer_controller = spawn_producer_controller(testkit, durable)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.Start(producer.ref))
        producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller.ref))

        # RequestNext should carry the restored seqNr (5), not 1.
        request_next = await producer.receive_message()
        assert request_next.current_seq_nr == 5

        # Sending a message must succeed without crashing and must be delivered with seqNr 5.
        request_next.send_next_to.tell(Job("msg-5"))
        await consumer_controller.expect_message(seq_msg(5, producer_controller).as_first())

        await testkit.stop(producer_controller)


# a 1 s timeout for the durable queue's asks, given up after 3 attempts
RETRY_SETTINGS = ProducerController.Settings(
    durable_queue_request_timeout=1.0, durable_queue_retry_attempts=3
)


def forwarding_queue(queue: TestProbe[DurableQueueCommand]) -> Behavior[DurableQueueCommand]:
    """A durable queue that forwards its commands to ``queue``: the test replies, or does not."""

    @Behaviors.receive
    def on_message(
        _ctx: ActorContext[DurableQueueCommand], cmd: DurableQueueCommand
    ) -> Behavior[DurableQueueCommand]:
        queue.ref.tell(cmd)
        return Behaviors.same

    return on_message


async def expect_load_state(
    queue: TestProbe[DurableQueueCommand],
) -> DurableProducerQueue.LoadState[support.Job]:
    return cast(
        DurableProducerQueue.LoadState[support.Job],
        await queue.expect_message_type(DurableProducerQueue.LoadState),
    )


async def expect_store_message_sent(
    queue: TestProbe[DurableQueueCommand],
) -> DurableProducerQueue.StoreMessageSent[support.Job]:
    return cast(
        DurableProducerQueue.StoreMessageSent[support.Job],
        await queue.expect_message_type(DurableProducerQueue.StoreMessageSent),
    )


def failure(caplog: pytest.LogCaptureFixture) -> BaseException | None:
    """The exception an actor failed with, as logged by the runtime."""
    for record in caplog.records:
        if record.exc_info is not None and record.exc_info[1] is not None:
            return record.exc_info[1]
    return None


async def test_retry_load_state_after_a_timeout() -> None:
    async with kit() as (testkit, time):
        queue: TestProbe[DurableQueueCommand] = testkit.create_test_probe()
        consumer_controller: TestProbe[ConsumerCommand] = testkit.create_test_probe()
        producer_controller = spawn_producer_controller(
            testkit, forwarding_queue(queue), RETRY_SETTINGS
        )
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.Start(producer.ref))
        producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller.ref))

        await expect_load_state(queue)  # lost
        await time.expect_no_message_for(1.0, producer)
        (await expect_load_state(queue)).reply_to.tell(State.empty())

        assert (await producer.receive_message()).current_seq_nr == 1

        await testkit.stop(producer_controller)


async def test_give_up_load_state_after_the_retry_attempts(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async with kit() as (testkit, time):
        queue: TestProbe[DurableQueueCommand] = testkit.create_test_probe()
        producer_controller = spawn_producer_controller(
            testkit, forwarding_queue(queue), RETRY_SETTINGS
        )

        for _ in range(RETRY_SETTINGS.durable_queue_retry_attempts):
            await expect_load_state(queue)  # lost
            await time.time_passes(1.0)

        await queue.expect_terminated(producer_controller)
        e = failure(caplog)
        assert isinstance(e, TimeoutError)
        assert str(e) == "LoadState failed after [3] attempts, giving up."


async def init_with_empty_state(
    testkit: ActorTestKit, queue: TestProbe[DurableQueueCommand]
) -> tuple[ActorRef[Any], TestProbe[RequestNext], TestProbe[ConsumerCommand]]:
    """A producer controller on ``forwarding_queue(queue)`` with an empty state, started and
    registered."""
    consumer_controller: TestProbe[ConsumerCommand] = testkit.create_test_probe()
    producer_controller = spawn_producer_controller(
        testkit, forwarding_queue(queue), RETRY_SETTINGS
    )
    producer: TestProbe[RequestNext] = testkit.create_test_probe()
    producer_controller.tell(ProducerController.Start(producer.ref))
    producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller.ref))
    (await expect_load_state(queue)).reply_to.tell(State.empty())
    return producer_controller, producer, consumer_controller


async def test_retry_store_message_sent_after_a_timeout() -> None:
    async with kit() as (testkit, time):
        queue: TestProbe[DurableQueueCommand] = testkit.create_test_probe()
        producer_controller, producer, consumer_controller = await init_with_empty_state(
            testkit, queue
        )

        (await producer.receive_message()).send_next_to.tell(Job("msg-1"))
        first = await expect_store_message_sent(queue)  # lost
        await time.expect_no_message_for(1.0, consumer_controller)
        retry = await expect_store_message_sent(queue)
        assert retry.sent == first.sent
        retry.reply_to.tell(DurableProducerQueue.StoreMessageSentAck(1))

        await consumer_controller.expect_message(seq_msg(1, producer_controller))

        await testkit.stop(producer_controller)


async def test_give_up_store_message_sent_after_the_retry_attempts(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async with kit() as (testkit, time):
        queue: TestProbe[DurableQueueCommand] = testkit.create_test_probe()
        producer_controller, producer, consumer_controller = await init_with_empty_state(
            testkit, queue
        )

        (await producer.receive_message()).send_next_to.tell(Job("msg-1"))
        for _ in range(RETRY_SETTINGS.durable_queue_retry_attempts):
            await expect_store_message_sent(queue)  # lost
            await time.time_passes(1.0)

        await queue.expect_terminated(producer_controller)
        e = failure(caplog)
        assert isinstance(e, TimeoutError)
        assert str(e) == "StoreMessageSentFailed seqNr [1] failed after [3] attempts, giving up."
        await consumer_controller.expect_no_message(0)


async def test_ignore_store_message_sent_completed_for_a_seq_nr_not_in_progress() -> None:
    async with kit() as (testkit, time):
        queue: TestProbe[DurableQueueCommand] = testkit.create_test_probe()
        producer_controller, producer, consumer_controller = await init_with_empty_state(
            testkit, queue
        )

        (await producer.receive_message()).send_next_to.tell(Job("msg-1"))
        store1 = await expect_store_message_sent(queue)
        store1.reply_to.tell(DurableProducerQueue.StoreMessageSentAck(1))
        await consumer_controller.expect_message(seq_msg(1, producer_controller))
        producer_controller.tell(Request(1, 10, True, False))
        await queue.expect_message_type(DurableProducerQueue.StoreMessageConfirmed)

        (await producer.receive_message()).send_next_to.tell(Job("msg-2"))
        store2 = await expect_store_message_sent(queue)
        # e.g. the completion of a retried store, arriving after the store it retried
        producer_controller.tell(
            producer_controller_module._StoreMessageSentCompleted(store1.sent)  # pyright: ignore[reportPrivateUsage]
        )
        await time.expect_no_message_for(0.1, consumer_controller)

        store2.reply_to.tell(DurableProducerQueue.StoreMessageSentAck(2))
        await consumer_controller.expect_message(seq_msg(2, producer_controller))
        await time.expect_no_message_for(0.1, consumer_controller)

        await testkit.stop(producer_controller)


@pytest.mark.parametrize("crash", [False, True], ids=["stopped", "crashed"])
async def test_fail_when_the_durable_queue_terminates(
    crash: bool, caplog: pytest.LogCaptureFixture
) -> None:
    @Behaviors.receive
    def durable(
        _ctx: ActorContext[DurableQueueCommand], cmd: DurableQueueCommand
    ) -> Behavior[DurableQueueCommand]:
        match cmd:
            case DurableProducerQueue.LoadState(reply_to):
                reply_to.tell(State.empty())
                return Behaviors.same
            case _:
                if crash:
                    raise support.TestException("durable queue crashed")
                return Behaviors.stopped()

    async with kit() as (testkit, _time):
        consumer_controller: TestProbe[ConsumerCommand] = testkit.create_test_probe()
        producer_controller = spawn_producer_controller(testkit, durable)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        producer_controller.tell(ProducerController.Start(producer.ref))
        producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller.ref))

        (await producer.receive_message()).send_next_to.tell(Job("msg-1"))

        await producer.expect_terminated(producer_controller)
        failures = [
            r.exc_info[1]
            for r in caplog.records
            if r.exc_info is not None and isinstance(r.exc_info[1], RuntimeError)
        ]
        assert [str(e) for e in failures] == ["DurableQueue was unexpectedly terminated."]
