"""Apache Pekko's WorkPullingSpec: every test, with the spec's consumer controller config
(flow-control-window = 20). Pekko's ``awaitWorkersRegistered`` asks ``GetWorkerStats`` until the
count matches. The first test runs in real time, with Pekko's TestProducerWorkPulling and
TestConsumer; in the others the workers' consumer controllers are probes registered with the
receptionist, the test tells the child producer controllers their Request and Ack, and ManualTime
keeps their resend-first timers from firing. Each of those has one worker with demand at a time,
so the random choice of worker never decides the outcome. The last test fills the buffer."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import cast
import pytest

from ohra import (
    ActorRef,
    Behavior,
    ConsumerController,
    Done,
    Receptionist,
    Register,
    ServiceKey,
    WorkPullingProducerController,
)
from ohra.delivery.producer_controller import Ack, Request
from ohra.testkit import ActorTestKit, ManualTime, TestProbe

from . import support

# as the spec's config: flow-control-window = 20
CONSUMER_SETTINGS = ConsumerController.Settings(flow_control_window=20)
PRODUCER_ID = "p-1"
Job = support.Job
MessageWithConfirmation = WorkPullingProducerController.MessageWithConfirmation

type Command = WorkPullingProducerController.Command[support.Job]
type RequestNext = WorkPullingProducerController.RequestNext[support.Job]
type ConsumerCommand = ConsumerController.Command[support.Job]
type SequencedMessage = ConsumerController.SequencedMessage[support.Job]

WORKER_SERVICE_KEY: ServiceKey[ConsumerCommand] = ServiceKey("worker")


@asynccontextmanager
async def kit() -> AsyncGenerator[tuple[ActorTestKit, ManualTime]]:
    async with ActorTestKit(manual_time=True) as testkit:
        yield testkit, ManualTime(testkit.system)


def spawn_controller(
    testkit: ActorTestKit, settings: WorkPullingProducerController.Settings | None = None
) -> ActorRef[Command]:
    behavior: Behavior[Command] = WorkPullingProducerController.apply(
        PRODUCER_ID, WORKER_SERVICE_KEY, None, settings
    )
    return testkit.spawn(behavior)


async def await_workers_registered(
    testkit: ActorTestKit, controller: ActorRef[Command], count: int
) -> None:
    """Pekko's ``awaitWorkersRegistered``."""
    probe: TestProbe[WorkPullingProducerController.WorkerStats] = testkit.create_test_probe()

    async def check() -> None:
        controller.tell(WorkPullingProducerController.GetWorkerStats(probe.ref))
        assert (await probe.receive_message()).number_of_workers == count

    await probe.await_assert(check)


def register_worker(testkit: ActorTestKit) -> TestProbe[ConsumerCommand]:
    worker: TestProbe[ConsumerCommand] = testkit.create_test_probe()
    Receptionist(testkit.system).ref.tell(Register(WORKER_SERVICE_KEY, worker.ref))
    return worker


async def expect_job(worker: TestProbe[ConsumerCommand], payload: str) -> SequencedMessage:
    seq_msg = cast(
        SequencedMessage, await worker.expect_message_type(ConsumerController.SequencedMessage)
    )
    assert seq_msg.message == Job(payload)
    return seq_msg


async def test_illustrates_work_pulling_usage() -> None:
    async with ActorTestKit() as testkit:
        controller = spawn_controller(testkit)
        job_producer = testkit.spawn(
            support.TestProducerWorkPulling.apply(
                support.TestProducer.DEFAULT_PRODUCER_DELAY, controller
            )
        )

        workers: list[ActorRef[ConsumerCommand]] = []
        end_probes: list[TestProbe[support.TestConsumer.Collected]] = []
        for _ in range(2):
            end_probe: TestProbe[support.TestConsumer.Collected] = testkit.create_test_probe()
            behavior: Behavior[ConsumerCommand] = ConsumerController.apply(
                WORKER_SERVICE_KEY, CONSUMER_SETTINGS
            )
            worker_controller = testkit.spawn(behavior)
            testkit.spawn(
                support.TestConsumer.apply(
                    support.TestConsumer.DEFAULT_CONSUMER_DELAY,
                    42,
                    end_probe.ref,
                    worker_controller,
                )
            )
            workers.append(worker_controller)
            end_probes.append(end_probe)

        await end_probes[0].receive_message(10.0)
        await end_probes[1].receive_message(10.0)

        for worker_controller in workers:
            await testkit.stop(worker_controller)
        await await_workers_registered(testkit, controller, 0)
        await testkit.stop(job_producer)
        await testkit.stop(controller)


async def test_resends_unconfirmed_to_another_worker_if_a_worker_dies() -> None:
    async with kit() as (testkit, _time):
        controller = spawn_controller(testkit)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(WorkPullingProducerController.Start(producer.ref))

        worker1 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 1)

        (await producer.receive_message()).send_next_to.tell(Job("msg-1"))
        seq_msg1 = await expect_job(worker1, "msg-1")
        seq_msg1.producer_controller.tell(Request(1, 10, True, False))

        (await producer.receive_message()).send_next_to.tell(Job("msg-2"))
        await expect_job(worker1, "msg-2")
        (await producer.receive_message()).send_next_to.tell(Job("msg-3"))
        await expect_job(worker1, "msg-3")

        worker2 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 2)

        worker1.stop()
        await await_workers_registered(testkit, controller, 1)

        # msg-2 and msg-3 were not confirmed and should be resent to another worker
        seq_msg2 = await expect_job(worker2, "msg-2")
        assert seq_msg2.seq_nr == 1
        seq_msg2.producer_controller.tell(Request(1, 10, True, False))

        await expect_job(worker2, "msg-3")

        (await producer.receive_message()).send_next_to.tell(Job("msg-4"))
        await expect_job(worker2, "msg-4")

        worker2.stop()
        await await_workers_registered(testkit, controller, 0)
        await testkit.stop(controller)


async def test_jobs_returned_while_no_worker_is_registered_wait_for_one() -> None:
    """ohra's own: without a durable queue, jobs returned from a stopped worker wait until a
    worker registers, are delivered once each, and the producer is not asked twice."""
    async with kit() as (testkit, time):
        controller = spawn_controller(testkit)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(WorkPullingProducerController.Start(producer.ref))
        worker1 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 1)

        reply: TestProbe[Done] = testkit.create_test_probe()
        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("1"), reply.ref)
        )
        seq_msg1 = await expect_job(worker1, "1")
        seq_msg1.producer_controller.tell(Request(0, 10, True, False))
        (await producer.receive_message()).send_next_to.tell(Job("2"))
        await expect_job(worker1, "2")
        await producer.receive_message()  # the RequestNext the controller is left waiting on

        worker1.stop()
        await await_workers_registered(testkit, controller, 0)
        await time.expect_no_message_for(0.1, reply, producer)

        worker2 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 1)
        first = await expect_job(worker2, "1")
        first.producer_controller.tell(Request(1, 10, True, False))
        await expect_job(worker2, "2")
        await time.expect_no_message_for(0.1, worker2)
        await reply.expect_message(Done())
        await time.expect_no_message_for(0.1, reply, producer)
        await testkit.stop(controller)


async def test_replies_to_message_with_confirmation() -> None:
    async with kit() as (testkit, time):
        controller = spawn_controller(testkit)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(WorkPullingProducerController.Start(producer.ref))

        worker1 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 1)

        reply_probe: TestProbe[Done] = testkit.create_test_probe()
        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-1"), reply_probe.ref)
        )
        seq_msg1 = await expect_job(worker1, "msg-1")
        assert seq_msg1.ack is True
        seq_msg1.producer_controller.tell(Request(1, 10, True, False))
        await reply_probe.receive_message()

        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-2"), reply_probe.ref)
        )
        seq_msg2 = await expect_job(worker1, "msg-2")
        assert seq_msg2.ack is True
        # no reply until ack
        await time.expect_no_message_for(0.1, reply_probe)
        seq_msg2.producer_controller.tell(Ack(2))
        await reply_probe.receive_message()

        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-3"), reply_probe.ref)
        )
        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-4"), reply_probe.ref)
        )
        await worker1.receive_messages(2)
        seq_msg2.producer_controller.tell(Ack(4))
        await reply_probe.receive_messages(2)

        worker1.stop()
        await await_workers_registered(testkit, controller, 0)
        await testkit.stop(controller)


async def test_replies_to_message_with_confirmation_also_when_a_worker_dies() -> None:
    async with kit() as (testkit, time):
        controller = spawn_controller(testkit)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(WorkPullingProducerController.Start(producer.ref))

        worker1 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 1)

        reply_probe: TestProbe[Done] = testkit.create_test_probe()
        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-1"), reply_probe.ref)
        )
        seq_msg1 = await expect_job(worker1, "msg-1")
        seq_msg1.producer_controller.tell(Request(1, 10, True, False))
        await reply_probe.receive_message()

        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-2"), reply_probe.ref)
        )
        await worker1.receive_message()
        seq_msg1.producer_controller.tell(Ack(2))
        await reply_probe.receive_message()

        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-3"), reply_probe.ref)
        )
        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-4"), reply_probe.ref)
        )
        await worker1.receive_messages(2)

        worker2 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 2)

        worker1.stop()
        await await_workers_registered(testkit, controller, 1)
        await time.expect_no_message_for(0.1, reply_probe)

        # msg-3 and msg-4 were not confirmed and should be resent to another worker
        seq_msg3 = await expect_job(worker2, "msg-3")
        assert seq_msg3.seq_nr == 1
        seq_msg3.producer_controller.tell(Request(1, 10, True, False))
        await reply_probe.receive_message()

        await expect_job(worker2, "msg-4")
        seq_msg3.producer_controller.tell(Ack(2))
        await reply_probe.receive_message()

        worker2.stop()
        await await_workers_registered(testkit, controller, 0)
        await testkit.stop(controller)


async def test_allows_a_restart_of_the_producer() -> None:
    async with kit() as (testkit, _time):
        controller = spawn_controller(testkit)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(WorkPullingProducerController.Start(producer.ref))

        worker1 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 1)

        (await producer.receive_message()).send_next_to.tell(Job("msg-1"))
        seq_msg1 = await expect_job(worker1, "msg-1")
        seq_msg1.producer_controller.tell(Request(1, 10, True, False))

        (await producer.receive_message()).send_next_to.tell(Job("msg-2"))
        await expect_job(worker1, "msg-2")
        await producer.receive_message()

        # restart producer, new Start
        producer2: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(WorkPullingProducerController.Start(producer2.ref))

        (await producer2.receive_message()).send_next_to.tell(Job("msg-3"))
        await expect_job(worker1, "msg-3")
        (await producer2.receive_message()).send_next_to.tell(Job("msg-4"))
        await expect_job(worker1, "msg-4")

        await testkit.stop(controller)


def failure(caplog: pytest.LogCaptureFixture) -> BaseException | None:
    """The exception an actor failed with, as logged by the runtime."""
    for record in caplog.records:
        if record.exc_info is not None and record.exc_info[1] is not None:
            return record.exc_info[1]
    return None


async def test_a_full_buffer_fails_the_controller(caplog: pytest.LogCaptureFixture) -> None:
    async with kit() as (testkit, _time):
        controller = spawn_controller(
            testkit, WorkPullingProducerController.Settings(buffer_size=2)
        )
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(WorkPullingProducerController.Start(producer.ref))

        worker1 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 1)

        (await producer.receive_message()).send_next_to.tell(Job("msg-1"))
        seq_msg1 = await expect_job(worker1, "msg-1")
        # a window of 10, nothing confirmed
        seq_msg1.producer_controller.tell(Request(0, 10, True, False))
        (await producer.receive_message()).send_next_to.tell(Job("msg-2"))
        (await producer.receive_message()).send_next_to.tell(Job("msg-3"))
        await worker1.receive_messages(2)
        await producer.receive_message()  # the controller has demand again

        # the three unconfirmed come back with no worker to take them: two fill the buffer
        worker1.stop()
        await producer.expect_terminated(controller)
        e = failure(caplog)
        assert isinstance(e, ValueError)
        assert str(e) == "Buffer is full, size [2]."
