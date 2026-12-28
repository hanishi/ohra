"""Apache Pekko's DurableWorkPullingSpec: every test, with the spec's consumer controller config
(flow-control-window = 20). The durable queue is Pekko's TestDurableProducerQueue
(``support.test_durable_producer_queue``), the workers' consumer controllers are probes registered
with the receptionist, and ManualTime keeps the child producer controllers' resend-first timers
from firing. As Pekko's ``assertState``, the stored state is compared without its confirmation
qualifiers, which are the child producer controllers' random names; Pekko's compares the
unconfirmed messages with themselves, so the expected unconfirmed messages here are the ones
actually stored. Two tests cover a worker that leaves while a job is being stored for it, where
ohra asks the producer again for a job from the producer and Pekko does not. The last three are
ohra's own. In one, a store times out while a later one completes: ohra stores one job at a time,
where Pekko's controller fails because the queue never acknowledges the retry. The other two start
with more unconfirmed jobs than ``buffer_size``, where Pekko's controller fails on every start."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import cast
from dataclasses import replace

from ohra import (
    ActorRef,
    Behavior,
    ConsumerController,
    Done,
    DurableProducerQueue,
    ProducerController,
    Receptionist,
    Register,
    ServiceKey,
    WorkPullingProducerController,
)
from ohra.delivery.producer_controller import Ack, Request
from ohra.testkit import ActorTestKit, ManualTime, TestProbe

from . import support

PRODUCER_ID = "p-1"
NO_QUALIFIER = DurableProducerQueue.NO_QUALIFIER
TEST_TIMESTAMP = support.TEST_TIMESTAMP
Job = support.Job
State = DurableProducerQueue.State
MessageSent = DurableProducerQueue.MessageSent
MessageWithConfirmation = WorkPullingProducerController.MessageWithConfirmation

type Command = WorkPullingProducerController.Command[support.Job]
type RequestNext = WorkPullingProducerController.RequestNext[support.Job]
type ConsumerCommand = ConsumerController.Command[support.Job]
type SequencedMessage = ConsumerController.SequencedMessage[support.Job]
type DurableQueueCommand = DurableProducerQueue.Command[support.Job]

WORKER_SERVICE_KEY: ServiceKey[ConsumerCommand] = ServiceKey("worker")


@asynccontextmanager
async def kit() -> AsyncGenerator[tuple[ActorTestKit, ManualTime]]:
    async with ActorTestKit(manual_time=True) as testkit:
        yield testkit, ManualTime(testkit.system)


def spawn_controller(
    testkit: ActorTestKit, durable: Behavior[DurableQueueCommand]
) -> ActorRef[Command]:
    behavior: Behavior[Command] = WorkPullingProducerController.apply(
        PRODUCER_ID, WORKER_SERVICE_KEY, durable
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


def sent(seq_nr: int, payload: str, ack: bool) -> DurableProducerQueue.MessageSent[support.Job]:
    return MessageSent(seq_nr, Job(payload), ack, NO_QUALIFIER, TEST_TIMESTAMP)


def assert_state(s: State[support.Job], expected: State[support.Job]) -> None:
    """Pekko's ``assertState``: don't compare the confirmation qualifiers (UUIDs)."""

    def cleanup(a: State[support.Job]) -> State[support.Job]:
        return replace(
            a,
            confirmed_seq_nr={},
            unconfirmed=tuple(m.with_confirmation_qualifier(NO_QUALIFIER) for m in a.unconfirmed),
        )

    assert cleanup(s) == cleanup(expected)


async def test_loads_initial_state_and_resends_unconfirmed() -> None:
    async with kit() as (testkit, time):
        initial: State[support.Job] = State(
            current_seq_nr=5,
            highest_confirmed_seq_nr=2,
            confirmed_seq_nr={NO_QUALIFIER: (2, TEST_TIMESTAMP)},
            unconfirmed=(sent(3, "msg-3", False), sent(4, "msg-4", False)),
        )
        durable: Behavior[DurableQueueCommand] = support.test_durable_producer_queue(
            0.0, [initial]
        )
        controller = spawn_controller(testkit, durable)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(WorkPullingProducerController.Start(producer.ref))

        worker1 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 1)

        # no request to producer since it has unconfirmed to begin with
        await time.expect_no_message_for(0.1, producer)

        seq_msg3 = await expect_job(worker1, "msg-3")
        seq_msg3.producer_controller.tell(Request(1, 10, True, False))

        await expect_job(worker1, "msg-4")
        (await producer.receive_message()).send_next_to.tell(Job("msg-5"))

        worker1.stop()
        await await_workers_registered(testkit, controller, 0)
        await testkit.stop(controller)


async def test_replies_to_message_with_confirmation_after_storage() -> None:
    async with kit() as (testkit, _time):
        durable: Behavior[DurableQueueCommand] = support.test_durable_producer_queue(0.0, [])
        controller = spawn_controller(testkit, durable)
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
        # reply after storage, doesn't wait for ack from consumer
        await reply_probe.receive_message()
        seq_msg2 = await expect_job(worker1, "msg-2")
        assert seq_msg2.ack is True
        seq_msg2.producer_controller.tell(Ack(2))

        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-3"), reply_probe.ref)
        )
        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-4"), reply_probe.ref)
        )
        await reply_probe.receive_messages(2)
        await worker1.receive_messages(2)
        seq_msg2.producer_controller.tell(Ack(4))

        worker1.stop()
        await await_workers_registered(testkit, controller, 0)
        await testkit.stop(controller)


async def test_stores_confirmations() -> None:
    async with kit() as (testkit, time):
        state_holder: list[State[support.Job]] = [State.empty()]
        durable: Behavior[DurableQueueCommand] = support.test_durable_producer_queue(
            0.0, state_holder, lambda _: False
        )
        controller = spawn_controller(testkit, durable)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(WorkPullingProducerController.Start(producer.ref))

        worker1 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 1)

        def stored(expected: State[support.Job]) -> None:
            assert_state(state_holder[0], expected)

        (await producer.receive_message()).send_next_to.tell(Job("msg-1"))
        await producer.await_assert(lambda: stored(State(2, 0, {}, (sent(1, "msg-1", False),))))
        seq_msg1 = await expect_job(worker1, "msg-1")
        seq_msg1.producer_controller.tell(Request(1, 5, True, False))
        await producer.await_assert(lambda: stored(State(2, 1, {}, ())))

        reply_to: TestProbe[Done] = testkit.create_test_probe()
        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-2"), reply_to.ref)
        )
        (await producer.receive_message()).send_next_to.tell(Job("msg-3"))
        (await producer.receive_message()).ask_next_to.tell(
            MessageWithConfirmation(Job("msg-4"), reply_to.ref)
        )
        (await producer.receive_message()).send_next_to.tell(Job("msg-5"))
        await worker1.receive_message()  # msg-2
        await worker1.receive_message()  # msg-3
        await worker1.receive_message()  # msg-4
        seq_msg5 = await expect_job(worker1, "msg-5")
        assert seq_msg5.seq_nr == 5

        # no more demand, since 5 messages sent but no Ack
        await time.expect_no_message_for(0.1, producer)
        unconfirmed_2_to_5 = (
            sent(2, "msg-2", True),
            sent(3, "msg-3", False),
            sent(4, "msg-4", True),
            sent(5, "msg-5", False),
        )
        await producer.await_assert(lambda: stored(State(6, 1, {}, unconfirmed_2_to_5)))
        # the confirmation qualifier of a worker is its producer controller's name
        worker1_qualifier = seq_msg1.producer_controller.path.rsplit("/", 1)[-1]
        assert {m.confirmation_qualifier for m in state_holder[0].unconfirmed} == {
            worker1_qualifier
        }

        # start another worker
        worker2 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 2)

        (await producer.receive_message()).send_next_to.tell(Job("msg-6"))
        await producer.await_assert(
            lambda: stored(State(7, 1, {}, (*unconfirmed_2_to_5, sent(6, "msg-6", False))))
        )
        seq_msg6 = await expect_job(worker2, "msg-6")
        assert seq_msg6.seq_nr == 1  # different ProducerController-ConsumerController
        seq_msg6.producer_controller.tell(Request(1, 5, True, False))
        await producer.await_assert(lambda: stored(State(7, 6, {}, unconfirmed_2_to_5)))

        seq_msg1.producer_controller.tell(Ack(3))
        await producer.await_assert(
            lambda: stored(State(7, 6, {}, (sent(4, "msg-4", True), sent(5, "msg-5", False))))
        )

        worker1.stop()
        worker2.stop()
        await await_workers_registered(testkit, controller, 0)
        await testkit.stop(controller)


async def test_hands_over_and_resends_unconfirmed_when_a_worker_is_unregistered() -> None:
    async with kit() as (testkit, time):
        state_holder: list[State[support.Job]] = [State.empty()]
        durable: Behavior[DurableQueueCommand] = support.test_durable_producer_queue(
            0.0, state_holder, lambda _: False
        )
        controller = spawn_controller(testkit, durable)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(WorkPullingProducerController.Start(producer.ref))

        worker1 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 1)

        def stored(expected: State[support.Job]) -> None:
            assert_state(state_holder[0], expected)

        (await producer.receive_message()).send_next_to.tell(Job("msg-1"))
        await producer.await_assert(lambda: stored(State(2, 0, {}, (sent(1, "msg-1", False),))))
        seq_msg1 = await expect_job(worker1, "msg-1")
        seq_msg1.producer_controller.tell(Request(1, 5, True, False))
        for n in range(2, 6):
            (await producer.receive_message()).send_next_to.tell(Job(f"msg-{n}"))
        await worker1.receive_messages(4)  # msg-2 to msg-5

        # no more demand, since 5 messages sent but no Ack
        await time.expect_no_message_for(0.1, producer)
        unconfirmed_2_to_5 = tuple(sent(n, f"msg-{n}", False) for n in range(2, 6))
        await producer.await_assert(lambda: stored(State(6, 1, {}, unconfirmed_2_to_5)))

        # start another worker
        worker2 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 2)

        (await producer.receive_message()).send_next_to.tell(Job("msg-6"))
        seq_msg6 = await expect_job(worker2, "msg-6")
        # note that it's only requesting 3
        seq_msg6.producer_controller.tell(Request(1, 3, True, False))
        await producer.await_assert(lambda: stored(State(7, 6, {}, unconfirmed_2_to_5)))

        worker1.stop()
        await await_workers_registered(testkit, controller, 1)

        # msg-2, msg-3, msg-4, msg-5 were originally sent to worker1, but not confirmed
        # so they will be resent and delivered to worker2
        await expect_job(worker2, "msg-2")
        seq_msg8 = await expect_job(worker2, "msg-3")
        assert seq_msg8.seq_nr == 3
        # but it has only requested 3 so no more
        await time.expect_no_message_for(0.1, worker2)
        # then request more, and confirm 3
        seq_msg8.producer_controller.tell(Request(3, 10, True, False))
        seq_msg9 = await expect_job(worker2, "msg-4")
        await expect_job(worker2, "msg-5")

        seq_msg9.producer_controller.tell(Ack(seq_msg9.seq_nr))
        await producer.await_assert(
            # note that it has a different seqNr than before
            lambda: stored(State(11, 9, {}, (sent(10, "msg-5", False),)))
        )

        worker2.stop()
        await await_workers_registered(testkit, controller, 0)
        await testkit.stop(controller)


async def test_resends_a_job_whose_worker_left_before_storage_and_asks_the_producer_again() -> (
    None
):
    async with kit() as (testkit, time):
        # the queue answers after 1 s, so a worker can leave while a job is being stored
        durable: Behavior[DurableQueueCommand] = support.test_durable_producer_queue(1.0, [])
        controller = spawn_controller(testkit, durable)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(WorkPullingProducerController.Start(producer.ref))
        await time.time_passes(1.0)  # LoadState

        worker1 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 1)
        (await producer.receive_message()).send_next_to.tell(Job("msg-1"))
        await await_workers_registered(testkit, controller, 1)  # msg-1 is being stored for worker1
        worker1.stop()
        await await_workers_registered(testkit, controller, 0)
        await time.time_passes(1.0)  # stored, but worker1 has left: msg-1 waits for a worker
        await time.expect_no_message_for(0.1, worker1)

        worker2 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 1)
        await time.time_passes(1.0)  # msg-1 stored again, for worker2
        seq_msg1 = await expect_job(worker2, "msg-1")
        seq_msg1.producer_controller.tell(Request(1, 10, True, False))
        await time.expect_no_message_for(2.0, worker2)  # once only

        # the producer's request went to msg-1, so it is asked for the next job
        await producer.receive_message()

        worker2.stop()
        await await_workers_registered(testkit, controller, 0)
        await testkit.stop(controller)


async def test_a_resent_job_whose_worker_left_before_storage_does_not_ask_the_producer_twice() -> (
    None
):
    async with kit() as (testkit, time):
        # the queue answers after 1 s, so a worker can leave while a job is being stored
        durable: Behavior[DurableQueueCommand] = support.test_durable_producer_queue(1.0, [])
        controller = spawn_controller(testkit, durable)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(WorkPullingProducerController.Start(producer.ref))
        await time.time_passes(1.0)  # LoadState

        worker1 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 1)
        (await producer.receive_message()).send_next_to.tell(Job("msg-1"))
        await await_workers_registered(testkit, controller, 1)  # msg-1 is being stored
        await time.time_passes(1.0)
        seq_msg1 = await expect_job(worker1, "msg-1")
        seq_msg1.producer_controller.tell(Request(0, 10, True, False))  # nothing confirmed
        await producer.receive_message()  # the producer holds this request to the end

        worker2 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 2)
        # msg-1 is handed over to worker2, which leaves while it is being stored
        worker1.stop()
        await await_workers_registered(testkit, controller, 1)
        worker2.stop()
        await await_workers_registered(testkit, controller, 0)
        await time.time_passes(1.0)

        worker3 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 1)
        await time.time_passes(1.0)  # msg-1 stored again, for worker3
        seq_msg1 = await expect_job(worker3, "msg-1")
        seq_msg1.producer_controller.tell(Request(1, 10, True, False))
        await time.expect_no_message_for(0.1, producer)

        worker3.stop()
        await await_workers_registered(testkit, controller, 0)
        await testkit.stop(controller)


async def test_a_store_that_times_out_while_another_completes_keeps_the_controller() -> None:
    async with kit() as (testkit, time):
        initial: State[support.Job] = State(
            current_seq_nr=3,
            highest_confirmed_seq_nr=0,
            confirmed_seq_nr={},
            unconfirmed=(sent(1, "msg-1", False), sent(2, "msg-2", False)),
        )
        # msg-1 is stored again as seqNr 3, but the reply is lost
        durable: Behavior[DurableQueueCommand] = support.losing_first_store_reply(
            support.test_durable_producer_queue(0.0, [initial]), 3
        )
        behavior: Behavior[Command] = WorkPullingProducerController.apply(
            PRODUCER_ID,
            WORKER_SERVICE_KEY,
            durable,
            WorkPullingProducerController.Settings(
                producer_controller_settings=ProducerController.Settings(
                    durable_queue_request_timeout=0.5
                )
            ),
        )
        controller = testkit.spawn(behavior)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(WorkPullingProducerController.Start(producer.ref))

        worker1 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 1)
        # msg-2 to a second worker while msg-1 is being stored
        worker2 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 2)

        await time.time_passes(0.5)  # the store of msg-1 times out and is retried
        await expect_job(worker1, "msg-1")
        await expect_job(worker2, "msg-2")

        await time.time_passes(5.0)  # past every retry
        await await_workers_registered(testkit, controller, 2)  # the controller lives
        worker1.stop()
        worker2.stop()
        await await_workers_registered(testkit, controller, 0)
        await testkit.stop(controller)


def spawn_controller_with_unconfirmed(testkit: ActorTestKit, count: int) -> ActorRef[Command]:
    """A controller with a ``buffer_size`` of 2, on a queue with ``count`` unconfirmed jobs."""
    initial: State[support.Job] = State(
        current_seq_nr=count + 1,
        highest_confirmed_seq_nr=0,
        confirmed_seq_nr={},
        unconfirmed=tuple(sent(n, f"msg-{n}", False) for n in range(1, count + 1)),
    )
    behavior: Behavior[Command] = WorkPullingProducerController.apply(
        PRODUCER_ID,
        WORKER_SERVICE_KEY,
        support.test_durable_producer_queue(0.0, [initial]),
        WorkPullingProducerController.Settings(buffer_size=2),
    )
    return testkit.spawn(behavior)


async def test_starts_with_more_unconfirmed_than_buffer_size_and_asks_the_producer_after() -> None:
    async with kit() as (testkit, time):
        controller = spawn_controller_with_unconfirmed(testkit, 5)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(WorkPullingProducerController.Start(producer.ref))
        worker1 = register_worker(testkit)
        await await_workers_registered(testkit, controller, 1)

        seq_msg1 = await expect_job(worker1, "msg-1")
        await time.expect_no_message_for(0.1, producer)
        seq_msg1.producer_controller.tell(Request(1, 4, True, False))
        for n in range(2, 5):
            await expect_job(worker1, f"msg-{n}")
        await time.expect_no_message_for(0.1, producer)  # msg-5 still waits
        seq_msg1.producer_controller.tell(Request(4, 10, True, False))
        await expect_job(worker1, "msg-5")
        (await producer.receive_message()).send_next_to.tell(Job("msg-6"))
        await expect_job(worker1, "msg-6")

        worker1.stop()
        await await_workers_registered(testkit, controller, 0)
        await testkit.stop(controller)


async def test_buffer_size_still_bounds_the_jobs_on_top_of_the_loaded_unconfirmed() -> None:
    async with kit() as (testkit, _time):
        controller = spawn_controller_with_unconfirmed(testkit, 5)
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        reply_to: TestProbe[Done] = testkit.create_test_probe()
        controller.tell(WorkPullingProducerController.Start(producer.ref))

        await await_workers_registered(testkit, controller, 0)  # the queue is loaded

        for n in (6, 7):
            controller.tell(MessageWithConfirmation(Job(f"msg-{n}"), reply_to.ref))
        await await_workers_registered(testkit, controller, 0)  # the controller lives

        controller.tell(MessageWithConfirmation(Job("msg-8"), reply_to.ref))
        await producer.expect_terminated(controller)
