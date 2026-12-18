"""Apache Pekko's TestConsumer (TestConsumer.scala), TestProducer (TestProducer.scala),
TestProducerWithAsk (TestProducerWithAsk.scala), TestProducerWorkPulling
(TestProducerWorkPulling.scala) and TestDurableProducerQueue (TestDurableProducerQueue.scala),
which the delivery tests share. Test modules import it as a
module (``from . import support``), so pytest never collects its ``Test*`` names."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Final

from ohra import (
    ActorContext,
    ActorRef,
    Behavior,
    Behaviors,
    ConsumerController,
    DurableProducerQueue,
    ProducerController,
    SupervisorStrategy,
    TimerScheduler,
    WorkPullingProducerController,
)
from ohra.remote.serialization import Serialization
from ohra.result import Failure, Success, Try


@dataclass(frozen=True, slots=True)
class Job:
    payload: str


Serialization.register(Job, "delivery-test.Job")


def sequenced_message(
    producer_id: str, n: int, producer_controller: ActorRef[Any], ack: bool = False
) -> ConsumerController.SequencedMessage[Job]:
    """Pekko's ``TestConsumer.sequencedMessage``: ``Job("msg-n")``, first when ``n`` is 1."""
    return ConsumerController.SequencedMessage(
        producer_id, n, Job(f"msg-{n}"), n == 1, ack, producer_controller
    )


# using a fixed timestamp to simplify tests, not using the timestamps in the commands
TEST_TIMESTAMP: Final = 2**63 - 1  # Pekko's Long.MaxValue


class TestException(Exception):  # noqa: N818 (Pekko's TestException)
    pass


def test_durable_producer_queue[A](
    delay: float,
    state_holder: list[DurableProducerQueue.State[A]],
    fail_when: Callable[[DurableProducerQueue.Command[A]], bool] = lambda _: False,
) -> Behavior[DurableProducerQueue.Command[A]]:
    """Pekko's ``TestDurableProducerQueue``: keeps its state in ``state_holder[0]`` (Pekko's
    ``AtomicReference``, an empty state when the list is empty), fails with ``TestException``
    on a command ``fail_when`` picks, and is restarted with backoff ``delay``."""
    if not state_holder:
        state_holder.append(DurableProducerQueue.State.empty())

    @Behaviors.setup
    def setup(
        ctx: ActorContext[DurableProducerQueue.Command[A]],
    ) -> Behavior[DurableProducerQueue.Command[A]]:
        state = state_holder[0]
        ctx.log.info(
            "Starting with seqNr [%s], confirmedSeqNr [%s]",
            state.current_seq_nr,
            state.confirmed_seq_nr,
        )

        def reply(reply_to: ActorRef[Any], msg: object) -> None:
            if delay == 0:
                reply_to.tell(msg)
            else:
                ctx.system.scheduler.schedule_once(delay, lambda: reply_to.tell(msg))

        def maybe_fail(cmd: DurableProducerQueue.Command[A]) -> None:
            if fail_when(cmd):
                raise TestException(f"TestDurableProducerQueue failed at [{cmd}]")

        def active(
            state: DurableProducerQueue.State[A],
        ) -> Behavior[DurableProducerQueue.Command[A]]:
            state_holder[0] = state

            @Behaviors.receive
            def on_message(
                ctx: ActorContext[DurableProducerQueue.Command[A]],
                cmd: DurableProducerQueue.Command[A],
            ) -> Behavior[DurableProducerQueue.Command[A]]:
                match cmd:
                    case DurableProducerQueue.LoadState(reply_to):
                        maybe_fail(cmd)
                        reply(reply_to, state)
                        return Behaviors.same
                    case DurableProducerQueue.StoreMessageSent(sent, reply_to):
                        if sent.seq_nr == state.current_seq_nr:
                            ctx.log.info(
                                "StoreMessageSent seqNr [%s], confirmationQualifier [%s]",
                                sent.seq_nr,
                                sent.confirmation_qualifier,
                            )
                            maybe_fail(cmd)
                            reply(reply_to, DurableProducerQueue.StoreMessageSentAck(sent.seq_nr))
                            return active(
                                state.add_message_sent(sent.with_timestamp_millis(TEST_TIMESTAMP))
                            )
                        elif sent.seq_nr == state.current_seq_nr - 1:
                            # already stored, could be a retry after timeout
                            ctx.log.info(
                                "Duplicate seqNr [%s], currentSeqNr [%s]",
                                sent.seq_nr,
                                state.current_seq_nr,
                            )
                            reply(reply_to, DurableProducerQueue.StoreMessageSentAck(sent.seq_nr))
                            return Behaviors.same
                        else:
                            # may happen after failure
                            ctx.log.info(
                                "Ignoring unexpected seqNr [%s], currentSeqNr [%s]",
                                sent.seq_nr,
                                state.current_seq_nr,
                            )
                            return Behaviors.unhandled  # no reply, request will timeout
                    case DurableProducerQueue.StoreMessageConfirmed(seq_nr, qualifier, _):
                        ctx.log.info(
                            "StoreMessageConfirmed seqNr [%s], confirmationQualifier [%s]",
                            seq_nr,
                            qualifier,
                        )
                        maybe_fail(cmd)
                        return active(state.confirmed(seq_nr, qualifier, TEST_TIMESTAMP))

            return on_message

        return active(state)

    return Behaviors.supervise(setup).on_failure(
        SupervisorStrategy.restart_with_backoff(delay, delay, 0.0)
    )


def losing_first_store_reply[A](
    queue: Behavior[DurableProducerQueue.Command[A]], seq_nr: int
) -> Behavior[DurableProducerQueue.Command[A]]:
    """ohra's own: ``queue`` stores ``seq_nr`` but its first ``StoreMessageSentAck`` is lost, as
    when the reply comes after the request timeout."""

    @Behaviors.setup
    def setup(
        ctx: ActorContext[DurableProducerQueue.Command[A]],
    ) -> Behavior[DurableProducerQueue.Command[A]]:
        inner = ctx.spawn(queue, "queue")
        lost: ActorRef[Any] = ctx.spawn(Behaviors.ignore, "lost")

        def forwarding(lost_once: bool) -> Behavior[DurableProducerQueue.Command[A]]:
            @Behaviors.receive_message
            def on_message(
                cmd: DurableProducerQueue.Command[A],
            ) -> Behavior[DurableProducerQueue.Command[A]]:
                match cmd:
                    case DurableProducerQueue.StoreMessageSent(sent) if (
                        sent.seq_nr == seq_nr and not lost_once
                    ):
                        inner.tell(DurableProducerQueue.StoreMessageSent(sent, lost))
                        return forwarding(True)
                    case _:
                        inner.tell(cmd)
                        return Behaviors.same

            return on_message

        return forwarding(False)

    return setup


_TRACE = 5  # Pekko's trace level, below DEBUG


class TestConsumer:
    """Pekko's ``TestConsumer``: confirms each delivered ``Job``, at once or after 10 ms, fails on
    a duplicate, and at ``end_seq_nr`` replies ``Collected`` and stops."""

    @dataclass(frozen=True, slots=True)
    class JobDelivery:
        msg: Job
        confirm_to: ActorRef[ConsumerController.Confirmed]
        producer_id: str
        seq_nr: int

    @dataclass(frozen=True, slots=True)
    class SomeAsyncJob:
        msg: Job
        confirm_to: ActorRef[ConsumerController.Confirmed]
        producer_id: str
        seq_nr: int

    type Command = TestConsumer.JobDelivery | TestConsumer.SomeAsyncJob

    @dataclass(frozen=True, slots=True)
    class Collected:
        producer_ids: frozenset[str]
        message_count: int

    DEFAULT_CONSUMER_DELAY: Final = 0.010

    @staticmethod
    def apply(
        delay: float,
        end_seq_nr: int,
        end_reply_to: ActorRef[TestConsumer.Collected],
        controller: ActorRef[ConsumerController.Start[Job]],
    ) -> Behavior[TestConsumer.Command]:
        @Behaviors.setup
        def setup(ctx: ActorContext[TestConsumer.Command]) -> Behavior[TestConsumer.Command]:
            def adapt(d: ConsumerController.Delivery[Job]) -> TestConsumer.Command:
                return TestConsumer.JobDelivery(d.message, d.confirm_to, d.producer_id, d.seq_nr)

            controller.tell(ConsumerController.Start(ctx.message_adapter(adapt)))

            def active(
                processed: frozenset[tuple[str, int]], message_count: int
            ) -> Behavior[TestConsumer.Command]:
                @Behaviors.receive
                def on_message(
                    ctx: ActorContext[TestConsumer.Command], m: TestConsumer.Command
                ) -> Behavior[TestConsumer.Command]:
                    match m:
                        case TestConsumer.JobDelivery(msg, confirm_to, producer_id, seq_nr):
                            ctx.log.log(_TRACE, "SeqNr [%s] was delivered to consumer.", seq_nr)
                            # confirmation can be later, asynchronously
                            job = TestConsumer.SomeAsyncJob(msg, confirm_to, producer_id, seq_nr)
                            if delay == 0:
                                ctx.self.tell(job)
                            else:
                                # schedule to simulate slow consumer; Pekko's 10 ms, not `delay`
                                me = ctx.self
                                ctx.system.scheduler.schedule_once(0.010, lambda: me.tell(job))
                            return Behaviors.same
                        case TestConsumer.SomeAsyncJob(_, confirm_to, producer_id, seq_nr):
                            # when replacing producer the seqNr may start from 1 again
                            clean_processed = (
                                frozenset(p for p in processed if p[0] != producer_id)
                                if seq_nr == 1
                                else processed
                            )
                            if (producer_id, seq_nr) in clean_processed:
                                raise RuntimeError(
                                    f"Received duplicate [({producer_id},{seq_nr})]"
                                )
                            ctx.log.info("processed [%s] from [%s]", seq_nr, producer_id)
                            confirm_to.tell(ConsumerController.CONFIRMED)

                            if seq_nr >= end_seq_nr:
                                ctx.log.debug("End at [%s]", seq_nr)
                                end_reply_to.tell(
                                    TestConsumer.Collected(
                                        frozenset(p for p, _ in processed), message_count + 1
                                    )
                                )
                                return Behaviors.stopped()
                            return active(
                                clean_processed | {(producer_id, seq_nr)}, message_count + 1
                            )

                return on_message

            return active(frozenset(), 0)

        return setup


@dataclass(frozen=True, slots=True)
class _Tick:
    pass


_TICK: Final = _Tick()


class TestProducer:
    """Pekko's ``TestProducer``: sends ``Job("msg-n")`` on each ``RequestNext``, at once when
    ``delay`` is 0, else on the next tick of a ``delay`` timer."""

    @dataclass(frozen=True, slots=True)
    class RequestNext:
        send_to: ActorRef[Job]

    type Command = TestProducer.RequestNext | _Tick

    DEFAULT_PRODUCER_DELAY: Final = 0.020

    @staticmethod
    def apply(
        delay: float, producer_controller: ActorRef[ProducerController.Start[Job]]
    ) -> Behavior[TestProducer.Command]:
        @Behaviors.setup
        def setup(ctx: ActorContext[TestProducer.Command]) -> Behavior[TestProducer.Command]:
            def adapt(req: ProducerController.RequestNext[Job]) -> TestProducer.Command:
                return TestProducer.RequestNext(req.send_next_to)

            producer_controller.tell(ProducerController.Start(ctx.message_adapter(adapt)))

            if delay == 0:
                return _active_no_delay(1)  # simulate fast producer

            def with_timers(
                timers: TimerScheduler[TestProducer.Command],
            ) -> Behavior[TestProducer.Command]:
                timers.start_timer_with_fixed_delay(_TICK, _TICK, delay)
                return _idle(0)

            return Behaviors.with_timers(with_timers)

        return setup


class TestProducerWorkPulling:
    """Pekko's ``TestProducerWorkPulling``: ``TestProducer`` with a delay, started on a
    work-pulling producer controller."""

    @staticmethod
    def apply(
        delay: float, producer_controller: ActorRef[WorkPullingProducerController.Start[Job]]
    ) -> Behavior[TestProducer.Command]:
        @Behaviors.setup
        def setup(ctx: ActorContext[TestProducer.Command]) -> Behavior[TestProducer.Command]:
            def adapt(
                req: WorkPullingProducerController.RequestNext[Job],
            ) -> TestProducer.Command:
                return TestProducer.RequestNext(req.send_next_to)

            producer_controller.tell(
                WorkPullingProducerController.Start(ctx.message_adapter(adapt))
            )

            def with_timers(
                timers: TimerScheduler[TestProducer.Command],
            ) -> Behavior[TestProducer.Command]:
                timers.start_timer_with_fixed_delay(_TICK, _TICK, delay)
                return _idle(0)

            return Behaviors.with_timers(with_timers)

        return setup


def _idle(n: int) -> Behavior[TestProducer.Command]:
    @Behaviors.receive_message
    def on_message(msg: TestProducer.Command) -> Behavior[TestProducer.Command]:
        match msg:
            case _Tick():
                return Behaviors.same
            case TestProducer.RequestNext(send_to):
                return _active(n + 1, send_to)

    return on_message


def _active(n: int, send_to: ActorRef[Job]) -> Behavior[TestProducer.Command]:
    @Behaviors.receive
    def on_message(
        ctx: ActorContext[TestProducer.Command], msg: TestProducer.Command
    ) -> Behavior[TestProducer.Command]:
        match msg:
            case _Tick():
                _send_message(n, send_to, ctx)
                return _idle(n)
            case TestProducer.RequestNext():
                raise RuntimeError("Unexpected RequestNext, already got one.")

    return on_message


def _active_no_delay(n: int) -> Behavior[TestProducer.Command]:
    @Behaviors.receive
    def on_message(
        ctx: ActorContext[TestProducer.Command], msg: TestProducer.Command
    ) -> Behavior[TestProducer.Command]:
        match msg:
            case TestProducer.RequestNext(send_to):
                _send_message(n, send_to, ctx)
                return _active_no_delay(n + 1)
            case _:  # receivePartial
                return Behaviors.unhandled

    return on_message


def _send_message(n: int, send_to: ActorRef[Job], ctx: ActorContext[Any]) -> None:
    msg = f"msg-{n}"
    ctx.log.info("sent %s", msg)
    send_to.tell(Job(msg))


@dataclass(frozen=True, slots=True)
class _Confirmed:
    seq_nr: int


@dataclass(frozen=True, slots=True)
class _AskTimeout:
    pass


class TestProducerWithAsk:
    """Pekko's ``TestProducerWithAsk``: on each tick after a ``RequestNext``, asks
    ``MessageWithConfirmation(Job("msg-n"))`` and tells ``reply_probe`` the confirmed seqNr."""

    @dataclass(frozen=True, slots=True)
    class RequestNext:
        ask_to: ActorRef[ProducerController.MessageWithConfirmation[Job]]

    type Command = TestProducerWithAsk.RequestNext | _Tick | _Confirmed | _AskTimeout

    ASK_TIMEOUT: Final = 10.0

    @staticmethod
    def apply(
        delay: float,
        reply_probe: ActorRef[int],
        producer_controller: ActorRef[ProducerController.Start[Job]],
    ) -> Behavior[TestProducerWithAsk.Command]:
        @Behaviors.setup
        def setup(
            ctx: ActorContext[TestProducerWithAsk.Command],
        ) -> Behavior[TestProducerWithAsk.Command]:
            def adapt(req: ProducerController.RequestNext[Job]) -> TestProducerWithAsk.Command:
                return TestProducerWithAsk.RequestNext(req.ask_next_to)

            producer_controller.tell(ProducerController.Start(ctx.message_adapter(adapt)))

            def with_timers(
                timers: TimerScheduler[TestProducerWithAsk.Command],
            ) -> Behavior[TestProducerWithAsk.Command]:
                timers.start_timer_with_fixed_delay(_TICK, _TICK, delay)
                return _ask_idle(0, reply_probe)

            return Behaviors.with_timers(with_timers)

        return setup


def _ask_idle(n: int, reply_probe: ActorRef[int]) -> Behavior[TestProducerWithAsk.Command]:
    @Behaviors.receive
    def on_message(
        ctx: ActorContext[TestProducerWithAsk.Command], msg: TestProducerWithAsk.Command
    ) -> Behavior[TestProducerWithAsk.Command]:
        match msg:
            case _Tick():
                return Behaviors.same
            case TestProducerWithAsk.RequestNext(send_to):
                return _ask_active(n + 1, reply_probe, send_to)
            case _Confirmed(seq_nr):
                reply_probe.tell(seq_nr)
                return Behaviors.same
            case _AskTimeout():
                ctx.log.warning("Timeout")
                return Behaviors.same

    return on_message


def _ask_active(
    n: int,
    reply_probe: ActorRef[int],
    send_to: ActorRef[ProducerController.MessageWithConfirmation[Job]],
) -> Behavior[TestProducerWithAsk.Command]:
    @Behaviors.receive
    def on_message(
        ctx: ActorContext[TestProducerWithAsk.Command], msg: TestProducerWithAsk.Command
    ) -> Behavior[TestProducerWithAsk.Command]:
        match msg:
            case _Tick():
                msg_text = f"msg-{n}"
                ctx.log.info("sent %s", msg_text)

                def adapt(result: Try[int]) -> TestProducerWithAsk.Command:
                    match result:
                        case Success(seq_nr):
                            return _Confirmed(seq_nr)
                        case Failure():
                            return _AskTimeout()

                ctx.ask(
                    send_to,
                    lambda ask_reply_to: ProducerController.MessageWithConfirmation(
                        Job(msg_text), ask_reply_to
                    ),
                    adapt,
                    TestProducerWithAsk.ASK_TIMEOUT,
                )
                return _ask_idle(n, reply_probe)
            case TestProducerWithAsk.RequestNext():
                raise RuntimeError("Unexpected RequestNext, already got one.")
            case _Confirmed(seq_nr):
                ctx.log.info("Reply Confirmed [%s]", seq_nr)
                reply_probe.tell(seq_nr)
                return Behaviors.same
            case _AskTimeout():
                ctx.log.warning("Timeout")
                return Behaviors.same

    return on_message
