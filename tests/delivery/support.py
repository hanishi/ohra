"""The pieces of Apache Pekko's TestConsumer (TestConsumer.scala) and TestDurableProducerQueue
(TestDurableProducerQueue.scala) that the delivery tests share. Test modules import it as a module
(``from . import support``)."""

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
    SupervisorStrategy,
)
from ohra.remote.serialization import Serialization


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
