"""Apache Pekko's ``ProducerController`` (ProducerController.scala) and its actor,
ProducerControllerImpl.scala.

The producer starts the flow by sending ``Start`` to the producer controller, which replies
``RequestNext``: the producer may then send one message. Each message is wrapped in a
``SequencedMessage`` with a sequence number, starting at 1 without gaps, and sent to the consumer
controller; the first without waiting for a ``Request``, the others up to what the consumer
controller has requested. Unconfirmed messages are kept to be resent on ``Resend``, unless the
consumer controller does not support resending. With a durable queue, the state is loaded from it
at start, and each message is stored before it is sent.

Chunking is not ported."""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from itertools import dropwhile
from typing import TYPE_CHECKING, Any, Final, cast

from ..behavior import Behavior, Behaviors
from ..eventstream import DeadLetterSuppression
from ..ref import ActorRef
from ..remote.remoting import RemoteRef
from ..remote.serialization import Serialization
from ..result import Failure, Success, Try
from . import consumer_controller
from .durable_producer_queue import DurableProducerQueue

if TYPE_CHECKING:
    from ..cell import TimerScheduler
    from ..context import ActorContext

type SeqNr = int


@dataclass(frozen=True, slots=True)
class Request(DeadLetterSuppression):
    """Sent by the consumer controller to allow the producer controller to send up to
    ``request_up_to_seq_nr``, confirming everything up to ``confirmed_seq_nr``."""

    confirmed_seq_nr: SeqNr
    request_up_to_seq_nr: SeqNr
    support_resend: bool
    via_timeout: bool

    def __post_init__(self) -> None:
        if self.confirmed_seq_nr > self.request_up_to_seq_nr:
            raise ValueError(
                f"confirmedSeqNr [{self.confirmed_seq_nr}] should be <= "
                f"requestUpToSeqNr [{self.request_up_to_seq_nr}]"
            )


@dataclass(frozen=True, slots=True)
class Resend(DeadLetterSuppression):
    from_seq_nr: SeqNr


@dataclass(frozen=True, slots=True)
class Ack(DeadLetterSuppression):
    confirmed_seq_nr: SeqNr


class ProducerController:
    @dataclass(frozen=True, slots=True)
    class RequestNext[A]:
        """Sent to the producer: it may send one ``A`` to ``send_next_to``, or one
        ``MessageWithConfirmation`` to ``ask_next_to``."""

        producer_id: str
        current_seq_nr: SeqNr
        confirmed_seq_nr: SeqNr
        send_next_to: ActorRef[A]
        ask_next_to: ActorRef[ProducerController.MessageWithConfirmation[A]]

    @dataclass(frozen=True, slots=True)
    class Start[A]:
        producer: ActorRef[ProducerController.RequestNext[A]]

    @dataclass(frozen=True, slots=True)
    class MessageWithConfirmation[A]:
        """Replied to with the sequence number once the message is confirmed."""

        message: A
        reply_to: ActorRef[SeqNr]

    @dataclass(frozen=True, slots=True)
    class RegisterConsumer[A]:
        consumer_controller: ActorRef[consumer_controller.ConsumerController.Command[A]]

    @dataclass(frozen=True, slots=True)
    class Settings:
        durable_queue_request_timeout: float = 3.0
        durable_queue_retry_attempts: int = 10
        durable_queue_resend_first_interval: float = 1.0

    type Command[A] = ProducerController.Start[A] | ProducerController.RegisterConsumer[A]

    @staticmethod
    def apply[A](
        producer_id: str,
        durable_queue_behavior: Behavior[DurableProducerQueue.Command[A]] | None = None,
        settings: ProducerController.Settings | None = None,
    ) -> Behavior[ProducerController.Command[A]]:
        """The producer controller; ``A`` comes from the annotation the behavior is assigned to.
        With ``durable_queue_behavior`` it spawns the durable queue as its child ``durable``."""
        behavior = _producer_controller(
            producer_id, durable_queue_behavior, settings or ProducerController.Settings(), None
        )
        return cast(Behavior[ProducerController.Command[A]], behavior)  # Pekko's narrow

    @staticmethod
    def _apply[A](
        producer_id: str,
        durable_queue_behavior: Behavior[DurableProducerQueue.Command[A]] | None,
        settings: ProducerController.Settings | None,
        send: Callable[[consumer_controller.ConsumerController.SequencedMessage[A]], None],
    ) -> Behavior[ProducerController.Command[A]]:
        """Pekko's internal overload with a custom ``send``, for example where the message must
        be wrapped in a sharding envelope. A ``RegisterConsumer`` replaces it."""
        behavior = _producer_controller(
            producer_id, durable_queue_behavior, settings or ProducerController.Settings(), send
        )
        return cast(Behavior[ProducerController.Command[A]], behavior)  # Pekko's narrow


for _cls in (Request, Resend, Ack, ProducerController.RegisterConsumer):
    Serialization.register(_cls, f"delivery.{_cls.__qualname__}")


@dataclass(frozen=True, slots=True)
class ResendFirstUnconfirmed:
    """Pekko's ``ResendFirstUnconfirmed``: resend the first unconfirmed message."""


_TRACE = 5  # Pekko's trace level, below DEBUG

type _SequencedMessage = consumer_controller.ConsumerController.SequencedMessage[Any]
type _Send = Callable[[_SequencedMessage], None]


@dataclass(frozen=True, slots=True)
class _Msg:
    msg: Any


@dataclass(frozen=True, slots=True)
class _ResendFirst:
    """Pekko's ``ResendFirst``: the resend-first timer's key and message."""


_RESEND_FIRST: Final = _ResendFirst()


@dataclass(frozen=True, slots=True)
class _LoadStateReply:
    state: DurableProducerQueue.State[Any]


@dataclass(frozen=True, slots=True)
class _LoadStateFailed:
    attempt: int


@dataclass(frozen=True, slots=True)
class _StoreMessageSentFailed:
    message_sent: DurableProducerQueue.MessageSent[Any]
    attempt: int


@dataclass(frozen=True, slots=True)
class _StoreMessageSentCompleted:
    message_sent: DurableProducerQueue.MessageSent[Any]


@dataclass(frozen=True, slots=True)
class _DurableQueueTerminated:
    pass


_DURABLE_QUEUE_TERMINATED: Final = _DurableQueueTerminated()


type _InternalCommand = (
    ProducerController.Command[Any]
    | ProducerController.MessageWithConfirmation[Any]
    | Request
    | Resend
    | Ack
    | ResendFirstUnconfirmed
    | _Msg
    | _ResendFirst
    | _LoadStateReply
    | _LoadStateFailed
    | _StoreMessageSentFailed
    | _StoreMessageSentCompleted
    | _DurableQueueTerminated
)


@dataclass(frozen=True, slots=True)
class _State:
    requested: bool
    current_seq_nr: SeqNr
    confirmed_seq_nr: SeqNr
    requested_seq_nr: SeqNr
    reply_after_store: Mapping[SeqNr, ActorRef[SeqNr]]
    support_resend: bool
    unconfirmed: tuple[_SequencedMessage, ...]
    # without chunking: the one message being stored in the durable queue, or empty
    remaining_chunks: tuple[_SequencedMessage, ...]
    store_message_sent_in_progress: SeqNr
    first_seq_nr: SeqNr
    producer: ActorRef[ProducerController.RequestNext[Any]]
    send: _Send


def _now_millis() -> int:
    return time.time_ns() // 1_000_000


def _producer_controller(
    producer_id: str,
    durable_queue_behavior: Behavior[DurableProducerQueue.Command[Any]] | None,
    settings: ProducerController.Settings,
    send: _Send | None,
) -> Behavior[_InternalCommand]:
    """Pekko's two ``ProducerControllerImpl.apply``: without ``send`` the SequencedMessages go
    to the registered consumer controller, with it to ``send`` until one registers."""

    @Behaviors.setup
    def setup(ctx: ActorContext[_InternalCommand]) -> Behavior[_InternalCommand]:
        durable_queue = _ask_load_state_spawning(ctx, durable_queue_behavior, settings)

        def then_become_active(
            producer: ActorRef[ProducerController.RequestNext[Any]],
            consumer: ActorRef[Any],
            loaded_state: DurableProducerQueue.State[Any],
        ) -> Behavior[_InternalCommand]:
            return _become_active(
                producer_id,
                durable_queue,
                settings,
                _create_state(
                    ctx.self,
                    producer_id,
                    consumer.tell if send is None else send,
                    producer,
                    loaded_state,
                ),
            )

        return _waiting_for_initialization(
            ctx,
            None,
            # ConsumerController not used with a custom send
            None if send is None else consumer_controller._dead_letters_ref(ctx),  # pyright: ignore[reportPrivateUsage]
            durable_queue,
            settings,
            _create_initial_state(durable_queue is not None),
            then_become_active,
        )

    return setup


def _ask_load_state_spawning(
    ctx: ActorContext[_InternalCommand],
    durable_queue_behavior: Behavior[DurableProducerQueue.Command[Any]] | None,
    settings: ProducerController.Settings,
) -> ActorRef[DurableProducerQueue.Command[Any]] | None:
    """Pekko's first ``askLoadState``: spawn and watch the durable queue, then ask it."""
    if durable_queue_behavior is None:
        return None
    ref = ctx.spawn(durable_queue_behavior, "durable")
    ctx.watch_with(ref, _DURABLE_QUEUE_TERMINATED)
    _ask_load_state(ctx, ref, settings, attempt=1)
    return ref


def _ask_load_state(
    ctx: ActorContext[_InternalCommand],
    durable_queue: ActorRef[DurableProducerQueue.Command[Any]] | None,
    settings: ProducerController.Settings,
    attempt: int,
) -> None:
    if durable_queue is None:
        return

    def adapt(result: Try[DurableProducerQueue.State[Any]]) -> _InternalCommand:
        match result:
            case Success(state):
                return _LoadStateReply(state)
            case Failure():
                return _LoadStateFailed(attempt)  # timeout

    ctx.ask(
        durable_queue,
        lambda reply_to: DurableProducerQueue.LoadState(reply_to),
        adapt,
        settings.durable_queue_request_timeout,
    )


def _create_initial_state(has_durable_queue: bool) -> DurableProducerQueue.State[Any] | None:
    return None if has_durable_queue else DurableProducerQueue.State.empty()


def _create_state(
    self: ActorRef[_InternalCommand],
    producer_id: str,
    send: _Send,
    producer: ActorRef[ProducerController.RequestNext[Any]],
    loaded_state: DurableProducerQueue.State[Any],
) -> _State:
    unconfirmed = tuple(
        consumer_controller.ConsumerController.SequencedMessage(
            producer_id, u.seq_nr, u.message, i == 0, u.ack, self
        )
        for i, u in enumerate(loaded_state.unconfirmed)
    )
    return _State(
        requested=False,
        current_seq_nr=loaded_state.current_seq_nr,
        confirmed_seq_nr=loaded_state.highest_confirmed_seq_nr,
        requested_seq_nr=loaded_state.current_seq_nr,
        reply_after_store={},
        support_resend=True,
        unconfirmed=unconfirmed,
        remaining_chunks=(),
        store_message_sent_in_progress=0,
        first_seq_nr=loaded_state.highest_confirmed_seq_nr + 1,
        producer=producer,
        send=send,
    )


def _waiting_for_initialization(
    ctx: ActorContext[_InternalCommand],
    producer: ActorRef[ProducerController.RequestNext[Any]] | None,
    consumer: ActorRef[Any] | None,
    durable_queue: ActorRef[DurableProducerQueue.Command[Any]] | None,
    settings: ProducerController.Settings,
    initial_state: DurableProducerQueue.State[Any] | None,
    then_become_active: Callable[
        [
            ActorRef[ProducerController.RequestNext[Any]],
            ActorRef[Any],
            DurableProducerQueue.State[Any],
        ],
        Behavior[_InternalCommand],
    ],
) -> Behavior[_InternalCommand]:
    @Behaviors.receive
    def on_message(
        ctx: ActorContext[_InternalCommand], msg: _InternalCommand
    ) -> Behavior[_InternalCommand]:
        match msg:
            case ProducerController.RegisterConsumer(c):
                if producer is not None and initial_state is not None:
                    return then_become_active(producer, c, initial_state)
                return _waiting_for_initialization(
                    ctx, producer, c, durable_queue, settings, initial_state, then_become_active
                )
            case ProducerController.Start(p):
                if consumer is not None and initial_state is not None:
                    return then_become_active(p, consumer, initial_state)
                return _waiting_for_initialization(
                    ctx, p, consumer, durable_queue, settings, initial_state, then_become_active
                )
            case _LoadStateReply(state):
                if producer is not None and consumer is not None:
                    return then_become_active(producer, consumer, state)
                return _waiting_for_initialization(
                    ctx, producer, consumer, durable_queue, settings, state, then_become_active
                )
            case _LoadStateFailed(attempt):
                if attempt >= settings.durable_queue_retry_attempts:
                    error_message = f"LoadState failed after [{attempt}] attempts, giving up."
                    ctx.log.error(error_message)
                    raise TimeoutError(error_message)
                ctx.log.warning(
                    "LoadState failed, attempt [%s] of [%s], retrying.",
                    attempt,
                    settings.durable_queue_retry_attempts,
                )
                # retry
                _ask_load_state(ctx, durable_queue, settings, attempt + 1)
                return Behaviors.same
            case _DurableQueueTerminated():
                raise RuntimeError("DurableQueue was unexpectedly terminated.")
            case _:  # receiveMessagePartial
                return Behaviors.unhandled

    return on_message


def _become_active(
    producer_id: str,
    durable_queue: ActorRef[DurableProducerQueue.Command[Any]] | None,
    settings: ProducerController.Settings,
    state: _State,
) -> Behavior[_InternalCommand]:
    @Behaviors.setup
    def setup(ctx: ActorContext[_InternalCommand]) -> Behavior[_InternalCommand]:
        def with_timers(timers: TimerScheduler[_InternalCommand]) -> Behavior[_InternalCommand]:
            msg_adapter: ActorRef[Any] = ctx.message_adapter(_Msg)
            if not state.unconfirmed:
                state.producer.tell(
                    ProducerController.RequestNext(
                        producer_id,
                        state.current_seq_nr,
                        state.confirmed_seq_nr,
                        msg_adapter,
                        ctx.self,
                    )
                )
                requested = True
            else:
                ctx.log.debug("Starting with [%s] unconfirmed.", len(state.unconfirmed))
                ctx.self.tell(_RESEND_FIRST)
                requested = False
            active = _producer_controller_impl(
                ctx, producer_id, durable_queue, settings, msg_adapter, timers
            )
            return active(replace(state, requested=requested))

        return Behaviors.with_timers(with_timers)

    return setup


def _enforce_local_producer(ref: ActorRef[Any]) -> None:
    if isinstance(ref, RemoteRef):
        raise ValueError(f"Consumer [{ref}] should be local.")


def _producer_controller_impl(
    ctx: ActorContext[_InternalCommand],
    producer_id: str,
    durable_queue: ActorRef[DurableProducerQueue.Command[Any]] | None,
    settings: ProducerController.Settings,
    msg_adapter: ActorRef[Any],
    timers: TimerScheduler[_InternalCommand],
) -> Callable[[_State], Behavior[_InternalCommand]]:
    """Pekko's ``ProducerControllerImpl`` class. Returns ``active``."""
    trace_enabled = ctx.log.isEnabledFor(_TRACE)
    log = ctx.log
    sequenced_message = consumer_controller.ConsumerController.SequencedMessage
    no_qualifier = DurableProducerQueue.NO_QUALIFIER

    def request_next(
        seq_nr: SeqNr, confirmed_seq_nr: SeqNr
    ) -> ProducerController.RequestNext[Any]:
        return ProducerController.RequestNext(
            producer_id, seq_nr, confirmed_seq_nr, msg_adapter, ctx.self
        )

    def active(s: _State) -> Behavior[_InternalCommand]:
        # Pekko's onMsg; without chunking newRemainingChunks is always empty
        def on_msg(
            seq_msg: _SequencedMessage, new_reply_after_store: Mapping[SeqNr, ActorRef[SeqNr]]
        ) -> Behavior[_InternalCommand]:
            check_on_msg_requested_state()
            if trace_enabled:
                log.log(
                    _TRACE,
                    "Sending [%s] with seqNr [%s].",
                    f"{type(seq_msg.message).__module__}.{type(seq_msg.message).__qualname__}",
                    s.current_seq_nr,
                )
            # no resending, no need to keep unconfirmed
            new_unconfirmed = (*s.unconfirmed, seq_msg) if s.support_resend else ()

            if s.current_seq_nr == s.first_seq_nr:
                timers.start_timer_with_fixed_delay(
                    _RESEND_FIRST, _RESEND_FIRST, settings.durable_queue_resend_first_interval
                )

            s.send(seq_msg)
            if s.current_seq_nr == s.requested_seq_nr:
                new_requested = False  # newRemainingChunks.nonEmpty
            else:  # seqMsg.isLastChunk: every message is its own last chunk
                s.producer.tell(request_next(s.current_seq_nr + 1, s.confirmed_seq_nr))
                new_requested = True

            return active(
                replace(
                    s,
                    requested=new_requested,
                    current_seq_nr=s.current_seq_nr + 1,
                    reply_after_store=new_reply_after_store,
                    unconfirmed=new_unconfirmed,
                    remaining_chunks=(),
                    store_message_sent_in_progress=0,
                )
            )

        def check_on_msg_requested_state() -> None:
            if not s.requested or s.current_seq_nr > s.requested_seq_nr:
                raise RuntimeError(
                    f"Unexpected Msg when no demand, requested {s.requested}, "
                    f"requestedSeqNr {s.requested_seq_nr}, currentSeqNr {s.current_seq_nr}"
                )

        def check_receive_message_remaining_chunks_state() -> None:
            if s.remaining_chunks:
                raise RuntimeError(
                    "Received unexpected message before sending remaining "
                    f"[{len(s.remaining_chunks)}] chunks."
                )

        def receive_request(
            new_confirmed_seq_nr: SeqNr,
            new_requested_seq_nr: SeqNr,
            support_resend: bool,
            via_timeout: bool,
        ) -> Behavior[_InternalCommand]:
            log.debug(
                "Received Request, confirmed [%s], requested [%s], current [%s]",
                new_confirmed_seq_nr,
                new_requested_seq_nr,
                s.current_seq_nr,
            )

            state_after_ack = on_ack(new_confirmed_seq_nr)

            new_unconfirmed = state_after_ack.unconfirmed if support_resend else ()

            if (via_timeout or new_confirmed_seq_nr == s.first_seq_nr) and support_resend:
                # the last message was lost and no more message was sent that would trigger Resend
                resend_unconfirmed(new_unconfirmed)

            # when supportResend=false the requestedSeqNr window must be expanded if all sent
            # messages were lost
            if not support_resend and new_requested_seq_nr <= state_after_ack.current_seq_nr:
                new_requested_seq_nr2 = state_after_ack.current_seq_nr + (
                    new_requested_seq_nr - new_confirmed_seq_nr
                )
            else:
                new_requested_seq_nr2 = new_requested_seq_nr
            if new_requested_seq_nr2 != new_requested_seq_nr:
                log.debug(
                    "Expanded requestedSeqNr from [%s] to [%s], because current [%s] and all "
                    "were probably lost",
                    new_requested_seq_nr,
                    new_requested_seq_nr2,
                    state_after_ack.current_seq_nr,
                )

            if new_requested_seq_nr2 > s.requested_seq_nr:
                # Pekko's remainingChunks.nonEmpty branch (SendChunk) is not reachable without
                # chunking: a message is pending only while it is being stored
                if s.store_message_sent_in_progress != 0:
                    new_requested = s.requested
                elif not s.requested and (new_requested_seq_nr2 - s.current_seq_nr) > 0:
                    s.producer.tell(request_next(s.current_seq_nr, new_confirmed_seq_nr))
                    new_requested = True
                else:
                    new_requested = s.requested

                return active(
                    replace(
                        state_after_ack,
                        requested=new_requested,
                        requested_seq_nr=new_requested_seq_nr2,
                        support_resend=support_resend,
                        unconfirmed=new_unconfirmed,
                    )
                )
            return active(
                replace(
                    state_after_ack, support_resend=support_resend, unconfirmed=new_unconfirmed
                )
            )

        def receive_ack(new_confirmed_seq_nr: SeqNr) -> Behavior[_InternalCommand]:
            if trace_enabled:
                log.log(
                    _TRACE,
                    "Received Ack, confirmed [%s], current [%s].",
                    new_confirmed_seq_nr,
                    s.current_seq_nr,
                )
            state_after_ack = on_ack(new_confirmed_seq_nr)
            if new_confirmed_seq_nr == s.first_seq_nr and state_after_ack.unconfirmed:
                resend_unconfirmed(state_after_ack.unconfirmed)
            return active(state_after_ack)

        def on_ack(new_confirmed_seq_nr: SeqNr) -> _State:
            replies = [(n, r) for n, r in s.reply_after_store.items() if n <= new_confirmed_seq_nr]
            new_reply_after_store = {
                n: r for n, r in s.reply_after_store.items() if n > new_confirmed_seq_nr
            }
            if replies and trace_enabled:
                log.log(
                    _TRACE,
                    "Sending confirmation replies from [%s] to [%s].",
                    replies[0][0],
                    replies[-1][0],
                )
            for seq_nr, reply_to in replies:
                reply_to.tell(seq_nr)

            if s.support_resend:
                new_unconfirmed = tuple(
                    dropwhile(lambda m: m.seq_nr <= new_confirmed_seq_nr, s.unconfirmed)
                )
            else:
                new_unconfirmed = ()

            if new_confirmed_seq_nr == s.first_seq_nr:
                timers.cancel(_RESEND_FIRST)

            new_max_confirmed_seq_nr = max(s.confirmed_seq_nr, new_confirmed_seq_nr)

            # Storing the confirmedSeqNr can be "write behind", at-least-once delivery
            if durable_queue is not None and new_max_confirmed_seq_nr != s.confirmed_seq_nr:
                durable_queue.tell(
                    DurableProducerQueue.StoreMessageConfirmed(
                        new_max_confirmed_seq_nr, no_qualifier, _now_millis()
                    )
                )

            return replace(
                s,
                confirmed_seq_nr=new_max_confirmed_seq_nr,
                reply_after_store=new_reply_after_store,
                unconfirmed=new_unconfirmed,
            )

        def receive_store_message_sent_completed(seq_nr: SeqNr) -> Behavior[_InternalCommand]:
            if seq_nr == s.store_message_sent_in_progress:
                if seq_nr != s.current_seq_nr:
                    raise RuntimeError(
                        f"currentSeqNr [{s.current_seq_nr}] not matching stored seqNr [{seq_nr}]"
                    )
                seq_msg = s.remaining_chunks[0]
                if seq_nr != seq_msg.seq_nr:
                    raise RuntimeError(
                        f"seqNr [{seq_msg.seq_nr}] not matching stored seqNr [{seq_nr}]"
                    )

                reply_to = s.reply_after_store.get(seq_nr)
                if reply_to is not None:
                    if trace_enabled:
                        log.log(
                            _TRACE, "Sending confirmation reply to [%s] after storage.", seq_nr
                        )
                    reply_to.tell(seq_nr)
                new_reply_after_store = {
                    n: r for n, r in s.reply_after_store.items() if n != seq_nr
                }

                return on_msg(seq_msg, new_reply_after_store)
            log.debug(
                "Received StoreMessageSentCompleted for seqNr [%s] but waiting for [%s]. "
                "Probably due to retry.",
                seq_nr,
                s.store_message_sent_in_progress,
            )
            return Behaviors.same

        def receive_store_message_sent_failed(
            f: _StoreMessageSentFailed,
        ) -> Behavior[_InternalCommand]:
            if f.message_sent.seq_nr == s.store_message_sent_in_progress:
                if f.attempt >= settings.durable_queue_retry_attempts:
                    error_message = (
                        f"StoreMessageSentFailed seqNr [{f.message_sent.seq_nr}] failed after "
                        f"[{f.attempt}] attempts, giving up."
                    )
                    log.error(error_message)
                    raise TimeoutError(error_message)
                log.warning(
                    "StoreMessageSent seqNr [%s] failed, attempt [%s] of [%s], retrying.",
                    f.message_sent.seq_nr,
                    f.attempt,
                    settings.durable_queue_retry_attempts,
                )
                # retry; without chunking every message is its own first chunk
                store_message_sent(f.message_sent, f.attempt + 1)
            return Behaviors.same

        def receive_resend(from_seq_nr: SeqNr) -> Behavior[_InternalCommand]:
            resend_unconfirmed(tuple(dropwhile(lambda m: m.seq_nr < from_seq_nr, s.unconfirmed)))
            if from_seq_nr == 0 and s.unconfirmed:
                new_unconfirmed = (s.unconfirmed[0].as_first(), *s.unconfirmed[1:])
                return active(replace(s, unconfirmed=new_unconfirmed))
            return Behaviors.same

        def resend_unconfirmed(new_unconfirmed: tuple[_SequencedMessage, ...]) -> None:
            if new_unconfirmed:
                log.debug(
                    "Resending [%s - %s].", new_unconfirmed[0].seq_nr, new_unconfirmed[-1].seq_nr
                )
                for m in new_unconfirmed:
                    s.send(m)

        def receive_resend_first_unconfirmed() -> Behavior[_InternalCommand]:
            if s.unconfirmed:
                log.debug("Resending first unconfirmed [%s].", s.unconfirmed[0].seq_nr)
                s.send(s.unconfirmed[0])
            return Behaviors.same

        def receive_resend_first() -> Behavior[_InternalCommand]:
            if s.unconfirmed and s.unconfirmed[0].seq_nr == s.first_seq_nr:
                log.debug("Resending first, [%s].", s.first_seq_nr)
                s.send(s.unconfirmed[0].as_first())
            elif s.current_seq_nr > s.first_seq_nr:
                timers.cancel(_RESEND_FIRST)
            return Behaviors.same

        def receive_start(start: ProducerController.Start[Any]) -> Behavior[_InternalCommand]:
            _enforce_local_producer(start.producer)
            log.debug(
                "Register new Producer [%s], currentSeqNr [%s].", start.producer, s.current_seq_nr
            )
            if s.requested and not s.remaining_chunks:
                start.producer.tell(request_next(s.current_seq_nr, s.confirmed_seq_nr))
            return active(replace(s, producer=start.producer))

        def receive_register_consumer(
            consumer: ActorRef[Any],
        ) -> Behavior[_InternalCommand]:
            new_first_seq_nr = s.unconfirmed[0].seq_nr if s.unconfirmed else s.current_seq_nr
            log.debug(
                "Register new ConsumerController [%s], starting with seqNr [%s].",
                consumer,
                new_first_seq_nr,
            )
            if s.unconfirmed:
                timers.start_timer_with_fixed_delay(
                    _RESEND_FIRST, _RESEND_FIRST, settings.durable_queue_resend_first_interval
                )
                ctx.self.tell(_RESEND_FIRST)
            # update the send function
            return active(replace(s, first_seq_nr=new_first_seq_nr, send=consumer.tell))

        # Pekko's chunk() without chunking: the one SequencedMessage
        def sequenced(m: Any, ack: bool) -> _SequencedMessage:
            return sequenced_message(
                producer_id, s.current_seq_nr, m, s.current_seq_nr == s.first_seq_nr, ack, ctx.self
            )

        def store_and_wait(
            seq_msg: _SequencedMessage, new_reply_after_store: Mapping[SeqNr, ActorRef[SeqNr]]
        ) -> Behavior[_InternalCommand]:
            store_message_sent(
                DurableProducerQueue.MessageSent(
                    seq_msg.seq_nr, seq_msg.message, seq_msg.ack, no_qualifier, _now_millis()
                ),
                attempt=1,
            )
            return active(
                replace(
                    s,
                    reply_after_store=new_reply_after_store,
                    remaining_chunks=(seq_msg,),
                    store_message_sent_in_progress=seq_msg.seq_nr,
                )
            )

        @Behaviors.receive
        def on_message(
            _ctx: ActorContext[_InternalCommand], msg: _InternalCommand
        ) -> Behavior[_InternalCommand]:
            match msg:
                case ProducerController.MessageWithConfirmation(m, reply_to):
                    check_receive_message_remaining_chunks_state()
                    seq_msg = sequenced(m, ack=True)
                    new_reply_after_store = {**s.reply_after_store, seq_msg.seq_nr: reply_to}
                    if durable_queue is None:
                        return on_msg(seq_msg, new_reply_after_store)
                    return store_and_wait(seq_msg, new_reply_after_store)
                case _Msg(m):
                    check_receive_message_remaining_chunks_state()
                    seq_msg = sequenced(m, ack=False)
                    if durable_queue is None:
                        return on_msg(seq_msg, s.reply_after_store)
                    return store_and_wait(seq_msg, s.reply_after_store)
                case _StoreMessageSentCompleted(sent):
                    return receive_store_message_sent_completed(sent.seq_nr)
                case _StoreMessageSentFailed() as f:
                    return receive_store_message_sent_failed(f)
                case Request(
                    new_confirmed_seq_nr, new_requested_seq_nr, support_resend, via_timeout
                ):
                    return receive_request(
                        new_confirmed_seq_nr, new_requested_seq_nr, support_resend, via_timeout
                    )
                case Ack(new_confirmed_seq_nr):
                    return receive_ack(new_confirmed_seq_nr)
                case Resend(from_seq_nr):
                    return receive_resend(from_seq_nr)
                case _ResendFirst():
                    return receive_resend_first()
                case ResendFirstUnconfirmed():
                    return receive_resend_first_unconfirmed()
                case ProducerController.Start() as start:
                    return receive_start(start)
                case ProducerController.RegisterConsumer(consumer):
                    return receive_register_consumer(consumer)
                case _DurableQueueTerminated():
                    raise RuntimeError("DurableQueue was unexpectedly terminated.")
                case _:
                    raise RuntimeError(f"Unexpected message: {msg}")

        return on_message

    def store_message_sent(
        message_sent: DurableProducerQueue.MessageSent[Any], attempt: int
    ) -> None:
        assert durable_queue is not None  # Pekko's durableQueue.get

        def adapt(result: Try[DurableProducerQueue.StoreMessageSentAck]) -> _InternalCommand:
            match result:
                case Success():
                    return _StoreMessageSentCompleted(message_sent)
                case Failure():
                    return _StoreMessageSentFailed(message_sent, attempt)  # timeout

        ctx.ask(
            durable_queue,
            lambda reply_to: DurableProducerQueue.StoreMessageSent(message_sent, reply_to),
            adapt,
            settings.durable_queue_request_timeout,
        )

    return active
