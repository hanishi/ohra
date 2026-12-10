"""Apache Pekko's ``ConsumerController`` (ConsumerController.scala) and its actor,
ConsumerControllerImpl.scala.

The consumer starts the flow by sending ``Start`` to the consumer controller. The producer
controller sends the first message without waiting for a ``Request``; the consumer controller
sends the first ``Request`` once it has that message and ``Start``, a new one when half of the
requested window remains, and retries it when nothing arrives, as messages may be lost. Each
message is delivered to the consumer wrapped in ``Delivery``, and the next is not delivered
before the consumer replies ``Confirmed``: messages that arrive meanwhile are stashed. A message
with an unexpected sequence number makes it send ``Resend`` and ignore everything until the
expected one arrives.

Chunking is not ported."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any, Final, cast

from ..behavior import Behavior, Behaviors, StashBuffer
from ..eventstream import DeadLetterSuppression
from ..receptionist import Receptionist, Register, ServiceKey
from ..ref import ActorRef, FunctionRef
from ..remote.remoting import RemoteRef
from ..remote.serialization import Serialization
from ..signals import PostStop, Signal
from . import producer_controller

if TYPE_CHECKING:
    from ..cell import TimerScheduler
    from ..context import ActorContext

type SeqNr = int


class ConsumerController:
    @dataclass(frozen=True, slots=True)
    class Confirmed:
        """Send to ``Delivery.confirm_to`` when the message has been processed."""

    CONFIRMED: Final = Confirmed()

    @dataclass(frozen=True, slots=True)
    class Delivery[A]:
        message: A
        confirm_to: ActorRef[ConsumerController.Confirmed]
        producer_id: str
        seq_nr: SeqNr

    @dataclass(frozen=True, slots=True)
    class Start[A]:
        deliver_to: ActorRef[ConsumerController.Delivery[A]]

    @dataclass(frozen=True, slots=True)
    class RegisterToProducerController[A]:
        producer_controller: ActorRef[producer_controller.ProducerController.Command[A]]

    @dataclass(frozen=True, slots=True)
    class DeliverThenStop[A]:
        """Stop after the messages already delivered are confirmed."""

    @dataclass(frozen=True, slots=True)
    class SequencedMessage[A](DeadLetterSuppression):
        """The message the producer controller sends to the consumer controller."""

        producer_id: str
        seq_nr: SeqNr
        message: A
        first: bool
        ack: bool
        producer_controller: ActorRef[Any] = field(compare=False)

        def as_first(self) -> ConsumerController.SequencedMessage[A]:
            return ConsumerController.SequencedMessage(
                self.producer_id,
                self.seq_nr,
                self.message,
                True,
                self.ack,
                self.producer_controller,
            )

    @dataclass(frozen=True, slots=True)
    class Settings:
        flow_control_window: int = 50
        resend_interval_min: float = 2.0
        resend_interval_max: float = 30.0
        only_flow_control: bool = False

    type Command[A] = (
        ConsumerController.Start[A]
        | ConsumerController.SequencedMessage[A]
        | ConsumerController.RegisterToProducerController[A]
        | ConsumerController.DeliverThenStop[A]
    )

    @staticmethod
    def apply[A](
        service_key: ServiceKey[ConsumerController.Command[A]] | None = None,
        settings: ConsumerController.Settings | None = None,
    ) -> Behavior[ConsumerController.Command[A]]:
        """The consumer controller; ``A`` comes from the annotation the behavior is assigned to.
        With ``service_key`` it registers itself with the receptionist under that key, for a
        work-pulling producer controller to find."""
        behavior = _consumer_controller(service_key, settings or ConsumerController.Settings())
        return cast(Behavior[ConsumerController.Command[A]], behavior)  # Pekko's narrow


Serialization.register(
    ConsumerController.SequencedMessage,
    f"delivery.{ConsumerController.SequencedMessage.__qualname__}",
)


_TRACE = 5  # Pekko's trace level, below DEBUG


@dataclass(frozen=True, slots=True)
class _Retry:
    """Pekko's ``Retry``: the retry timer's key and message."""


_RETRY: Final = _Retry()


@dataclass(frozen=True, slots=True)
class _ConsumerTerminated:
    consumer: ActorRef[Any]


type _InternalCommand = (
    ConsumerController.Command[Any] | ConsumerController.Confirmed | _Retry | _ConsumerTerminated
)


@dataclass(frozen=True, slots=True)
class _State:
    producer_controller: ActorRef[Any]
    producer_id: str
    consumer: ActorRef[ConsumerController.Delivery[Any]]
    received_seq_nr: SeqNr
    confirmed_seq_nr: SeqNr
    requested_seq_nr: SeqNr
    registering: ActorRef[Any] | None
    stopping: bool

    def is_next_expected(self, seq_msg: ConsumerController.SequencedMessage[Any]) -> bool:
        return seq_msg.seq_nr == self.received_seq_nr + 1

    def is_producer_changed(self, seq_msg: ConsumerController.SequencedMessage[Any]) -> bool:
        return seq_msg.producer_controller != self.producer_controller or self.received_seq_nr == 0

    def updated_registering(
        self, seq_msg: ConsumerController.SequencedMessage[Any]
    ) -> ActorRef[Any] | None:
        if self.registering is None or seq_msg.producer_controller == self.registering:
            return None
        return self.registering


def _identity(msg: _InternalCommand) -> _InternalCommand:
    return msg


def _dead_letters_ref(ctx: ActorContext[Any]) -> ActorRef[Any]:
    """Apache Pekko's ``system.deadLetters``, which ohra's ActorSystem has no ref for: what it is
    told becomes a dead letter. Compared by identity, so an actor makes one and keeps it."""
    ref: ActorRef[Any] = FunctionRef(
        f"{ctx.self.path}/deadLetters", lambda msg: ctx.system.dead_letter(msg, ref)
    )
    return ref


def _enforce_local_consumer(ref: ActorRef[Any]) -> None:
    if isinstance(ref, RemoteRef):
        raise ValueError(f"Consumer [{ref}] should be local.")


class _RetryTimer:
    """Pekko's RetryTimer: ``Retry`` at ``min_backoff``, the interval growing by half each time
    it fires with nothing received, up to ``max_backoff``. One per consumer controller.

    A mutable helper on purpose, as Pekko's RetryTimer is: one per controller, rebuilt when the
    controller restarts. The one exception to state-as-parameters."""

    __slots__ = ("_interval", "_max_backoff", "_timers", "min_backoff")

    def __init__(
        self, timers: TimerScheduler[_InternalCommand], min_backoff: float, max_backoff: float
    ) -> None:
        self._timers = timers
        self.min_backoff = min_backoff
        self._max_backoff = max_backoff
        self._interval = min_backoff

    @property
    def interval(self) -> float:
        return self._interval

    def start(self) -> None:
        self._interval = self.min_backoff
        self._timers.start_timer_with_fixed_delay(_RETRY, _RETRY, self._interval)

    def schedule_next(self) -> None:
        if self._interval == self._max_backoff:
            new_interval = self._max_backoff
        else:
            new_interval = min(self._max_backoff, self._interval * 1.5)
        if new_interval != self._interval:
            self._interval = new_interval
            self._timers.start_timer_with_fixed_delay(_RETRY, _RETRY, self._interval)

    def reset(self) -> None:
        if self._interval != self.min_backoff:
            self.start()


def _consumer_controller(
    service_key: ServiceKey[Any] | None, settings: ConsumerController.Settings
) -> Behavior[_InternalCommand]:
    def with_stash(stash_buffer: StashBuffer[_InternalCommand]) -> Behavior[_InternalCommand]:
        @Behaviors.setup
        def setup(ctx: ActorContext[_InternalCommand]) -> Behavior[_InternalCommand]:
            if service_key is not None:
                Receptionist(ctx.system).ref.tell(Register(service_key, ctx.self))
            # the producer controller until the first SequencedMessage
            dead_letters = _dead_letters_ref(ctx)

            def with_timers(
                timers: TimerScheduler[_InternalCommand],
            ) -> Behavior[_InternalCommand]:
                # wait for the `Start` message from the consumer, SequencedMessage will be stashed
                def wait_for_start(
                    registering: ActorRef[Any] | None, stopping: bool
                ) -> Behavior[_InternalCommand]:
                    @Behaviors.receive
                    def on_message(
                        ctx: ActorContext[_InternalCommand], msg: _InternalCommand
                    ) -> Behavior[_InternalCommand]:
                        match msg:
                            case ConsumerController.RegisterToProducerController(reg):
                                reg.tell(
                                    producer_controller.ProducerController.RegisterConsumer(
                                        ctx.self
                                    )
                                )
                                return wait_for_start(reg, stopping)
                            case ConsumerController.Start(deliver_to):
                                _enforce_local_consumer(deliver_to)
                                ctx.watch_with(deliver_to, _ConsumerTerminated(deliver_to))
                                retry_timer = _RetryTimer(
                                    timers,
                                    settings.resend_interval_min,
                                    settings.resend_interval_max,
                                )
                                active_behavior = _consumer_controller_impl(
                                    ctx, retry_timer, stash_buffer, settings, dead_letters
                                )(
                                    _State(
                                        dead_letters,
                                        "n/a",
                                        deliver_to,
                                        received_seq_nr=0,
                                        confirmed_seq_nr=0,
                                        requested_seq_nr=0,
                                        registering=registering,
                                        stopping=stopping,
                                    )
                                )
                                ctx.log.debug(
                                    "Received Start, unstash [%s] messages.", stash_buffer.size
                                )
                                return stash_buffer.unstash(active_behavior, 1, _identity)
                            case ConsumerController.SequencedMessage() as seq_msg:
                                if stash_buffer.is_full:
                                    ctx.log.debug(
                                        "Received SequencedMessage seqNr [%s], stashing before "
                                        "Start, discarding message because stash is full.",
                                        seq_msg.seq_nr,
                                    )
                                else:
                                    ctx.log.log(
                                        _TRACE,
                                        "Received SequencedMessage seqNr [%s], stashing before "
                                        "Start, stashed size [%s].",
                                        seq_msg.seq_nr,
                                        stash_buffer.size + 1,
                                    )
                                    stash_buffer.stash(seq_msg)
                                return Behaviors.same
                            case ConsumerController.DeliverThenStop():
                                if stash_buffer.is_empty:
                                    return Behaviors.stopped()
                                return wait_for_start(registering, stopping=True)
                            case _Retry():
                                if registering is not None:
                                    ctx.log.debug(
                                        "Retry sending RegisterConsumer to [%s].", registering
                                    )
                                    registering.tell(
                                        producer_controller.ProducerController.RegisterConsumer(
                                            ctx.self
                                        )
                                    )
                                return Behaviors.same
                            case _ConsumerTerminated(c):
                                ctx.log.debug("Consumer [%s] terminated.", c)
                                return Behaviors.stopped()
                            case ConsumerController.Confirmed():  # receiveMessagePartial
                                return Behaviors.unhandled

                    return on_message

                timers.start_timer_with_fixed_delay(_RETRY, _RETRY, settings.resend_interval_min)
                return wait_for_start(None, stopping=False)

            return Behaviors.with_timers(with_timers)

        return setup

    return Behaviors.with_stash(settings.flow_control_window, with_stash)


def _consumer_controller_impl(
    ctx: ActorContext[_InternalCommand],
    retry_timer: _RetryTimer,
    stash_buffer: StashBuffer[_InternalCommand],
    settings: ConsumerController.Settings,
    dead_letters: ActorRef[Any],
) -> Callable[[_State], Behavior[_InternalCommand]]:
    """Pekko's ``ConsumerControllerImpl`` class: its behaviors share the retry timer and the
    stash. Returns ``active``."""
    flow_control_window = settings.flow_control_window
    trace_enabled = ctx.log.isEnabledFor(_TRACE)
    resend_lost = not settings.only_flow_control
    register_consumer = producer_controller.ProducerController.RegisterConsumer
    log = ctx.log

    retry_timer.start()

    def with_post_stop(
        s: _State,
        on_message: Callable[
            [ActorContext[_InternalCommand], _InternalCommand], Behavior[_InternalCommand]
        ],
    ) -> Behavior[_InternalCommand]:
        def on_signal(
            _ctx: ActorContext[_InternalCommand], signal: Signal
        ) -> Behavior[_InternalCommand]:
            if signal is PostStop:
                return post_stop(s)
            return Behaviors.unhandled  # Pekko's partial receiveSignal

        return Behaviors.receive(on_message).receive_signal(on_signal)

    # Expecting a SequencedMessage from ProducerController, that will be delivered to the
    # consumer if the seqNr is right.
    def active(s: _State) -> Behavior[_InternalCommand]:
        def on_message(
            _ctx: ActorContext[_InternalCommand], msg: _InternalCommand
        ) -> Behavior[_InternalCommand]:
            match msg:
                case ConsumerController.SequencedMessage() as seq_msg:
                    seq_nr = seq_msg.seq_nr
                    expected_seq_nr = s.received_seq_nr + 1

                    retry_timer.reset()

                    if s.is_producer_changed(seq_msg):
                        if seq_msg.first and trace_enabled:
                            log.log(
                                _TRACE,
                                "Received first SequencedMessage seqNr [%s], delivering to "
                                "consumer.",
                                seq_nr,
                            )
                        return receive_changed_producer(s, seq_msg)
                    elif s.registering is not None:
                        log.debug(
                            "Received SequencedMessage seqNr [%s], discarding message because "
                            "registering to new ProducerController.",
                            seq_nr,
                        )
                        return stash_buffer.unstash(Behaviors.same, 1, _identity)
                    elif s.is_next_expected(seq_msg):
                        if trace_enabled:
                            log.log(
                                _TRACE,
                                "Received SequencedMessage seqNr [%s], delivering to consumer.",
                                seq_nr,
                            )
                        return deliver(replace(s, received_seq_nr=seq_nr), seq_msg)
                    elif seq_nr > expected_seq_nr:
                        log.debug(
                            "Received SequencedMessage seqNr [%s], but expected [%s], %s.",
                            seq_nr,
                            expected_seq_nr,
                            "requesting resend from expected seqNr"
                            if resend_lost
                            else "delivering to consumer anyway",
                        )
                        if resend_lost:
                            seq_msg.producer_controller.tell(
                                producer_controller.Resend(expected_seq_nr)
                            )
                            stash_buffer.clear()
                            retry_timer.start()
                            return resending(s)
                        return deliver(replace(s, received_seq_nr=seq_nr), seq_msg)
                    else:  # seq_nr < expected_seq_nr
                        log.debug(
                            "Received duplicate SequencedMessage seqNr [%s], expected [%s].",
                            seq_nr,
                            expected_seq_nr,
                        )
                        if seq_msg.first:
                            return stash_buffer.unstash(active(retry_request(s)), 1, _identity)
                        return stash_buffer.unstash(Behaviors.same, 1, _identity)
                case _Retry():
                    return receive_retry(s, lambda: active(retry_request(s)))
                case ConsumerController.Confirmed():
                    return receive_unexpected_confirmed()
                case ConsumerController.Start() as start:
                    return receive_start(s, start, active)
                case _ConsumerTerminated(c):
                    return receive_consumer_terminated(c)
                case ConsumerController.RegisterToProducerController() as reg:
                    return receive_register_to_producer_controller(s, reg, active)
                case ConsumerController.DeliverThenStop():
                    return receive_deliver_then_stop(s, active)

        return with_post_stop(s, on_message)

    def receive_changed_producer(
        s: _State, seq_msg: ConsumerController.SequencedMessage[Any]
    ) -> Behavior[_InternalCommand]:
        seq_nr = seq_msg.seq_nr

        if seq_msg.first or not resend_lost:
            log_changed_producer(s, seq_msg)

            new_requested_seq_nr = seq_msg.seq_nr - 1 + flow_control_window
            log.debug(
                "Sending Request with requestUpToSeqNr [%s] after first SequencedMessage.",
                new_requested_seq_nr,
            )
            seq_msg.producer_controller.tell(
                producer_controller.Request(0, new_requested_seq_nr, resend_lost, False)
            )

            return deliver(
                replace(
                    s,
                    producer_controller=seq_msg.producer_controller,
                    producer_id=seq_msg.producer_id,
                    received_seq_nr=seq_nr,
                    confirmed_seq_nr=0,
                    requested_seq_nr=new_requested_seq_nr,
                    registering=s.updated_registering(seq_msg),
                ),
                seq_msg,
            )
        elif s.received_seq_nr == 0:
            # needed for sharding
            log.debug(
                "Received SequencedMessage seqNr [%s], from new producer [%s] but it wasn't "
                "first. Resending.",
                seq_nr,
                seq_msg.producer_controller,
            )
            # request resend of all unconfirmed, and mark first
            seq_msg.producer_controller.tell(producer_controller.Resend(0))
            stash_buffer.clear()
            retry_timer.start()
            return resending(s)
        else:
            log.warning(
                "Received SequencedMessage seqNr [%s], discarding message because it was from "
                "unexpected producer [%s] when expecting [%s].",
                seq_nr,
                seq_msg.producer_controller,
                s.producer_controller,
            )
            return stash_buffer.unstash(Behaviors.same, 1, _identity)

    def log_changed_producer(s: _State, seq_msg: ConsumerController.SequencedMessage[Any]) -> None:
        if s.producer_controller == dead_letters:
            log.debug(
                "Associated with new ProducerController [%s], seqNr [%s].",
                seq_msg.producer_controller,
                seq_msg.seq_nr,
            )
        else:
            log.debug(
                "Changing ProducerController from [%s] to [%s], seqNr [%s].",
                s.producer_controller,
                seq_msg.producer_controller,
                seq_msg.seq_nr,
            )

    # It has detected a missing seqNr and requested a Resend. Expecting a SequencedMessage from
    # the ProducerController with the missing seqNr. Other SequencedMessage with different seqNr
    # will be discarded since they were in flight before the Resend request and will anyway be
    # sent again.
    def resending(s: _State) -> Behavior[_InternalCommand]:
        if not stash_buffer.is_empty:
            raise RuntimeError("StashBuffer should be cleared before resending.")

        def on_message(
            _ctx: ActorContext[_InternalCommand], msg: _InternalCommand
        ) -> Behavior[_InternalCommand]:
            match msg:
                case ConsumerController.SequencedMessage() as seq_msg:
                    seq_nr = seq_msg.seq_nr

                    if s.is_producer_changed(seq_msg):
                        if seq_msg.first and trace_enabled:
                            log.log(
                                _TRACE,
                                "Received first SequencedMessage seqNr [%s], delivering to "
                                "consumer.",
                                seq_nr,
                            )
                        return receive_changed_producer(s, seq_msg)
                    elif s.registering is not None:
                        log.debug(
                            "Received SequencedMessage seqNr [%s], discarding message because "
                            "registering to new ProducerController.",
                            seq_nr,
                        )
                        return Behaviors.same
                    elif s.is_next_expected(seq_msg):
                        log.debug("Received missing SequencedMessage seqNr [%s].", seq_nr)
                        return deliver(replace(s, received_seq_nr=seq_nr), seq_msg)
                    else:
                        log.debug(
                            "Received SequencedMessage seqNr [%s], discarding message because "
                            "waiting for [%s].",
                            seq_nr,
                            s.received_seq_nr + 1,
                        )
                        if seq_msg.first:
                            retry_request(s)
                        return Behaviors.same  # ignore until we receive the expected
                case _Retry():

                    def resend() -> Behavior[_InternalCommand]:
                        # in case the Resend message was lost
                        log.debug("Retry sending Resend [%s].", s.received_seq_nr + 1)
                        s.producer_controller.tell(
                            producer_controller.Resend(s.received_seq_nr + 1)
                        )
                        return Behaviors.same

                    return receive_retry(s, resend)
                case ConsumerController.Confirmed():
                    return receive_unexpected_confirmed()
                case ConsumerController.Start() as start:
                    return receive_start(s, start, resending)
                case _ConsumerTerminated(c):
                    return receive_consumer_terminated(c)
                case ConsumerController.RegisterToProducerController() as reg:
                    return receive_register_to_producer_controller(s, reg, active)
                case ConsumerController.DeliverThenStop():
                    return receive_deliver_then_stop(s, resending)

        return with_post_stop(s, on_message)

    def deliver(
        s: _State, seq_msg: ConsumerController.SequencedMessage[Any]
    ) -> Behavior[_InternalCommand]:
        s.consumer.tell(
            ConsumerController.Delivery(
                seq_msg.message, ctx.self, seq_msg.producer_id, seq_msg.seq_nr
            )
        )
        return waiting_for_confirmation(s, seq_msg)

    # The message has been delivered to the consumer and it is now waiting for Confirmed from
    # the consumer. New SequencedMessage from the ProducerController will be stashed.
    def waiting_for_confirmation(
        s: _State, seq_msg: ConsumerController.SequencedMessage[Any]
    ) -> Behavior[_InternalCommand]:
        def on_message(
            _ctx: ActorContext[_InternalCommand], msg: _InternalCommand
        ) -> Behavior[_InternalCommand]:
            match msg:
                case ConsumerController.Confirmed():
                    seq_nr = seq_msg.seq_nr
                    if trace_enabled:
                        log.log(
                            _TRACE,
                            "Received Confirmed seqNr [%s] from consumer, stashed size [%s].",
                            seq_nr,
                            stash_buffer.size,
                        )

                    if seq_msg.first:
                        # confirm the first message immediately to cancel resending of first
                        new_requested_seq_nr = seq_nr - 1 + flow_control_window
                        log.debug(
                            "Sending Request after first with confirmedSeqNr [%s], "
                            "requestUpToSeqNr [%s].",
                            seq_nr,
                            new_requested_seq_nr,
                        )
                        s.producer_controller.tell(
                            producer_controller.Request(
                                seq_nr, new_requested_seq_nr, resend_lost, False
                            )
                        )
                    elif s.requested_seq_nr - seq_nr == flow_control_window // 2:
                        new_requested_seq_nr = s.requested_seq_nr + flow_control_window // 2
                        log.debug(
                            "Sending Request with confirmedSeqNr [%s], requestUpToSeqNr [%s].",
                            seq_nr,
                            new_requested_seq_nr,
                        )
                        s.producer_controller.tell(
                            producer_controller.Request(
                                seq_nr, new_requested_seq_nr, resend_lost, False
                            )
                        )
                        retry_timer.start()  # reset interval since Request was just sent
                    else:
                        if seq_msg.ack:
                            if trace_enabled:
                                log.log(_TRACE, "Sending Ack seqNr [%s].", seq_nr)
                            s.producer_controller.tell(producer_controller.Ack(seq_nr))
                        new_requested_seq_nr = s.requested_seq_nr

                    if s.stopping and stash_buffer.is_empty:
                        log.debug(
                            "Stopped at seqNr [%s], after delivery of buffered messages.", seq_nr
                        )
                        to = s.producer_controller
                        # best effort to Ack latest confirmed when stopping
                        return Behaviors.stopped(lambda: to.tell(producer_controller.Ack(seq_nr)))
                    return stash_buffer.unstash(
                        active(
                            replace(
                                s, confirmed_seq_nr=seq_nr, requested_seq_nr=new_requested_seq_nr
                            )
                        ),
                        1,
                        _identity,
                    )
                case ConsumerController.SequencedMessage() as received:
                    expected_seq_nr = seq_msg.seq_nr + stash_buffer.size + 1
                    if (
                        received.seq_nr < expected_seq_nr
                        and received.producer_controller == seq_msg.producer_controller
                    ):
                        log.debug(
                            "Received duplicate SequencedMessage seqNr [%s].", received.seq_nr
                        )
                    elif stash_buffer.is_full:
                        # possible that the stash is full if ProducerController resends
                        # unconfirmed (duplicates) dropping them since they can be resent
                        log.debug(
                            "Received SequencedMessage seqNr [%s], discarding message because "
                            "stash is full.",
                            received.seq_nr,
                        )
                    else:
                        if trace_enabled:
                            log.log(
                                _TRACE,
                                "Received SequencedMessage seqNr [%s], stashing while waiting "
                                "for consumer to confirm [%s], stashed size [%s].",
                                received.seq_nr,
                                seq_msg.seq_nr,
                                stash_buffer.size + 1,
                            )
                        stash_buffer.stash(received)
                    return Behaviors.same
                case _Retry():
                    # no retries when waitingForConfirmation, will be performed from (idle) active
                    return Behaviors.same
                case ConsumerController.Start() as start:
                    start.deliver_to.tell(
                        ConsumerController.Delivery(
                            seq_msg.message, ctx.self, seq_msg.producer_id, seq_msg.seq_nr
                        )
                    )
                    return receive_start(
                        s, start, lambda new_state: waiting_for_confirmation(new_state, seq_msg)
                    )
                case _ConsumerTerminated(c):
                    return receive_consumer_terminated(c)
                case ConsumerController.RegisterToProducerController() as reg:
                    return receive_register_to_producer_controller(
                        s, reg, lambda new_state: waiting_for_confirmation(new_state, seq_msg)
                    )
                case ConsumerController.DeliverThenStop():
                    return receive_deliver_then_stop(
                        s, lambda new_state: waiting_for_confirmation(new_state, seq_msg)
                    )

        return with_post_stop(s, on_message)

    def receive_retry(
        s: _State, next_behavior: Callable[[], Behavior[_InternalCommand]]
    ) -> Behavior[_InternalCommand]:
        retry_timer.schedule_next()
        if retry_timer.interval != retry_timer.min_backoff:
            log.debug("Schedule next retry in [%s ms]", int(retry_timer.interval * 1000))
        if s.registering is None:
            return next_behavior()
        s.registering.tell(register_consumer(ctx.self))
        return Behaviors.same

    def receive_start(
        s: _State,
        start: ConsumerController.Start[Any],
        next_behavior: Callable[[_State], Behavior[_InternalCommand]],
    ) -> Behavior[_InternalCommand]:
        _enforce_local_consumer(start.deliver_to)
        if start.deliver_to == s.consumer:
            return next_behavior(s)
        # if consumer is restarted it may send Start again
        ctx.unwatch(s.consumer)
        ctx.watch_with(start.deliver_to, _ConsumerTerminated(start.deliver_to))
        return next_behavior(replace(s, consumer=start.deliver_to))

    def receive_register_to_producer_controller(
        s: _State,
        reg: ConsumerController.RegisterToProducerController[Any],
        next_behavior: Callable[[_State], Behavior[_InternalCommand]],
    ) -> Behavior[_InternalCommand]:
        if reg.producer_controller != s.producer_controller:
            log.debug(
                "Register to new ProducerController [%s], previous was [%s].",
                reg.producer_controller,
                s.producer_controller,
            )
            retry_timer.start()
            reg.producer_controller.tell(register_consumer(ctx.self))
            return next_behavior(replace(s, registering=reg.producer_controller))
        return Behaviors.same

    def receive_deliver_then_stop(
        s: _State, next_behavior: Callable[[_State], Behavior[_InternalCommand]]
    ) -> Behavior[_InternalCommand]:
        if stash_buffer.is_empty and s.received_seq_nr == s.confirmed_seq_nr:
            log.debug("Stopped at seqNr [%s], no buffered messages.", s.confirmed_seq_nr)
            return Behaviors.stopped()
        return next_behavior(replace(s, stopping=True))

    def receive_consumer_terminated(c: ActorRef[Any]) -> Behavior[_InternalCommand]:
        log.debug("Consumer [%s] terminated.", c)
        return Behaviors.stopped()

    def receive_unexpected_confirmed() -> Behavior[_InternalCommand]:
        log.warning("Received unexpected Confirmed from consumer.")
        return Behaviors.unhandled

    # in case the Request or the SequencedMessage triggering the Request is lost
    def retry_request(s: _State) -> _State:
        if s.producer_controller == dead_letters:
            return s
        new_requested_seq_nr = (
            s.requested_seq_nr if resend_lost else s.received_seq_nr + flow_control_window // 2
        )
        log.debug(
            "Retry sending Request with confirmedSeqNr [%s], requestUpToSeqNr [%s].",
            s.confirmed_seq_nr,
            new_requested_seq_nr,
        )
        s.producer_controller.tell(
            producer_controller.Request(
                s.confirmed_seq_nr, new_requested_seq_nr, resend_lost, True
            )
        )
        return replace(s, requested_seq_nr=new_requested_seq_nr)

    def post_stop(s: _State) -> Behavior[_InternalCommand]:
        # best effort to Ack latest confirmed when stopping
        s.producer_controller.tell(producer_controller.Ack(s.confirmed_seq_nr))
        return Behaviors.same

    return active
