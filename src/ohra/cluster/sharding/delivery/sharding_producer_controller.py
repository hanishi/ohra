"""Apache Pekko's ``ShardingProducerController`` (ShardingProducerController.scala) and its actor,
ShardingProducerControllerImpl.scala.

One producer sends messages to sharded entities, each a ``ShardingEnvelope`` naming the entity.
The controller spawns one child ``ProducerController`` per entity, named by the quoted entity
id (``<id>!n`` while the entity's previous child is still stopping), whose ``send`` wraps each
``SequencedMessage`` in a ``ShardingEnvelope`` to the region, so each entity is point-to-point
reliable delivery. Demand is per entity: ``RequestNext`` names the
entities with demand and how many messages are buffered for each of the others. A message to an
entity without demand is buffered, up to ``buffer_size`` in total; past that the controller
fails. An entity's producer controller that has been idle for ``cleanup_unused_after``, with
nothing unconfirmed or buffered, is stopped. With a durable queue, each message is stored before
it is sent, one store at a time, and the unconfirmed messages are loaded from the queue at start
and sent again first."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any, Final, cast

from ....behavior import Behavior, Behaviors, StashBuffer
from ....delivery import producer_controller as producer_controller_module
from ....delivery.consumer_controller import ConsumerController
from ....delivery.durable_producer_queue import DurableProducerQueue
from ....delivery.producer_controller import ProducerController
from ....patterns import DONE, Done
from ....ref import ActorRef
from ....result import Failure, Success, Try
from ..shard import ShardingEnvelope, _child_name  # pyright: ignore[reportPrivateUsage]

if TYPE_CHECKING:
    from ....cell import TimerScheduler
    from ....context import ActorContext

type _TotalSeqNr = int
type _OutSeqNr = int
type _OutKey = str


class ShardingProducerController:
    @dataclass(frozen=True, slots=True)
    class Start[A]:
        """Sent by the producer to start the flow; a new ``Start`` replaces the producer."""

        producer: ActorRef[ShardingProducerController.RequestNext[A]]

    @dataclass(frozen=True, slots=True)
    class MessageWithConfirmation[A]:
        """Sent to ``ask_next_to``: replied to with ``Done`` once the entity has confirmed the
        message, or with a durable queue once it is stored."""

        entity_id: str
        message: A
        reply_to: ActorRef[Done]

    @dataclass(frozen=True, slots=True)
    class RequestNext[A]:
        """Sent to the producer: it may send one ``ShardingEnvelope[A]`` to ``send_next_to``, or
        one ``MessageWithConfirmation`` to ``ask_next_to``. A message to an entity in
        ``entities_with_demand`` is sent at once; one to any other entity is buffered, and
        ``buffered_for_entities_without_demand`` counts them per entity."""

        send_next_to: ActorRef[ShardingEnvelope[A]]
        ask_next_to: ActorRef[ShardingProducerController.MessageWithConfirmation[A]]
        entities_with_demand: frozenset[str]
        buffered_for_entities_without_demand: Mapping[str, int]

    @dataclass(frozen=True, slots=True)
    class Settings:
        """Pekko's ``pekko.reliable-delivery.sharding.producer-controller``, in seconds: how
        many messages are buffered for entities without demand, how long a message sent to an
        entity may wait for its confirmation before the timeout is logged, after how long idle
        an entity's producer controller is stopped, and after how long idle its first
        unconfirmed message is sent again."""

        buffer_size: int = 1000
        internal_ask_timeout: float = 60.0
        cleanup_unused_after: float = 120.0
        resend_first_unconfirmed_idle_timeout: float = 10.0
        producer_controller_settings: ProducerController.Settings = field(
            default_factory=ProducerController.Settings
        )

    type Command[A] = ShardingProducerController.Start[A]

    @staticmethod
    def apply[A](
        producer_id: str,
        region: ActorRef[ShardingEnvelope[ConsumerController.SequencedMessage[A]]],
        durable_queue_behavior: Behavior[DurableProducerQueue.Command[A]] | None = None,
        settings: ShardingProducerController.Settings | None = None,
    ) -> Behavior[ShardingProducerController.Command[A]]:
        """The sharding producer controller; ``A`` comes from the annotation the behavior is
        assigned to. With ``durable_queue_behavior`` it spawns the durable queue as its child
        ``durable!``."""
        behavior = _sharding_producer_controller(
            producer_id,
            region,
            durable_queue_behavior,
            settings or ShardingProducerController.Settings(),
        )
        return cast(Behavior[ShardingProducerController.Command[A]], behavior)  # Pekko's narrow


_TRACE = 5  # Pekko's trace level, below DEBUG

# Unlike Apache Pekko's "durable": quoting never yields a "!", so no entity's child takes the name
_DURABLE_QUEUE_NAME: Final = "durable!"


def _free_child_name(ctx: ActorContext[Any], name: str) -> str:
    """``name``, or while a child that is stopping still holds it, ``name!n`` with the lowest
    free ``n``; quoting never yields a "!", so no other entity's child takes it."""
    free, n = name, 0
    while ctx.child(free) is not None:
        n += 1
        free = f"{name}!{n}"
    return free


_enforce_local_producer = producer_controller_module._enforce_local_producer  # pyright: ignore[reportPrivateUsage]
_now_millis = producer_controller_module._now_millis  # pyright: ignore[reportPrivateUsage]
# Pekko's ProducerController overload with a custom send
_producer_controller_with_send = ProducerController._apply  # pyright: ignore[reportPrivateUsage]


@dataclass(frozen=True, slots=True)
class _Ack:
    out_key: _OutKey
    confirmed_seq_nr: _OutSeqNr


@dataclass(frozen=True, slots=True)
class _AskTimeout:
    out_key: _OutKey
    out_seq_nr: _OutSeqNr


@dataclass(frozen=True, slots=True)
class _WrappedRequestNext:
    next: ProducerController.RequestNext[Any]


@dataclass(frozen=True, slots=True)
class _Msg:
    envelope: ShardingEnvelope[Any]
    already_stored: _TotalSeqNr

    @property
    def is_already_stored(self) -> bool:
        return self.already_stored > 0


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


@dataclass(frozen=True, slots=True)
class _ResendFirstUnconfirmed:
    pass


_RESEND_FIRST_UNCONFIRMED: Final = _ResendFirstUnconfirmed()


@dataclass(frozen=True, slots=True)
class _CleanupUnused:
    pass


_CLEANUP_UNUSED: Final = _CleanupUnused()


type _InternalCommand = (
    ShardingProducerController.Command[Any]
    | ShardingProducerController.MessageWithConfirmation[Any]
    | _Ack
    | _AskTimeout
    | _WrappedRequestNext
    | _Msg
    | _LoadStateReply
    | _LoadStateFailed
    | _StoreMessageSentFailed
    | _StoreMessageSentCompleted
    | _DurableQueueTerminated
    | _ResendFirstUnconfirmed
    | _CleanupUnused
)


@dataclass(frozen=True, slots=True)
class _Buffered:
    total_seq_nr: _TotalSeqNr
    msg: Any
    reply_to: ActorRef[Done] | None


@dataclass(frozen=True, slots=True)
class _Unconfirmed:
    total_seq_nr: _TotalSeqNr
    out_seq_nr: _OutSeqNr
    reply_to: ActorRef[Done] | None


@dataclass(frozen=True, slots=True)
class _OutState:
    entity_id: str
    producer_controller: ActorRef[ProducerController.Command[Any]]
    next_to: ProducerController.RequestNext[Any] | None
    buffered: tuple[_Buffered, ...]
    seq_nr: _OutSeqNr
    unconfirmed: tuple[_Unconfirmed, ...]
    used_time: float  # Pekko's usedNanoTime, on the scheduler's clock in seconds

    def __post_init__(self) -> None:
        if self.next_to is not None and self.buffered:
            raise RuntimeError("nextTo and buffered shouldn't both be nonEmpty.")


@dataclass(frozen=True, slots=True)
class _State:
    current_seq_nr: _TotalSeqNr
    producer: ActorRef[ShardingProducerController.RequestNext[Any]]
    out: Mapping[_OutKey, _OutState]
    # replyAfterStore is used when durableQueue is enabled, otherwise they are tracked in OutState
    reply_after_store: Mapping[_TotalSeqNr, ActorRef[Done]]
    # Unlike Apache Pekko, which stores each message as it comes: the messages to store in seqNr
    # order, the first being stored. Pekko's stores run side by side, so one that times out and
    # is retried completes after a later one, whose message is then sent first, and the queue,
    # which takes only its current or previous seqNr, never acknowledges the retry.
    storing: tuple[DurableProducerQueue.MessageSent[Any], ...] = ()

    @property
    def buffer_size(self) -> int:
        return sum(len(out_state.buffered) for out_state in self.out.values())


def _sharding_producer_controller(
    producer_id: str,
    region: ActorRef[ShardingEnvelope[ConsumerController.SequencedMessage[Any]]],
    durable_queue_behavior: Behavior[DurableProducerQueue.Command[Any]] | None,
    settings: ShardingProducerController.Settings,
) -> Behavior[_InternalCommand]:
    """Pekko's ``ShardingProducerControllerImpl.apply``."""

    def with_stash(stash_buffer: StashBuffer[_InternalCommand]) -> Behavior[_InternalCommand]:
        @Behaviors.setup
        def setup(ctx: ActorContext[_InternalCommand]) -> Behavior[_InternalCommand]:
            durable_queue = _ask_load_state_spawning(ctx, durable_queue_behavior, settings)

            return _waiting_for_start(
                producer_id,
                ctx,
                stash_buffer,
                region,
                durable_queue,
                None,
                _create_initial_state(durable_queue is not None),
                settings,
            )

        return setup

    return Behaviors.with_stash(settings.buffer_size, with_stash)


def _create_initial_state(has_durable_queue: bool) -> DurableProducerQueue.State[Any] | None:
    return None if has_durable_queue else DurableProducerQueue.State.empty()


def _waiting_for_start(
    producer_id: str,
    ctx: ActorContext[_InternalCommand],
    stash_buffer: StashBuffer[_InternalCommand],
    region: ActorRef[ShardingEnvelope[ConsumerController.SequencedMessage[Any]]],
    durable_queue: ActorRef[DurableProducerQueue.Command[Any]] | None,
    producer: ActorRef[ShardingProducerController.RequestNext[Any]] | None,
    initial_state: DurableProducerQueue.State[Any] | None,
    settings: ShardingProducerController.Settings,
) -> Behavior[_InternalCommand]:
    def become_active(
        p: ActorRef[ShardingProducerController.RequestNext[Any]],
        s: DurableProducerQueue.State[Any],
    ) -> Behavior[_InternalCommand]:
        def with_timers(timers: TimerScheduler[_InternalCommand]) -> Behavior[_InternalCommand]:
            timers.start_timer_with_fixed_delay(
                _CLEANUP_UNUSED, _CLEANUP_UNUSED, settings.cleanup_unused_after / 2
            )
            timers.start_timer_with_fixed_delay(
                _RESEND_FIRST_UNCONFIRMED,
                _RESEND_FIRST_UNCONFIRMED,
                settings.resend_first_unconfirmed_idle_timeout / 2,
            )

            # resend unconfirmed before other stashed messages
            def with_new_stash(
                new_stash_buffer: StashBuffer[_InternalCommand],
            ) -> Behavior[_InternalCommand]:
                for m in s.unconfirmed:
                    new_stash_buffer.stash(
                        _Msg(
                            ShardingEnvelope(m.confirmation_qualifier, m.message),
                            already_stored=m.seq_nr,
                        )
                    )
                # append other stashed messages after the unconfirmed
                stash_buffer.foreach(new_stash_buffer.stash)

                def adapt_msg(msg: ShardingEnvelope[Any]) -> _InternalCommand:
                    return _Msg(msg, already_stored=0)

                msg_adapter: ActorRef[ShardingEnvelope[Any]] = ctx.message_adapter(adapt_msg)
                if not s.unconfirmed:
                    p.tell(
                        ShardingProducerController.RequestNext(
                            msg_adapter, ctx.self, frozenset(), {}
                        )
                    )
                active = _sharding_producer_controller_impl(
                    ctx, producer_id, msg_adapter, region, durable_queue, settings
                )
                return new_stash_buffer.unstash_all(active(_State(s.current_seq_nr, p, {}, {})))

            # Unlike Apache Pekko's buffer_size, which every start overflows when more messages
            # than that were unconfirmed
            return Behaviors.with_stash(settings.buffer_size + len(s.unconfirmed), with_new_stash)

        return Behaviors.with_timers(with_timers)

    @Behaviors.receive_message
    def on_message(msg: _InternalCommand) -> Behavior[_InternalCommand]:
        match msg:
            case ShardingProducerController.Start(start_producer):
                _enforce_local_producer(start_producer)
                if initial_state is not None:
                    return become_active(start_producer, initial_state)
                # waiting for LoadStateReply
                return _waiting_for_start(
                    producer_id,
                    ctx,
                    stash_buffer,
                    region,
                    durable_queue,
                    start_producer,
                    initial_state,
                    settings,
                )
            case _LoadStateReply(state):
                if producer is not None:
                    return become_active(producer, state)
                # waiting for Start
                return _waiting_for_start(
                    producer_id,
                    ctx,
                    stash_buffer,
                    region,
                    durable_queue,
                    producer,
                    state,
                    settings,
                )
            case _LoadStateFailed(attempt):
                retry_attempts = settings.producer_controller_settings.durable_queue_retry_attempts
                if attempt >= retry_attempts:
                    error_message = f"LoadState failed after [{attempt}] attempts, giving up."
                    ctx.log.error(error_message)
                    raise TimeoutError(error_message)
                ctx.log.warning(
                    "LoadState failed, attempt [%s] of [%s], retrying.", attempt, retry_attempts
                )
                # retry
                _ask_load_state(ctx, durable_queue, settings, attempt + 1)
                return Behaviors.same
            case _DurableQueueTerminated():
                raise RuntimeError("DurableQueue was unexpectedly terminated.")
            case other:
                _check_stash_full(stash_buffer)
                stash_buffer.stash(other)
                return Behaviors.same

    return on_message


def _check_stash_full(stash_buffer: StashBuffer[_InternalCommand]) -> None:
    if stash_buffer.is_full:
        raise ValueError(f"Buffer is full, size [{stash_buffer.size}].")


def _ask_load_state_spawning(
    ctx: ActorContext[_InternalCommand],
    durable_queue_behavior: Behavior[DurableProducerQueue.Command[Any]] | None,
    settings: ShardingProducerController.Settings,
) -> ActorRef[DurableProducerQueue.Command[Any]] | None:
    """Pekko's first ``askLoadState``: spawn and watch the durable queue, then ask it."""
    if durable_queue_behavior is None:
        return None
    ref = ctx.spawn(durable_queue_behavior, _DURABLE_QUEUE_NAME)
    ctx.watch_with(ref, _DURABLE_QUEUE_TERMINATED)
    _ask_load_state(ctx, ref, settings, attempt=1)
    return ref


def _ask_load_state(
    ctx: ActorContext[_InternalCommand],
    durable_queue: ActorRef[DurableProducerQueue.Command[Any]] | None,
    settings: ShardingProducerController.Settings,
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
        settings.producer_controller_settings.durable_queue_request_timeout,
    )


def _sharding_producer_controller_impl(
    ctx: ActorContext[_InternalCommand],
    producer_id: str,
    msg_adapter: ActorRef[ShardingEnvelope[Any]],
    region: ActorRef[ShardingEnvelope[ConsumerController.SequencedMessage[Any]]],
    durable_queue: ActorRef[DurableProducerQueue.Command[Any]] | None,
    settings: ShardingProducerController.Settings,
) -> Callable[[_State], Behavior[_InternalCommand]]:
    """Pekko's ``ShardingProducerControllerImpl`` class. Returns ``active``."""
    producer_controller_settings = settings.producer_controller_settings
    durable_queue_ask_timeout = producer_controller_settings.durable_queue_request_timeout
    entity_ask_timeout = settings.internal_ask_timeout
    trace_enabled = ctx.log.isEnabledFor(_TRACE)
    log = ctx.log

    def adapt_request_next(next: ProducerController.RequestNext[Any]) -> _InternalCommand:
        return _WrappedRequestNext(next)

    request_next_adapter = ctx.message_adapter(adapt_request_next)

    def now() -> float:
        # Pekko's System.nanoTime()
        return ctx.system.scheduler.current_time

    def idle_duration_millis(now: float, out_state: _OutState) -> int:
        return round((now - out_state.used_time) * 1000)

    def active(s: _State) -> Behavior[_InternalCommand]:
        # Pekko's onMessage, given the state to update rather than only its newReplyAfterStore,
        # as the stores change too
        def on_message(
            entity_id: str,
            msg: Any,
            reply_to: ActorRef[Done] | None,
            total_seq_nr: _TotalSeqNr,
            state: _State,
            loaded: bool = False,
        ) -> Behavior[_InternalCommand]:
            # Unlike Apache Pekko, whose buffer limit also fails the messages loaded from the
            # durable queue, so a restart with more unconfirmed than buffer_size fails every time
            def check_buffer_full() -> None:
                if not loaded and state.buffer_size >= settings.buffer_size:
                    raise ValueError(f"Buffer is full, size [{settings.buffer_size}].")

            out_key = f"{producer_id}-{entity_id}"
            out = state.out.get(out_key)
            if out is not None and out.next_to is not None:
                # there is demand, send immediately
                send(msg, out_key, out.seq_nr, out.next_to)
                new_unconfirmed = (
                    *out.unconfirmed,
                    _Unconfirmed(total_seq_nr, out.seq_nr, reply_to),
                )
                new_state = replace(
                    state,
                    out={
                        **state.out,
                        out_key: replace(
                            out,
                            seq_nr=out.seq_nr + 1,
                            next_to=None,
                            unconfirmed=new_unconfirmed,
                            used_time=now(),
                        ),
                    },
                )
            elif out is not None:
                # no demand, buffer
                check_buffer_full()
                log.debug(
                    "Buffering message to entityId [%s], buffer size for entity [%s]",
                    entity_id,
                    len(out.buffered) + 1,
                )
                new_buffered = (*out.buffered, _Buffered(total_seq_nr, msg, reply_to))
                new_s = replace(
                    state, out={**state.out, out_key: replace(out, buffered=new_buffered)}
                )
                # send an updated RequestNext to indicate buffer usage
                state.producer.tell(create_request_next(new_s))
                new_state = new_s
            else:
                # Unlike Apache Pekko, which buffers a new entity's first message without the check
                check_buffer_full()
                log.debug("Creating ProducerController for entity [%s]", entity_id)

                def send_to_region(seq_msg: ConsumerController.SequencedMessage[Any]) -> None:
                    region.tell(ShardingEnvelope(entity_id, seq_msg))

                behavior: Behavior[ProducerController.Command[Any]] = (
                    _producer_controller_with_send(
                        out_key, None, producer_controller_settings, send_to_region
                    )
                )
                # Unlike Apache Pekko, whose spawn fails while the entity's previous child, cleaned
                # up just before, is still stopping: that child keeps its name until it has stopped
                p = ctx.spawn(behavior, _free_child_name(ctx, _child_name(entity_id)))
                p.tell(ProducerController.Start(request_next_adapter))
                new_state = replace(
                    state,
                    out={
                        **state.out,
                        out_key: _OutState(
                            entity_id,
                            p,
                            None,
                            (_Buffered(total_seq_nr, msg, reply_to),),
                            1,
                            (),
                            now(),
                        ),
                    },
                )

            return active(new_state)

        def on_ack(out_state: _OutState, confirmed_seq_nr: _OutSeqNr) -> tuple[_Unconfirmed, ...]:
            confirmed = [u for u in out_state.unconfirmed if u.out_seq_nr <= confirmed_seq_nr]
            new_unconfirmed = tuple(
                u for u in out_state.unconfirmed if u.out_seq_nr > confirmed_seq_nr
            )

            if confirmed:
                for u in confirmed:
                    if u.reply_to is not None:
                        u.reply_to.tell(DONE)

                if durable_queue is not None:
                    # Storing the confirmedSeqNr can be "write behind", at-least-once delivery
                    durable_queue.tell(
                        DurableProducerQueue.StoreMessageConfirmed(
                            confirmed[-1].total_seq_nr, out_state.entity_id, _now_millis()
                        )
                    )

            return new_unconfirmed

        def receive_store_message_sent_completed(
            seq_nr: _TotalSeqNr, msg: Any, entity_id: str
        ) -> Behavior[_InternalCommand]:
            reply_to = s.reply_after_store.get(seq_nr)
            if reply_to is not None:
                log.info("Confirmation reply to [%s] after storage", seq_nr)
                reply_to.tell(DONE)
            new_reply_after_store = {k: v for k, v in s.reply_after_store.items() if k != seq_nr}
            # the next store, once this one has completed
            new_storing = s.storing[1:]
            if new_storing:
                store_message_sent(new_storing[0], attempt=1)

            return on_message(
                entity_id,
                msg,
                None,
                seq_nr,
                replace(s, reply_after_store=new_reply_after_store, storing=new_storing),
            )

        def receive_ack(ack: _Ack) -> Behavior[_InternalCommand]:
            out_state = s.out.get(ack.out_key)
            if out_state is None:
                # obsolete Ack, ConsumerController already deregistered
                return Behaviors.unhandled
            if trace_enabled:
                log.log(
                    _TRACE,
                    "Received Ack, confirmed [%s], current [%s].",
                    ack.confirmed_seq_nr,
                    s.current_seq_nr,
                )
            new_unconfirmed = on_ack(out_state, ack.confirmed_seq_nr)
            new_used_time = (
                now()
                if len(new_unconfirmed) != len(out_state.unconfirmed)
                else out_state.used_time
            )
            return active(
                replace(
                    s,
                    out={
                        **s.out,
                        ack.out_key: replace(
                            out_state, unconfirmed=new_unconfirmed, used_time=new_used_time
                        ),
                    },
                )
            )

        def receive_wrapped_request_next(w: _WrappedRequestNext) -> Behavior[_InternalCommand]:
            next = w.next
            out_key = next.producer_id
            out = s.out.get(out_key)
            # Unlike Apache Pekko, a RequestNext from a child that was cleaned up is unknown too,
            # even when the entity has a new child under the same producerId: Pekko credits it to
            # the new child and asks the stopped one for the message
            if out is None or next.ask_next_to != out.producer_controller:
                # if ProducerController was stopped and there was a RequestNext in flight, but
                # will not happen in practise
                log.warning("Received RequestNext for unknown [%s]", out_key)
                return Behaviors.same

            if out.next_to is not None:
                raise RuntimeError(f"Received RequestNext but already has demand for [{out_key}]")

            confirmed_seq_nr = next.confirmed_seq_nr
            if trace_enabled:
                log.log(
                    _TRACE,
                    "Received RequestNext from [%s], confirmed seqNr [%s]",
                    out.entity_id,
                    confirmed_seq_nr,
                )
            new_unconfirmed = on_ack(out, confirmed_seq_nr)

            if out.buffered:
                buf = out.buffered[0]
                send(buf.msg, out_key, out.seq_nr, next)
                new_unconfirmed2 = (
                    *new_unconfirmed,
                    _Unconfirmed(buf.total_seq_nr, out.seq_nr, buf.reply_to),
                )
                new_producers = {
                    **s.out,
                    out_key: replace(
                        out,
                        seq_nr=out.seq_nr + 1,
                        next_to=None,
                        unconfirmed=new_unconfirmed2,
                        buffered=out.buffered[1:],
                        used_time=now(),
                    ),
                }
                return active(replace(s, out=new_producers))

            new_producers = {
                **s.out,
                out_key: replace(out, next_to=next, unconfirmed=new_unconfirmed, used_time=now()),
            }
            new_state = replace(s, out=new_producers)
            # send an updated RequestNext
            s.producer.tell(create_request_next(new_state))
            return active(new_state)

        def receive_start(
            start: ShardingProducerController.Start[Any],
        ) -> Behavior[_InternalCommand]:
            _enforce_local_producer(start.producer)
            log.debug(
                "Register new Producer [%s], currentSeqNr [%s].", start.producer, s.current_seq_nr
            )
            start.producer.tell(create_request_next(s))
            return active(replace(s, producer=start.producer))

        def receive_resend_first_unconfirmed() -> Behavior[_InternalCommand]:
            t = now()
            timeout_millis = round(settings.resend_first_unconfirmed_idle_timeout * 1000)
            ask_timeout_millis = round(entity_ask_timeout * 1000)
            new_out = dict(s.out)
            for out_key, out_state in s.out.items():
                idle_millis = idle_duration_millis(t, out_state)
                if out_state.unconfirmed and idle_millis >= timeout_millis:
                    log.debug(
                        "Resend first unconfirmed for [%s], because it was idle for [%s ms]",
                        out_key,
                        idle_millis,
                    )
                    # Pekko's unsafeUpcast to the producer controller's internal command
                    cast(ActorRef[Any], out_state.producer_controller).tell(
                        producer_controller_module.ResendFirstUnconfirmed()
                    )
                    # Unlike Apache Pekko: a confirmation whose ask timed out reaches this
                    # controller only with the child's next RequestNext, which a child with demand
                    # never sends, so the Done and the stored confirmation would wait for the next
                    # message to the entity. Once idle that long, every ask has timed out, and a
                    # Start makes the child send its RequestNext again, with the confirmed seqNr.
                    if out_state.next_to is not None and idle_millis >= ask_timeout_millis:
                        out_state.producer_controller.tell(
                            ProducerController.Start(request_next_adapter)
                        )
                        new_out[out_key] = replace(out_state, next_to=None)
            if new_out == s.out:
                return Behaviors.same
            return active(replace(s, out=new_out))

        def receive_cleanup_unused() -> Behavior[_InternalCommand]:
            t = now()
            timeout_millis = round(settings.cleanup_unused_after * 1000)
            remove_out_keys: list[_OutKey] = []
            for out_key, out_state in s.out.items():
                idle_millis = idle_duration_millis(t, out_state)
                if (
                    not out_state.unconfirmed
                    and not out_state.buffered
                    and idle_millis >= timeout_millis
                ):
                    log.debug(
                        "Cleanup unused [%s], because it was idle for [%s ms]",
                        out_key,
                        idle_millis,
                    )
                    ctx.stop(out_state.producer_controller)
                    remove_out_keys.append(out_key)
            if not remove_out_keys:
                return Behaviors.same
            return active(
                replace(s, out={k: v for k, v in s.out.items() if k not in remove_out_keys})
            )

        def store(
            message_sent: DurableProducerQueue.MessageSent[Any],
        ) -> tuple[DurableProducerQueue.MessageSent[Any], ...]:
            """Pekko's storeMessageSent, unless a store is in progress: then it waits its turn."""
            if not s.storing:
                store_message_sent(message_sent, attempt=1)
            return (*s.storing, message_sent)

        @Behaviors.receive_message
        def receive(msg: _InternalCommand) -> Behavior[_InternalCommand]:
            match msg:
                case _Msg(envelope, already_stored):
                    if durable_queue is None:
                        # currentSeqNr is only updated when durableQueue is enabled
                        return on_message(
                            envelope.entity_id, envelope.message, None, s.current_seq_nr, s
                        )
                    if msg.is_already_stored:
                        # loaded from durable queue, currentSeqNr has already b
                        return on_message(
                            envelope.entity_id, envelope.message, None, already_stored, s, True
                        )
                    return active(
                        replace(
                            s,
                            current_seq_nr=s.current_seq_nr + 1,
                            storing=store(
                                DurableProducerQueue.MessageSent(
                                    s.current_seq_nr,
                                    envelope.message,
                                    False,
                                    envelope.entity_id,
                                    _now_millis(),
                                )
                            ),
                        )
                    )
                case ShardingProducerController.MessageWithConfirmation(
                    entity_id, message, reply_to
                ):
                    if durable_queue is None:
                        return on_message(entity_id, message, reply_to, s.current_seq_nr, s)
                    new_reply_after_store = {**s.reply_after_store, s.current_seq_nr: reply_to}
                    return active(
                        replace(
                            s,
                            current_seq_nr=s.current_seq_nr + 1,
                            reply_after_store=new_reply_after_store,
                            storing=store(
                                DurableProducerQueue.MessageSent(
                                    s.current_seq_nr, message, True, entity_id, _now_millis()
                                )
                            ),
                        )
                    )
                case _StoreMessageSentCompleted(sent):
                    return receive_store_message_sent_completed(
                        sent.seq_nr, sent.message, sent.confirmation_qualifier
                    )
                case _StoreMessageSentFailed() as f:
                    return receive_store_message_sent_failed(f)
                case _Ack() as ack:
                    return receive_ack(ack)
                case _WrappedRequestNext() as w:
                    return receive_wrapped_request_next(w)
                case _ResendFirstUnconfirmed():
                    return receive_resend_first_unconfirmed()
                case _CleanupUnused():
                    return receive_cleanup_unused()
                case ShardingProducerController.Start() as start:
                    return receive_start(start)
                case _AskTimeout(out_key, out_seq_nr):
                    log.debug(
                        "Message seqNr [%s] sent to entity [%s] timed out. "
                        "It will be be redelivered.",
                        out_seq_nr,
                        out_key,
                    )
                    return Behaviors.same
                case _DurableQueueTerminated():
                    raise RuntimeError("DurableQueue was unexpectedly terminated.")
                case _:
                    raise RuntimeError(f"Unexpected message: {msg}")

        return receive

    def receive_store_message_sent_failed(
        f: _StoreMessageSentFailed,
    ) -> Behavior[_InternalCommand]:
        if f.attempt >= producer_controller_settings.durable_queue_retry_attempts:
            error_message = (
                f"StoreMessageSentFailed seqNr [{f.message_sent.seq_nr}] failed after "
                f"[{f.attempt}] attempts, giving up."
            )
            log.error(error_message)
            raise TimeoutError(error_message)
        log.info(
            "StoreMessageSent seqNr [%s] failed, attempt [%s], retrying.",
            f.message_sent.seq_nr,
            f.attempt,
        )
        # retry
        store_message_sent(f.message_sent, attempt=f.attempt + 1)
        return Behaviors.same

    def create_request_next(s: _State) -> ShardingProducerController.RequestNext[Any]:
        entities_with_demand = frozenset(
            out.entity_id for out in s.out.values() if out.next_to is not None
        )
        buffered_for_entities_without_demand = {
            out.entity_id: len(out.buffered) for out in s.out.values() if out.next_to is None
        }
        return ShardingProducerController.RequestNext(
            msg_adapter, ctx.self, entities_with_demand, buffered_for_entities_without_demand
        )

    def send(
        msg: Any,
        out_key: _OutKey,
        out_seq_nr: _OutSeqNr,
        next_to: ProducerController.RequestNext[Any],
    ) -> None:
        if trace_enabled:
            log.log(
                _TRACE,
                "Sending [%s] to [%s] with outSeqNr [%s].",
                f"{type(msg).__module__}.{type(msg).__qualname__}",
                out_key,
                out_seq_nr,
            )

        def adapt(result: Try[_OutSeqNr]) -> _InternalCommand:
            match result:
                case Success(seq_nr):
                    if seq_nr != out_seq_nr:
                        log.error("Inconsistent Ack seqNr [%s] != [%s]", seq_nr, out_seq_nr)
                    return _Ack(out_key, seq_nr)
                case Failure():
                    return _AskTimeout(out_key, out_seq_nr)

        ctx.ask(
            next_to.ask_next_to,
            lambda ask_reply_to: ProducerController.MessageWithConfirmation(msg, ask_reply_to),
            adapt,
            entity_ask_timeout,
        )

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
            durable_queue_ask_timeout,
        )

    return active
