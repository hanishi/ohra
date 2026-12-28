"""Apache Pekko's ``WorkPullingProducerController`` (WorkPullingProducerController.scala) and its
actor, WorkPullingProducerControllerImpl.scala.

One producer hands jobs to a changing pool of workers. Each worker's ``ConsumerController``
registers with the receptionist under ``worker_service_key``; the work-pulling controller
subscribes to the key and spawns one child ``ProducerController`` per worker, so each worker is
point-to-point reliable delivery. It sends the producer ``RequestNext`` when a worker has demand,
and a job goes to one of the workers that have asked for one, picked at random. When a worker
deregisters, its unconfirmed jobs go to the others. Jobs that no worker can take are stashed, up
to ``buffer_size``; past that the controller fails. With a durable queue, the worker is picked
before the job is stored, as the stored job names the worker it is sent to, and the unconfirmed
jobs are loaded from the queue at start and sent again, with room in the stash for them on top of
``buffer_size``."""

from __future__ import annotations

import random
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any, Final, cast

from ..behavior import Behavior, Behaviors, StashBuffer
from ..patterns import DONE, Done
from ..receptionist import Listing, Receptionist, ServiceKey, Subscribe
from ..ref import ActorRef
from ..result import Failure, Success, Try
from . import producer_controller as producer_controller_module
from .consumer_controller import ConsumerController
from .durable_producer_queue import DurableProducerQueue
from .producer_controller import ProducerController

if TYPE_CHECKING:
    from ..context import ActorContext

type _TotalSeqNr = int
type _OutSeqNr = int
type _OutKey = str


class WorkPullingProducerController:
    @dataclass(frozen=True, slots=True)
    class Start[A]:
        """Sent by the producer to start the flow; a new ``Start`` replaces the producer."""

        producer: ActorRef[WorkPullingProducerController.RequestNext[A]]

    @dataclass(frozen=True, slots=True)
    class RequestNext[A]:
        """Sent to the producer: it may send one ``A`` to ``send_next_to``, or one
        ``MessageWithConfirmation`` to ``ask_next_to``."""

        send_next_to: ActorRef[A]
        ask_next_to: ActorRef[WorkPullingProducerController.MessageWithConfirmation[A]]

    @dataclass(frozen=True, slots=True)
    class MessageWithConfirmation[A]:
        """Replied to with ``Done`` once a worker has confirmed the message, or with a durable
        queue once it is stored."""

        message: A
        reply_to: ActorRef[Done]

    @dataclass(frozen=True, slots=True)
    class GetWorkerStats:
        reply_to: ActorRef[WorkPullingProducerController.WorkerStats]

    @dataclass(frozen=True, slots=True)
    class WorkerStats:
        number_of_workers: int

    @dataclass(frozen=True, slots=True)
    class Settings:
        """Pekko's ``pekko.reliable-delivery.work-pulling.producer-controller``, in seconds:
        how many messages are buffered when no worker has demand, and how long a message sent
        to a worker may wait for its confirmation before the timeout is logged."""

        buffer_size: int = 1000
        internal_ask_timeout: float = 60.0
        producer_controller_settings: ProducerController.Settings = field(
            default_factory=ProducerController.Settings
        )

    type Command[A] = (
        WorkPullingProducerController.Start[A] | WorkPullingProducerController.GetWorkerStats
    )

    @staticmethod
    def apply[A](
        producer_id: str,
        worker_service_key: ServiceKey[ConsumerController.Command[A]],
        durable_queue_behavior: Behavior[DurableProducerQueue.Command[A]] | None = None,
        settings: WorkPullingProducerController.Settings | None = None,
    ) -> Behavior[WorkPullingProducerController.Command[A]]:
        """The work-pulling producer controller; ``A`` comes from the annotation the behavior is
        assigned to. With ``durable_queue_behavior`` it spawns the durable queue as its child
        ``durable``."""
        behavior = _work_pulling_producer_controller(
            producer_id,
            worker_service_key,
            durable_queue_behavior,
            settings or WorkPullingProducerController.Settings(),
        )
        return cast(Behavior[WorkPullingProducerController.Command[A]], behavior)  # Pekko's narrow


_TRACE = 5  # Pekko's trace level, below DEBUG

_enforce_local_producer = producer_controller_module._enforce_local_producer  # pyright: ignore[reportPrivateUsage]
_now_millis = producer_controller_module._now_millis  # pyright: ignore[reportPrivateUsage]


@dataclass(frozen=True, slots=True)
class _WorkerRequestNext:
    next: ProducerController.RequestNext[Any]


@dataclass(frozen=True, slots=True)
class _Ack:
    out_key: _OutKey
    confirmed_seq_nr: _OutSeqNr


@dataclass(frozen=True, slots=True)
class _AskTimeout:
    out_key: _OutKey
    out_seq_nr: _OutSeqNr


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
class _CurrentWorkers:
    """Registration of workers via the receptionist."""

    workers: frozenset[ActorRef[Any]]


@dataclass(frozen=True, slots=True)
class _Msg:
    msg: Any
    was_stashed: bool
    reply_to: ActorRef[Done] | None


@dataclass(frozen=True, slots=True)
class _ResendDurableMsg:
    msg: Any
    old_confirmation_qualifier: str
    old_seq_nr: _TotalSeqNr


type _InternalCommand = (
    WorkPullingProducerController.Command[Any]
    | WorkPullingProducerController.MessageWithConfirmation[Any]
    | _WorkerRequestNext
    | _Ack
    | _AskTimeout
    | _LoadStateReply
    | _LoadStateFailed
    | _StoreMessageSentFailed
    | _StoreMessageSentCompleted
    | _DurableQueueTerminated
    | _CurrentWorkers
    | _Msg
    | _ResendDurableMsg
)


@dataclass(frozen=True, slots=True)
class _Unconfirmed:
    total_seq_nr: _TotalSeqNr
    out_seq_nr: _OutSeqNr
    msg: Any
    reply_to: ActorRef[Done] | None


@dataclass(frozen=True, slots=True)
class _OutState:
    producer_controller: ActorRef[ProducerController.Command[Any]]
    consumer_controller: ActorRef[Any]
    seq_nr: _OutSeqNr
    unconfirmed: tuple[_Unconfirmed, ...]
    ask_next_to: ActorRef[ProducerController.MessageWithConfirmation[Any]] | None

    @property
    def confirmation_qualifier(self) -> str:
        return self.producer_controller.path.rsplit("/", 1)[-1]  # Pekko's path.name


@dataclass(frozen=True, slots=True)
class _PreselectedWorker:
    out_key: _OutKey
    confirmation_qualifier: str


@dataclass(frozen=True, slots=True)
class _HandOver:
    old_confirmation_qualifier: str
    old_seq_nr: _TotalSeqNr


@dataclass(frozen=True, slots=True)
class _State:
    current_seq_nr: _TotalSeqNr  # only updated when durableQueue is enabled
    workers: frozenset[ActorRef[Any]]
    out: Mapping[_OutKey, _OutState]
    # when durableQueue is enabled the worker must be selecting before storage
    # to know the confirmationQualifier up-front
    preselected_workers: Mapping[_TotalSeqNr, _PreselectedWorker]
    # replyAfterStore is used when durableQueue is enabled, otherwise they are tracked in OutState
    reply_after_store: Mapping[_TotalSeqNr, ActorRef[Done]]
    # when the worker is deregistered but there are still unconfirmed
    hand_over: Mapping[_TotalSeqNr, _HandOver]
    producer: ActorRef[WorkPullingProducerController.RequestNext[Any]]
    requested: bool


def _work_pulling_producer_controller(
    producer_id: str,
    worker_service_key: ServiceKey[Any],
    durable_queue_behavior: Behavior[DurableProducerQueue.Command[Any]] | None,
    settings: WorkPullingProducerController.Settings,
) -> Behavior[_InternalCommand]:
    """Pekko's ``WorkPullingProducerControllerImpl.apply``."""

    def with_stash(stash_buffer: StashBuffer[_InternalCommand]) -> Behavior[_InternalCommand]:
        @Behaviors.setup
        def setup(ctx: ActorContext[_InternalCommand]) -> Behavior[_InternalCommand]:
            def adapt_listing(listing: Listing[Any]) -> _InternalCommand:
                return _CurrentWorkers(listing.all_service_instances)

            listing_adapter = ctx.message_adapter(adapt_listing)
            Receptionist(ctx.system).ref.tell(Subscribe(worker_service_key, listing_adapter))

            durable_queue = _ask_load_state_spawning(ctx, durable_queue_behavior, settings)

            return _waiting_for_start(
                producer_id,
                ctx,
                stash_buffer,
                durable_queue,
                settings,
                None,
                _create_initial_state(durable_queue is not None),
            )

        return setup

    return Behaviors.with_stash(settings.buffer_size, with_stash)


def _create_initial_state(has_durable_queue: bool) -> DurableProducerQueue.State[Any] | None:
    return None if has_durable_queue else DurableProducerQueue.State.empty()


def _waiting_for_start(
    producer_id: str,
    ctx: ActorContext[_InternalCommand],
    stash_buffer: StashBuffer[_InternalCommand],
    durable_queue: ActorRef[DurableProducerQueue.Command[Any]] | None,
    settings: WorkPullingProducerController.Settings,
    producer: ActorRef[WorkPullingProducerController.RequestNext[Any]] | None,
    initial_state: DurableProducerQueue.State[Any] | None,
) -> Behavior[_InternalCommand]:
    def become_active(
        p: ActorRef[WorkPullingProducerController.RequestNext[Any]],
        s: DurableProducerQueue.State[Any],
    ) -> Behavior[_InternalCommand]:
        # resend unconfirmed to self, order doesn't matter for work pulling
        for sent in s.unconfirmed:
            ctx.self.tell(
                _ResendDurableMsg(sent.message, sent.confirmation_qualifier, sent.seq_nr)
            )

        def adapt_msg(msg: Any) -> _InternalCommand:
            return _Msg(msg, was_stashed=False, reply_to=None)

        msg_adapter: ActorRef[Any] = ctx.message_adapter(adapt_msg)
        request_next = WorkPullingProducerController.RequestNext(msg_adapter, ctx.self)

        def with_new_stash(
            new_stash_buffer: StashBuffer[_InternalCommand],
        ) -> Behavior[_InternalCommand]:
            stash_buffer.foreach(new_stash_buffer.stash)
            active = _work_pulling_producer_controller_impl(
                ctx, new_stash_buffer, producer_id, request_next, durable_queue, settings
            )
            return new_stash_buffer.unstash_all(active(_create_state(s.current_seq_nr, p)))

        # Room for the loaded jobs on top of buffer_size: Apache Pekko's stash of buffer_size
        # overflows on every start with more unconfirmed jobs than that.
        # ponytail: each job sent replays the whole stash, as in Pekko, so draining n loaded jobs
        # is O(n^2); keep them in a queue of their own if backlogs of many thousands matter
        return Behaviors.with_stash(settings.buffer_size + len(s.unconfirmed), with_new_stash)

    @Behaviors.receive_message
    def on_message(msg: _InternalCommand) -> Behavior[_InternalCommand]:
        match msg:
            case WorkPullingProducerController.Start(start_producer):
                _enforce_local_producer(start_producer)
                if initial_state is not None:
                    return become_active(start_producer, initial_state)
                # waiting for LoadStateReply
                return _waiting_for_start(
                    producer_id,
                    ctx,
                    stash_buffer,
                    durable_queue,
                    settings,
                    start_producer,
                    initial_state,
                )
            case _LoadStateReply(state):
                if producer is not None:
                    return become_active(producer, state)
                # waiting for Start
                return _waiting_for_start(
                    producer_id, ctx, stash_buffer, durable_queue, settings, producer, state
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
    settings: WorkPullingProducerController.Settings,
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
    settings: WorkPullingProducerController.Settings,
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


def _create_state(
    current_seq_nr: _TotalSeqNr, producer: ActorRef[WorkPullingProducerController.RequestNext[Any]]
) -> _State:
    return _State(current_seq_nr, frozenset(), {}, {}, {}, {}, producer, requested=False)


def _work_pulling_producer_controller_impl(
    ctx: ActorContext[_InternalCommand],
    stash_buffer: StashBuffer[_InternalCommand],
    producer_id: str,
    request_next: WorkPullingProducerController.RequestNext[Any],
    durable_queue: ActorRef[DurableProducerQueue.Command[Any]] | None,
    settings: WorkPullingProducerController.Settings,
) -> Callable[[_State], Behavior[_InternalCommand]]:
    """Pekko's ``WorkPullingProducerControllerImpl`` class. Returns ``active``."""
    producer_controller_settings = settings.producer_controller_settings
    trace_enabled = ctx.log.isEnabledFor(_TRACE)
    log = ctx.log

    def adapt_worker_request_next(
        worker_next: ProducerController.RequestNext[Any],
    ) -> _InternalCommand:
        return _WorkerRequestNext(worker_next)

    worker_request_next_adapter = ctx.message_adapter(adapt_worker_request_next)

    def active(s: _State) -> Behavior[_InternalCommand]:
        def on_message(
            msg: Any, was_stashed: bool, reply_to: ActorRef[Done] | None, total_seq_nr: _TotalSeqNr
        ) -> _State:
            consumers_with_demand = workers_with_demand()
            if trace_enabled:
                log.log(
                    _TRACE,
                    "Received message seqNr [%s], wasStashed [%s], consumersWithDemand [%s], "
                    "hasRequested [%s].",
                    total_seq_nr,
                    was_stashed,
                    ", ".join(k for k, _ in consumers_with_demand),
                    s.requested,
                )
            if not s.requested and not was_stashed and durable_queue is None:
                raise RuntimeError(f"Unexpected message [{msg}], wasn't requested nor unstashed.")

            if durable_queue is not None:
                preselected = s.preselected_workers.get(total_seq_nr)
                if preselected is None:
                    raise RuntimeError(f"Expected preselected worker for seqNr [{total_seq_nr}].")
                selected_out = s.out.get(preselected.out_key)
                if selected_out is None:
                    # the preselected was deregistered in the meantime
                    ctx.self.tell(
                        _ResendDurableMsg(msg, preselected.confirmation_qualifier, total_seq_nr)
                    )
                    # Unlike Apache Pekko, which returns the state unchanged: a job from the
                    # producer (not handed over) has used the producer's request, so it is asked
                    # again when a worker has demand, and the preselection is dropped. Pekko
                    # keeps requested and the producer is never asked again.
                    return replace(
                        s,
                        requested=s.requested if was_stashed else False,
                        preselected_workers={
                            k: v for k, v in s.preselected_workers.items() if k != total_seq_nr
                        },
                    )
                out_key, out = preselected.out_key, selected_out
            else:
                selected = select_worker()
                if selected is None:
                    _check_stash_full(stash_buffer)
                    log.debug("Stashing message, seqNr [%s]", total_seq_nr)
                    stash_buffer.stash(_Msg(msg, was_stashed=True, reply_to=reply_to))
                    new_requested = s.requested if was_stashed else False
                    return replace(s, requested=new_requested)
                out_key, out = selected

            new_unconfirmed = (
                *out.unconfirmed,
                _Unconfirmed(total_seq_nr, out.seq_nr, msg, reply_to),
            )
            new_out = {
                **s.out,
                out_key: replace(out, unconfirmed=new_unconfirmed, ask_next_to=None),
            }
            ask_next_to = out.ask_next_to
            assert ask_next_to is not None  # Pekko's askNextTo.get

            def adapt(result: Try[_OutSeqNr]) -> _InternalCommand:
                match result:
                    case Success(seq_nr):
                        return _Ack(out_key, seq_nr)
                    case Failure():
                        return _AskTimeout(out_key, out.seq_nr)

            ctx.ask(
                ask_next_to,
                lambda ask_reply_to: ProducerController.MessageWithConfirmation(msg, ask_reply_to),
                adapt,
                settings.internal_ask_timeout,
            )

            def tell_request_next() -> None:
                if trace_enabled:
                    log.log(_TRACE, "Sending RequestNext to producer, seqNr [%s].", total_seq_nr)
                s.producer.tell(request_next)

            has_more_demand = len(consumers_with_demand) >= 2
            # decision table based on s.hasRequested, wasStashed, hasMoreDemand,
            # stashBuffer.isEmpty
            if s.requested and not was_stashed and has_more_demand:
                # request immediately since more demand
                tell_request_next()
                new_requested = True
            elif s.requested and not was_stashed and not has_more_demand:
                # wait until more demand
                new_requested = False
            elif not s.requested and was_stashed and has_more_demand and stash_buffer.is_empty:
                # msg was unstashed, the last from stash
                tell_request_next()
                new_requested = True
            elif not s.requested and was_stashed and has_more_demand and not stash_buffer.is_empty:
                # more in stash
                new_requested = False
            elif not s.requested and was_stashed and not has_more_demand:
                # wait until more demand
                new_requested = False
            elif s.requested and was_stashed:
                # msg was unstashed, but pending request already in progress
                new_requested = True
            elif durable_queue is not None and not s.requested and not was_stashed:
                # msg ResendDurableMsg, and stashed before storage
                new_requested = False
            else:
                raise RuntimeError(
                    f"Invalid combination of hasRequested [{s.requested}], "
                    f"wasStashed [{was_stashed}], hasMoreDemand [{has_more_demand}], "
                    f"stashBuffer.isEmpty [{stash_buffer.is_empty}]"
                )

            return replace(
                s,
                out=new_out,
                requested=new_requested,
                preselected_workers={
                    k: v for k, v in s.preselected_workers.items() if k != total_seq_nr
                },
            )

        def workers_with_demand() -> list[tuple[_OutKey, _OutState]]:
            return [(k, out) for k, out in s.out.items() if out.ask_next_to is not None]

        def select_worker() -> tuple[_OutKey, _OutState] | None:
            preselected = {p.out_key for p in s.preselected_workers.values()}
            workers = [w for w in workers_with_demand() if w[0] not in preselected]
            if not workers:
                return None
            return random.choice(workers)

        def select_worker_to_store() -> tuple[_OutKey, _OutState] | None:
            # Unlike Apache Pekko, which stores while another store is in progress (a worker is
            # preselected for each): a store that times out is then retried after a later one has
            # completed, and the queue, which takes only its current or previous seqNr, never
            # acknowledges it, so the controller fails. One store at a time; the message is
            # stashed until the store in progress has completed.
            if s.preselected_workers:
                return None
            return select_worker()

        def on_message_before_durable_queue(
            msg: Any, reply_to: ActorRef[Done] | None
        ) -> Behavior[_InternalCommand]:
            selected = select_worker_to_store()
            if selected is not None:
                out_key, out = selected
                store_message_sent(
                    DurableProducerQueue.MessageSent(
                        s.current_seq_nr,
                        msg,
                        reply_to is not None,
                        out.confirmation_qualifier,
                        _now_millis(),
                    ),
                    attempt=1,
                )
                new_reply_after_store = (
                    s.reply_after_store
                    if reply_to is None
                    else {**s.reply_after_store, s.current_seq_nr: reply_to}
                )
                return active(
                    replace(
                        s,
                        current_seq_nr=s.current_seq_nr + 1,
                        preselected_workers={
                            **s.preselected_workers,
                            s.current_seq_nr: _PreselectedWorker(
                                out_key, out.confirmation_qualifier
                            ),
                        },
                        reply_after_store=new_reply_after_store,
                    )
                )
            _check_stash_full(stash_buffer)
            # no demand from any workers, or all already preselected, or a store in progress
            log.debug("Stash before storage, seqNr [%s]", s.current_seq_nr)
            # not stored yet, so don't treat it as stashed
            stash_buffer.stash(_Msg(msg, was_stashed=False, reply_to=reply_to))
            return active(s)

        def on_resend_durable_msg(resend: _ResendDurableMsg) -> Behavior[_InternalCommand]:
            if durable_queue is None:
                raise ValueError("Unexpected ResendDurableMsg when DurableQueue not defined.")
            selected = select_worker_to_store()
            if selected is not None:
                out_key, out = selected
                store_message_sent(
                    DurableProducerQueue.MessageSent(
                        s.current_seq_nr,
                        resend.msg,
                        False,
                        out.confirmation_qualifier,
                        _now_millis(),
                    ),
                    attempt=1,
                )
                # When StoreMessageSentCompleted (oldConfirmationQualifier, oldSeqNr) confirmation
                # will be stored
                return active(
                    replace(
                        s,
                        current_seq_nr=s.current_seq_nr + 1,
                        preselected_workers={
                            **s.preselected_workers,
                            s.current_seq_nr: _PreselectedWorker(
                                out_key, out.confirmation_qualifier
                            ),
                        },
                        hand_over={
                            **s.hand_over,
                            s.current_seq_nr: _HandOver(
                                resend.old_confirmation_qualifier, resend.old_seq_nr
                            ),
                        },
                    )
                )
            _check_stash_full(stash_buffer)
            # no demand from any workers, or all already preselected, or a store in progress
            log.debug(
                "Stash before storage of resent durable message, seqNr [%s].", s.current_seq_nr
            )
            # not stored yet, so don't treat it as stashed
            stash_buffer.stash(resend)
            return active(s)

        def receive_store_message_sent_completed(
            seq_nr: _TotalSeqNr, m: Any
        ) -> Behavior[_InternalCommand]:
            reply_to = s.reply_after_store.get(seq_nr)
            if reply_to is not None:
                if trace_enabled:
                    log.log(_TRACE, "Sending reply for seqNr [%s] after storage.", seq_nr)
                reply_to.tell(DONE)

            hand_over = s.hand_over.get(seq_nr)
            if hand_over is not None and durable_queue is not None:
                durable_queue.tell(
                    DurableProducerQueue.StoreMessageConfirmed(
                        hand_over.old_seq_nr, hand_over.old_confirmation_qualifier, _now_millis()
                    )
                )
            was_hand_over = hand_over is not None

            new_state = on_message(
                m, was_stashed=was_hand_over, reply_to=None, total_seq_nr=seq_nr
            )
            # Unlike Apache Pekko, the messages stashed while this store was in progress
            return stash_buffer.unstash_all(
                active(
                    replace(
                        new_state,
                        reply_after_store={
                            k: v for k, v in new_state.reply_after_store.items() if k != seq_nr
                        },
                        hand_over={k: v for k, v in new_state.hand_over.items() if k != seq_nr},
                    )
                )
            )

        def receive_ack(ack: _Ack) -> Behavior[_InternalCommand]:
            out_state = s.out.get(ack.out_key)
            if out_state is None:
                # obsolete Next, ConsumerController already deregistered
                return Behaviors.unhandled
            new_unconfirmed = on_ack(out_state, ack.confirmed_seq_nr)
            return active(
                replace(
                    s, out={**s.out, ack.out_key: replace(out_state, unconfirmed=new_unconfirmed)}
                )
            )

        def on_ack(out_state: _OutState, confirmed_seq_nr: _OutSeqNr) -> tuple[_Unconfirmed, ...]:
            confirmed = [u for u in out_state.unconfirmed if u.out_seq_nr <= confirmed_seq_nr]
            new_unconfirmed = tuple(
                u for u in out_state.unconfirmed if u.out_seq_nr > confirmed_seq_nr
            )

            if confirmed:
                if trace_enabled:
                    log.log(
                        _TRACE,
                        "Received Ack seqNr [%s] from worker [%s].",
                        confirmed_seq_nr,
                        out_state.confirmation_qualifier,
                    )
                for u in confirmed:
                    if u.reply_to is not None:
                        u.reply_to.tell(DONE)

                if durable_queue is not None:
                    # Storing the confirmedSeqNr can be "write behind", at-least-once delivery
                    durable_queue.tell(
                        DurableProducerQueue.StoreMessageConfirmed(
                            confirmed[-1].total_seq_nr,
                            out_state.confirmation_qualifier,
                            _now_millis(),
                        )
                    )

            return new_unconfirmed

        def receive_worker_request_next(w: _WorkerRequestNext) -> Behavior[_InternalCommand]:
            worker_next = w.next
            out_key = worker_next.producer_id
            out_state = s.out.get(out_key)
            if out_state is None:
                # obsolete Next, ConsumerController already deregistered
                return Behaviors.unhandled
            confirmed_seq_nr = worker_next.confirmed_seq_nr
            if trace_enabled:
                log.log(
                    _TRACE,
                    "Received RequestNext from worker [%s], confirmedSeqNr [%s].",
                    worker_next.producer_id,
                    confirmed_seq_nr,
                )

            new_unconfirmed = on_ack(out_state, confirmed_seq_nr)

            new_out = {
                **s.out,
                out_key: replace(
                    out_state,
                    seq_nr=worker_next.current_seq_nr,
                    unconfirmed=new_unconfirmed,
                    ask_next_to=worker_next.ask_next_to,
                ),
            }

            if not stash_buffer.is_empty:
                log.debug(
                    "Unstash [%s] after RequestNext from worker [%s]",
                    stash_buffer.size,
                    worker_next.producer_id,
                )
                return stash_buffer.unstash_all(active(replace(s, out=new_out)))
            if s.requested:
                return active(replace(s, out=new_out))
            if trace_enabled:
                log.log(
                    _TRACE,
                    "Sending RequestNext to producer after RequestNext from worker [%s].",
                    worker_next.producer_id,
                )
            s.producer.tell(request_next)
            return active(replace(s, out=new_out, requested=True))

        def receive_current_workers(curr: _CurrentWorkers) -> Behavior[_InternalCommand]:
            # TODO #28722 we could also track unreachable workers and avoid them when selecting
            # worker
            added_workers = curr.workers - s.workers
            removed_workers = s.workers - curr.workers

            out = dict(s.out)
            for c in added_workers:
                uid = str(uuid.uuid4())
                out_key = f"{producer_id}-{uid}"
                log.debug("Registered worker [%s], with producerId [%s].", c, out_key)
                behavior: Behavior[ProducerController.Command[Any]] = ProducerController.apply(
                    out_key, None, producer_controller_settings
                )
                p = ctx.spawn(behavior, uid)
                p.tell(ProducerController.Start(worker_request_next_adapter))
                p.tell(ProducerController.RegisterConsumer(c))
                out[out_key] = _OutState(p, c, 0, (), None)

            for c in removed_workers:
                found = next(((k, o) for k, o in out.items() if o.consumer_controller == c), None)
                if found is None:
                    log.debug("Deregistered non-existing worker [%s]", c)
                    continue
                key, out_state = found
                log.debug("Deregistered worker [%s], with producerId [%s].", c, key)
                ctx.stop(out_state.producer_controller)
                # resend the unconfirmed, sending to self since order of messages for WorkPulling
                # doesn't matter anyway
                if out_state.unconfirmed:
                    log.debug(
                        "Resending unconfirmed from deregistered worker with producerId [%s], "
                        "from seqNr [%s] to [%s].",
                        key,
                        out_state.unconfirmed[0].out_seq_nr,
                        out_state.unconfirmed[-1].out_seq_nr,
                    )
                for u in out_state.unconfirmed:
                    if durable_queue is None:
                        ctx.self.tell(_Msg(u.msg, was_stashed=True, reply_to=u.reply_to))
                    else:
                        ctx.self.tell(
                            _ResendDurableMsg(
                                u.msg, out_state.confirmation_qualifier, u.total_seq_nr
                            )
                        )
                del out[key]

            return active(replace(s, out=out, workers=curr.workers))

        def receive_start(
            start: WorkPullingProducerController.Start[Any],
        ) -> Behavior[_InternalCommand]:
            _enforce_local_producer(start.producer)
            log.debug(
                "Register new Producer [%s], currentSeqNr [%s].", start.producer, s.current_seq_nr
            )
            if s.requested:
                start.producer.tell(request_next)
            return active(replace(s, producer=start.producer))

        @Behaviors.receive_message
        def receive(msg: _InternalCommand) -> Behavior[_InternalCommand]:
            match msg:
                case _Msg(m, was_stashed, reply_to):
                    if durable_queue is None or was_stashed:
                        return active(on_message(m, was_stashed, reply_to, s.current_seq_nr))
                    return on_message_before_durable_queue(m, reply_to)
                case WorkPullingProducerController.MessageWithConfirmation(m, reply_to):
                    if durable_queue is None:
                        return active(on_message(m, False, reply_to, s.current_seq_nr))
                    return on_message_before_durable_queue(m, reply_to)
                case _ResendDurableMsg() as resend:
                    return on_resend_durable_msg(resend)
                case _StoreMessageSentCompleted(sent):
                    return receive_store_message_sent_completed(sent.seq_nr, sent.message)
                case _StoreMessageSentFailed() as f:
                    return receive_store_message_sent_failed(f)
                case _Ack() as ack:
                    return receive_ack(ack)
                case _WorkerRequestNext() as w:
                    return receive_worker_request_next(w)
                case _CurrentWorkers() as curr:
                    return receive_current_workers(curr)
                case WorkPullingProducerController.GetWorkerStats(reply_to):
                    reply_to.tell(WorkPullingProducerController.WorkerStats(len(s.workers)))
                    return Behaviors.same
                case WorkPullingProducerController.Start() as start:
                    return receive_start(start)
                case _AskTimeout(out_key, out_seq_nr):
                    log.debug(
                        "Message seqNr [%s] sent to worker [%s] timed out. "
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
        log.warning(
            "StoreMessageSent seqNr [%s] failed, attempt [%s], retrying.",
            f.message_sent.seq_nr,
            f.attempt,
        )
        # retry
        store_message_sent(f.message_sent, attempt=f.attempt + 1)
        return Behaviors.same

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
            producer_controller_settings.durable_queue_request_timeout,
        )

    return active
