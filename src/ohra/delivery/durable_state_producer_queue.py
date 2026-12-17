"""Apache Pekko's ``EventSourcedProducerQueue`` (EventSourcedProducerQueue.scala) on durable state:
a ``DurableProducerQueue`` for a ``ProducerController``, whose ``State`` is written whole through
``Behaviors.persisted`` before each message is sent and after each confirmation, to any ``Store``.

``LoadState`` is answered with the stored state when the producer controller starts. Commands wait
in a stash until the initial cleanup, which a tick told at start runs; the same tick then comes
every ``cleanup_unused_after / 2`` and removes the confirmation entries no longer used. Pekko keeps
an old entry while any other qualifier has unconfirmed messages; ohra keeps it while its own one
has (appendix B). A store failure restarts the queue with backoff, and it reloads what was
committed.

Pekko's events ``Confirmed`` and ``Cleanup`` are not ported: the state after them is written
directly. Chunking is not ported either."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, cast

from ..behavior import Behavior, Behaviors, StashBuffer
from ..persistence import Store
from ..supervision import SupervisorStrategy
from .durable_producer_queue import DurableProducerQueue

if TYPE_CHECKING:
    from ..cell import TimerScheduler
    from ..context import ActorContext

_TRACE = 5  # Pekko's trace level, below DEBUG
_STASH_CAPACITY = 4096  # Pekko's pekko.persistence.typed.stash-capacity


class DurableStateProducerQueue:
    @dataclass(frozen=True, slots=True)
    class Settings:
        """Pekko's ``pekko.reliable-delivery.producer-controller.event-sourced-durable-queue``,
        in seconds: the longest backoff after a store failure, and how long a confirmation entry
        may go unused before it is removed."""

        restart_max_backoff: float = 10.0
        cleanup_unused_after: float = 3600.0

    @staticmethod
    def apply[A](
        persistence_id: str,
        store: Store[DurableProducerQueue.State[A]],
        settings: DurableStateProducerQueue.Settings | None = None,
    ) -> Behavior[DurableProducerQueue.Command[A]]:
        """The durable queue ``persistence_id`` in ``store``, for ``ProducerController.apply``.
        The id must not be used by two producers at the same time."""
        s = settings or DurableStateProducerQueue.Settings()
        behavior = Behaviors.supervise(
            _queue(persistence_id, cast(Store[DurableProducerQueue.State[Any]], store), s)
        ).on_failure(
            SupervisorStrategy.restart_with_backoff(
                min(1.0, s.restart_max_backoff), s.restart_max_backoff, 0.1
            )
        )
        return cast(Behavior[DurableProducerQueue.Command[A]], behavior)  # Pekko's narrow


@dataclass(frozen=True, slots=True)
class _CleanupTick:
    pass


_CLEANUP_TICK: Final = _CleanupTick()

type _Command = DurableProducerQueue.Command[Any] | _CleanupTick
type _State = DurableProducerQueue.State[Any]


def _now_millis() -> int:
    return time.time_ns() // 1_000_000


def _queue(
    persistence_id: str,
    store: Store[_State],
    settings: DurableStateProducerQueue.Settings,
) -> Behavior[_Command]:
    @Behaviors.setup
    def setup(ctx: ActorContext[_Command]) -> Behavior[_Command]:
        trace_enabled = ctx.log.isEnabledFor(_TRACE)
        cleanup_unused_after_millis = int(settings.cleanup_unused_after * 1000)

        def with_timers(timers: TimerScheduler[_Command]) -> Behavior[_Command]:
            # for sharding there can be many confirmation qualifiers, and the cleanup removes
            # those not used for a while
            ctx.self.tell(_CLEANUP_TICK)
            timers.start_timer_with_fixed_delay(
                _CLEANUP_TICK, _CLEANUP_TICK, settings.cleanup_unused_after / 2
            )
            return Behaviors.with_stash(_STASH_CAPACITY, with_stash)

        def with_stash(stash: StashBuffer[_Command]) -> Behavior[_Command]:
            initial_cleanup_done = False  # Pekko's transient initialCleanupDone

            @Behaviors.persisted(store)
            def queue(state: _State) -> Behavior[_Command]:
                if initial_cleanup_done:
                    return stash.unstash_all(running(state))
                return before_initial_cleanup(state)

            def running(state: _State) -> Behavior[_Command]:
                """Pekko's ``onCommand`` once the initial cleanup is done."""

                @Behaviors.receive_message
                def on_command(command: _Command) -> Behavior[_Command]:
                    match command:
                        case DurableProducerQueue.StoreMessageSent(sent, reply_to):
                            current_seq_nr = state.current_seq_nr
                            if sent.seq_nr == current_seq_nr:
                                if trace_enabled:
                                    ctx.log.log(
                                        _TRACE,
                                        "StoreMessageSent seqNr [%s], confirmationQualifier [%s]",
                                        sent.seq_nr,
                                        sent.confirmation_qualifier,
                                    )
                                return queue(state.add_message_sent(sent)).then_reply(
                                    reply_to, DurableProducerQueue.StoreMessageSentAck(sent.seq_nr)
                                )
                            elif sent.seq_nr == current_seq_nr - 1:
                                # already stored, could be a retry after timeout
                                ctx.log.debug(
                                    "Duplicate seqNr [%s], currentSeqNr [%s]",
                                    sent.seq_nr,
                                    current_seq_nr,
                                )
                                reply_to.tell(
                                    DurableProducerQueue.StoreMessageSentAck(sent.seq_nr)
                                )
                                return Behaviors.same
                            else:
                                # may happen after failure
                                ctx.log.debug(
                                    "Ignoring unexpected seqNr [%s], currentSeqNr [%s]",
                                    sent.seq_nr,
                                    current_seq_nr,
                                )
                                return Behaviors.unhandled  # no reply, request will timeout
                        case DurableProducerQueue.StoreMessageConfirmed(
                            seq_nr, confirmation_qualifier, timestamp_millis
                        ):
                            if trace_enabled:
                                ctx.log.log(
                                    _TRACE,
                                    "StoreMessageConfirmed seqNr [%s], confirmationQualifier [%s]",
                                    seq_nr,
                                    confirmation_qualifier,
                                )
                            previous = state.confirmed_seq_nr.get(confirmation_qualifier)
                            previous_confirmed_seq_nr = 0 if previous is None else previous[0]
                            if seq_nr > previous_confirmed_seq_nr:
                                return queue(
                                    state.confirmed(
                                        seq_nr, confirmation_qualifier, timestamp_millis
                                    )
                                )
                            return Behaviors.same  # duplicate
                        case DurableProducerQueue.LoadState(reply_to):
                            reply_to.tell(state)
                            return Behaviors.same
                        case _CleanupTick():
                            return on_cleanup_tick(state)

                return on_command

            def on_cleanup_tick(state: _State) -> Behavior[_Command]:
                old = old_unconfirmed_to_cleanup(state)
                if not old:
                    return Behaviors.same
                ctx.log.debug("Periodic cleanup [%s]", ",".join(sorted(old)))
                return queue(state.cleanup(old))

            def old_unconfirmed_to_cleanup(state: _State) -> frozenset[str]:
                """The qualifiers unused for ``cleanup_unused_after`` with no unconfirmed message
                of their own. Pekko's condition, ``!state.unconfirmed.exists(
                _.confirmationQualifier != confirmationQualifier)``, keeps them while another
                qualifier has one (appendix B)."""
                now = _now_millis()
                return frozenset(
                    qualifier
                    for qualifier, (_, timestamp_millis) in state.confirmed_seq_nr.items()
                    if now - timestamp_millis >= cleanup_unused_after_millis
                    and not any(u.confirmation_qualifier == qualifier for u in state.unconfirmed)
                )

            def before_initial_cleanup(state: _State) -> Behavior[_Command]:
                """Pekko's ``onCommandBeforeInitialCleanup``."""

                @Behaviors.receive_message
                def on_command(command: _Command) -> Behavior[_Command]:
                    nonlocal initial_cleanup_done
                    match command:
                        case _CleanupTick():
                            old = old_unconfirmed_to_cleanup(state)
                            initial_cleanup_done = True
                            if not old:
                                return stash.unstash_all(running(state))
                            ctx.log.debug("Initial cleanup [%s]", ",".join(sorted(old)))
                            # the stashed commands go to the write's own stash, which a
                            # restart after a failed write keeps, as Pekko's stash survives
                            return stash.unstash_all(queue(state.cleanup(old)))
                        case _:
                            if stash.is_full:
                                ctx.system.dropped(
                                    command,
                                    "Stash is full in [DurableStateProducerQueue]",
                                    ctx.self,
                                )
                            else:
                                stash.stash(command)
                            return Behaviors.same

                return on_command

            return queue.recover(persistence_id, DurableProducerQueue.State.empty())

        return Behaviors.with_timers(with_timers)

    return setup
