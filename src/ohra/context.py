"""ActorContext: the actor's handle on itself and the system. Only use it from inside the actor."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any, cast, overload

from .mailbox import MailboxSelector
from .patterns import Replyable, StatusReply, flatten_status, start_ask
from .ref import ActorRef
from .result import Failure, Success, Try

if TYPE_CHECKING:
    from .behavior import Behavior
    from .cell import ActorCell, TimerScheduler
    from .system import ActorSystem


class ActorContext[T]:
    __slots__ = ("_cell",)

    def __init__(self, cell: ActorCell[T]) -> None:
        self._cell = cell

    @property
    def self(self) -> ActorRef[T]:
        return self._cell.ref

    @property
    def system(self) -> ActorSystem[Any]:
        return self._cell.system

    @property
    def log(self) -> logging.Logger:
        return self._cell.log

    @property
    def timers(self) -> TimerScheduler[T]:
        """This actor's timers, the same scheduler ``Behaviors.with_timers`` hands out.
        Lets a single ``Behaviors.setup`` start timers without another factory layer.
        Not in Apache Pekko, where timers come only through ``withTimers``."""
        return self._cell.timers

    @property
    def children(self) -> list[ActorRef[Any]]:
        return [c.ref for c in self._cell.children.values()]

    def child(self, name: str) -> ActorRef[Any] | None:
        c = self._cell.children.get(name)
        return None if c is None else c.ref

    # --- creation and termination -------------------------------------------

    def spawn[U](
        self, behavior: Behavior[U], name: str, mailbox: MailboxSelector | None = None
    ) -> ActorRef[U]:
        return self._cell.spawn_child(behavior, name, mailbox).ref

    def spawn_anonymous[U](
        self, behavior: Behavior[U], mailbox: MailboxSelector | None = None
    ) -> ActorRef[U]:
        return self._cell.spawn_child(behavior, None, mailbox).ref

    def stop(self, child: ActorRef[Any], *, after_pending: bool = False) -> None:
        """Stop a direct child after its current message; its pending messages become dead letters.
        A child that has already stopped is left alone, as in Pekko. With after_pending=True the
        stop queues behind the messages already in the child's mailbox, like classic Pekko's
        PoisonPill, which Pekko Typed has no public equivalent of."""
        self._cell.stop_child(child, after_pending)

    # --- DeathWatch -----------------------------------------------------------

    def watch(self, ref: ActorRef[Any]) -> None:
        """Receive Terminated (or ChildFailed for a failed child) as a signal when ref stops.
        Leaving that signal unhandled fails this actor with DeathPactError. It is handled after
        the messages already in the mailbox, as in Pekko."""
        self._cell.watch(ref, None)

    def watch_with(self, ref: ActorRef[Any], msg: T) -> None:
        """Receive msg as an ordinary message when ref stops, after the messages already in the
        mailbox, as in Pekko. Watching ref again with an equal message does nothing; with another
        one, or with ``watch``, raises RuntimeError, as Pekko's IllegalStateException: unwatch
        first."""
        self._cell.watch(ref, (msg,))

    def unwatch(self, ref: ActorRef[Any]) -> None:
        """Stop watching ref; a Terminated or watch_with message not yet handled never arrives."""
        self._cell.unwatch(ref)

    # --- async integration ----------------------------------------------------

    @overload
    def pipe_to_self[R](self, awaitable: Awaitable[R], adapt: Callable[[Try[R]], T]) -> None: ...
    @overload
    def pipe_to_self[R](
        self, awaitable: Awaitable[R]
    ) -> Callable[[Callable[[Try[R]], T]], Callable[[Try[R]], T]]: ...
    def pipe_to_self[R](
        self, awaitable: Awaitable[R], adapt: Callable[[Try[R]], T] | None = None
    ) -> Callable[[Callable[[Try[R]], T]], Callable[[Try[R]], T]] | None:
        """Run awaitable in the background; deliver adapt(Success|Failure) to this actor.

        adapt runs inside the actor, so it may read actor state safely. The background
        work is cancelled if the actor stops first. Without adapt, this returns a decorator,
        like Scala's ``pipeToSelf(future) { case Success(v) => ... }``::

            @ctx.pipe_to_self(work)
            def _(result: Try[R]) -> T:
                match result: ...
        """
        if adapt is not None:
            self._cell.pipe_to_self(awaitable, adapt)
            return None

        def start(f: Callable[[Try[R]], T]) -> Callable[[Try[R]], T]:
            self._cell.pipe_to_self(awaitable, f)
            return f

        return start

    def ask_with_status[Res](
        self,
        target: ActorRef[Any],
        make: Callable[[ActorRef[StatusReply[Res]]], Replyable[StatusReply[Res]]],
        adapt: Callable[[Try[Res]], T],
        timeout: float,
    ) -> None:
        """Pekko's ``ctx.askWithStatus``: ``ask`` for a ``StatusReply``; adapt gets the value as
        a Success and the error, or the timeout, as a Failure."""

        def flattened(result: Try[StatusReply[Res]]) -> T:
            # ActorContextImpl.askWithStatus: the ask's own result, flattened in the adapter
            match result:
                case Success(reply):
                    try:
                        value = cast(Res, flatten_status(reply))
                    except Exception as e:
                        return adapt(Failure(e))
                    return adapt(Success(value))
                case Failure():
                    return adapt(result)

        self.pipe_to_self(
            start_ask(target, make, timeout, scheduler=self._cell.system.scheduler), flattened
        )

    def message_adapter[U](self, f: Callable[[U], T]) -> ActorRef[U]:
        """A ref that accepts U and delivers f(u) to this actor. f runs inside the actor. The actor
        keeps the adapter for its lifetime, so create adapters in setup rather than per message."""
        # Pekko's spawnMessageAdapter: a FunctionRef child, $$<n>-adapter, with its own uid
        return self._cell.add_function_ref(
            lambda u: self._cell.send_adapted(lambda: f(u), u), "adapter"
        )

    @overload
    def ask[Res](
        self,
        target: ActorRef[Any],
        make: Callable[[ActorRef[Res]], Replyable[Res]],
        adapt: Callable[[Try[Res]], T],
        timeout: float,
    ) -> None: ...
    @overload
    def ask[Res](
        self,
        target: ActorRef[Any],
        make: Callable[[ActorRef[Res]], Replyable[Res]],
        *,
        timeout: float,
    ) -> Callable[[Callable[[Try[Res]], T]], Callable[[Try[Res]], T]]: ...
    def ask[Res](
        self,
        target: ActorRef[Any],
        make: Callable[[ActorRef[Res]], Replyable[Res]],
        adapt: Callable[[Try[Res]], T] | None = None,
        timeout: float | None = None,
    ) -> Callable[[Callable[[Try[Res]], T]], Callable[[Try[Res]], T]] | None:
        """Ask from inside an actor: the reply (or timeout failure) arrives as adapt(result).
        Without adapt, this returns a decorator, as pipe_to_self does, and timeout must be given
        by keyword: ``@ctx.ask(ref, make, timeout=1)``."""
        if timeout is None:
            raise TypeError("ctx.ask needs a timeout")
        if adapt is not None:
            self.pipe_to_self(
                start_ask(target, make, timeout, scheduler=self._cell.system.scheduler), adapt
            )
            return None

        def start(f: Callable[[Try[Res]], T]) -> Callable[[Try[Res]], T]:
            # the ask starts only when applied
            self.pipe_to_self(
                start_ask(target, make, timeout, scheduler=self._cell.system.scheduler), f
            )
            return f

        return start
