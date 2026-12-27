"""Pekko's interceptors behind the ``Behaviors`` combinators (``InterceptorImpl.scala`` and
``WithMdcBehaviorInterceptor.scala``): ``MonitorInterceptor``, ``LogMessagesInterceptor``,
``TransformMessagesInterceptor`` and ``WithMdcBehaviorInterceptor``. Internal, as Pekko's are
``private[pekko]``: use ``Behaviors.monitor``, ``Behaviors.log_messages``,
``Behaviors.transform_messages`` and ``Behaviors.with_mdc``.

They live here, not in ``behavior.py``, as they need remoting's ``tell_or_drop``, which
``behavior.py`` cannot import; ``Behaviors`` imports this module when it is first used.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, ClassVar

from .behavior import (
    Behavior,
    BehaviorInterceptor,
    Behaviors,
    InterceptMessageClass,
    LogOptions,
    PreStartTarget,
    ReceiveTarget,
    SignalTarget,
)
from .cell import without_interceptor
from .context import ActorContext
from .mdc import NO_MDC, current_mdc
from .ref import ActorRef
from .remote.remoting import tell_or_drop
from .signals import Signal

_logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class MonitorInterceptor[T](BehaviorInterceptor[T, T]):
    """Pekko's MonitorInterceptor: tells ``actor_ref`` each message before the inner behavior
    gets it. A message that cannot reach a monitor on another node is logged and dropped, as a
    Pekko tell never throws."""

    actor_ref: ActorRef[T]
    intercept_message_class: InterceptMessageClass = object

    async def around_receive(
        self, ctx: ActorContext[T], msg: T, target: ReceiveTarget[T]
    ) -> Behavior[T]:
        tell_or_drop(ctx.log, ctx.system, self.actor_ref, msg)
        return await target(ctx, msg)

    # only once to the same actor in the same behavior stack
    def is_same(self, other: BehaviorInterceptor[Any, Any]) -> bool:
        return isinstance(other, MonitorInterceptor) and other.actor_ref == self.actor_ref


_LOG_MESSAGE_TEMPLATE = "actor [%s] received message: %s"
_LOG_SIGNAL_TEMPLATE = "actor [%s] received signal: %s"


@dataclass(frozen=True, slots=True)
class LogMessagesInterceptor[T](BehaviorInterceptor[T, T]):
    """Pekko's LogMessagesInterceptor: logs each message and signal before the inner behavior
    gets it."""

    opts: LogOptions

    async def around_receive(
        self, ctx: ActorContext[T], msg: T, target: ReceiveTarget[T]
    ) -> Behavior[T]:
        self._log(_LOG_MESSAGE_TEMPLATE, msg, ctx)
        return await target(ctx, msg)

    async def around_signal(
        self, ctx: ActorContext[T], signal: Signal, target: SignalTarget[T]
    ) -> Behavior[T]:
        self._log(_LOG_SIGNAL_TEMPLATE, signal, ctx)
        return await target(ctx, signal)

    def _log(self, template: str, message_or_signal: object, ctx: ActorContext[T]) -> None:
        logger = self.opts.logger or _logger
        # the message is formatted only if the record is made and handled
        if self.opts.enabled and logger.isEnabledFor(self.opts.level):
            logger.log(self.opts.level, template, ctx.self.path, message_or_signal)

    # only once in the same behavior stack
    def is_same(self, other: BehaviorInterceptor[Any, Any]) -> bool:
        return isinstance(other, LogMessagesInterceptor) and other.opts == self.opts


@dataclass(frozen=True, slots=True)
class TransformMessagesInterceptor[O, I](BehaviorInterceptor[O, I]):
    """Pekko's TransformMessagesInterceptor: passes ``matcher(msg)`` to the inner behavior, or
    leaves the message unhandled when the matcher returns None."""

    matcher: Callable[[O], I | None]
    intercept_message_class: InterceptMessageClass = object

    def is_same(self, other: BehaviorInterceptor[Any, Any]) -> bool:
        if not isinstance(other, TransformMessagesInterceptor):
            return False
        # If they use the same matcher we can allow it, to have one way to workaround defining
        # "recursive" narrowed behaviors.
        if other.matcher == self.matcher:
            return True
        # there is no safe way to allow this
        raise RuntimeError(
            "transformMessages can only be used one time in the same behavior stack."
        )

    async def around_receive(
        self, ctx: ActorContext[O], msg: O, target: ReceiveTarget[I]
    ) -> Behavior[I]:
        transformed = self.matcher(msg)
        if transformed is None:
            return Behaviors.unhandled
        return await target(ctx, transformed)


@dataclass(frozen=True, slots=True)
class WithMdcBehaviorInterceptor[T](BehaviorInterceptor[T, T]):
    """Pekko's WithMdcBehaviorInterceptor: sets the MDC while the inner behavior starts and
    handles each message and signal."""

    static_mdc: Mapping[str, str]
    mdc_for_message: Callable[[T], Mapping[str, str]] | None = None
    intercept_message_class: InterceptMessageClass = object
    _around_backoff: ClassVar[bool] = True  # a restart starts the behavior and replays its stash

    async def around_start(self, ctx: ActorContext[T], target: PreStartTarget[T]) -> Behavior[T]:
        # when declaring we expect the outermost to win, so eliminate any with_mdc already in
        # the started stack
        token = current_mdc.set(self.static_mdc)
        try:
            return without_interceptor(await target.start(ctx), self)
        finally:
            current_mdc.reset(token)

    # in the normal case, a new with_mdc replaces the previous one
    def is_same(self, other: BehaviorInterceptor[Any, Any]) -> bool:
        return isinstance(other, WithMdcBehaviorInterceptor)

    async def around_receive(
        self, ctx: ActorContext[T], msg: T, target: ReceiveTarget[T]
    ) -> Behavior[T]:
        dynamic = NO_MDC if self.mdc_for_message is None else self.mdc_for_message(msg)
        token = current_mdc.set({**self.static_mdc, **dynamic} if dynamic else self.static_mdc)
        try:
            return await target(ctx, msg)
        finally:
            current_mdc.reset(token)

    async def around_signal(
        self, ctx: ActorContext[T], signal: Signal, target: SignalTarget[T]
    ) -> Behavior[T]:
        token = current_mdc.set(self.static_mdc)
        try:
            return await target(ctx, signal)
        finally:
            current_mdc.reset(token)
