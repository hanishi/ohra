"""Pekko's interceptors behind the ``Behaviors`` combinators (``InterceptorImpl.scala``):
``MonitorInterceptor`` and ``TransformMessagesInterceptor``. Internal, as Pekko's are
``private[pekko]``: use ``Behaviors.monitor`` and ``Behaviors.transform_messages``.

They live here, not in ``behavior.py``, as they need remoting's ``tell_or_drop``, which
``behavior.py`` cannot import; ``Behaviors`` imports this module when it is first used.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from .behavior import (
    Behavior,
    BehaviorInterceptor,
    Behaviors,
    InterceptMessageClass,
    ReceiveTarget,
)
from .context import ActorContext
from .ref import ActorRef
from .remote.remoting import tell_or_drop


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
