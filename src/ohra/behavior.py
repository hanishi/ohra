"""Behaviors: values describing how an actor reacts to the next message.

Mirrors org.apache.pekko.actor.typed.scaladsl.Behaviors. A handler returns the
next behavior; returning ``Behaviors.same`` keeps the current one.
Handlers may be plain functions or coroutines.
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from collections import deque
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field, replace
from types import UnionType
from typing import TYPE_CHECKING, Any, ClassVar, Protocol, TypeAliasType, final, overload

from .signals import Signal
from .supervision import SupervisorStrategy

if TYPE_CHECKING:
    from .persistence import Store, _Persister  # pyright: ignore[reportPrivateUsage]
    from .cell import TimerScheduler
    from .context import ActorContext
    from .ref import ActorRef

type MaybeAwaitable[X] = X | Awaitable[X]
type InterceptMessageClass = type | UnionType | TypeAliasType | tuple[type, ...] | None


class Behavior[T]:
    """Base of all behaviors. T is the message type the actor accepts."""

    __slots__ = ()

    def _accepts(self, msg: T) -> None:  # pins T as contravariant, never called
        raise NotImplementedError


class _Same(Behavior[Any]):
    __slots__ = ()

    def __repr__(self) -> str:
        return "Behaviors.same"


class _Unhandled(Behavior[Any]):
    __slots__ = ()

    def __repr__(self) -> str:
        return "Behaviors.unhandled"


@dataclass(frozen=True, eq=False, slots=True)
class Stopped(Behavior[Any]):
    post_stop: Callable[[], None] | None = None


@dataclass(frozen=True, eq=False, slots=True)
class Setup[T](Behavior[T]):
    factory: Callable[[ActorContext[T]], MaybeAwaitable[Behavior[T]]]


@dataclass(frozen=True, eq=False, slots=True)
class Receive[T](Behavior[T]):
    on_message: Callable[[ActorContext[T], T], MaybeAwaitable[Behavior[T]]]
    on_signal: Callable[[ActorContext[T], Signal], MaybeAwaitable[Behavior[T]]] | None = None

    def receive_signal(
        self, handler: Callable[[ActorContext[T], Signal], MaybeAwaitable[Behavior[T]]]
    ) -> Receive[T]:
        return Receive(self.on_message, handler)


@dataclass(frozen=True, eq=False, slots=True)
class WithTimers[T](Behavior[T]):
    factory: Callable[[TimerScheduler[T]], MaybeAwaitable[Behavior[T]]]


@dataclass(frozen=True, eq=False, slots=True)
class Unstash[T](Behavior[T]):
    """Returned by StashBuffer.unstash_all and unstash: the runtime replays ``messages`` into
    ``behavior``.
    Persistence also uses it to hand over what it held during a store call: ``signals`` are
    delivered first, and ``stop_after`` stops the actor once the replay is done, as an
    ``after_pending`` stop would have."""

    messages: deque[T]
    behavior: Behavior[T]
    signals: tuple[Signal, ...] = ()
    stop_after: bool = False
    held: Held | None = None
    count: int | None = None  # replay at most this many (StashBuffer.unstash); None is all
    wrap: Callable[[Any], Any] | None = None  # applied to each user message replayed


class StoreAnswer:
    """Base of the messages a store call sends back to a persisted actor. Only a Holding takes
    them; one that arrives after its Holding is gone, from an earlier incarnation, is ignored."""

    __slots__ = ()


@dataclass(eq=False)
class Held:
    """What a Holding keeps until its store call answers: the stashed commands, the signals,
    whether an ``after_pending`` stop came (Pekko's receivedPoisonPill), whether the recovery
    itself failed, which supervision treats as a failing start, and the behavior it handed over
    to once the store answered, as the runtime started it, which a ``resume`` keeps."""

    stash: deque[Any]
    signals: list[Signal]
    poisoned: bool = False
    recovery_failed: bool = False
    answered: Any = None


@dataclass(frozen=True, eq=False, slots=True)
class Holding[T](Receive[T]):
    """A Receive waiting on a store: persistence's recovering and persisting states. PostStop and
    PreRestart go to ``visible``, the behavior the user's code had before the write (Pekko's
    visibleState), which the runtime fills in; an ``after_pending`` stop is delivered to it as
    ``POISON_PILL`` instead of stopping the actor, as Pekko's DurableStateBehavior handles a
    PoisonPill."""

    visible: Behavior[T] | None = None
    held: Held = field(default_factory=lambda: Held(deque(), []))


class _PoisonPill:
    __slots__ = ()

    def __repr__(self) -> str:
        return "POISON_PILL"


POISON_PILL: Any = _PoisonPill()


class StashOverflowError(Exception):
    """Raised by StashBuffer.stash when the buffer is full."""


class StashBuffer[T]:
    """Pekko's StashBuffer. Create one with ``Behaviors.with_stash``."""

    __slots__ = ("_capacity", "_messages")

    def __init__(self, capacity: int) -> None:
        self._capacity = capacity
        self._messages: deque[T] = deque()

    @property
    def size(self) -> int:
        return len(self._messages)

    @property
    def is_empty(self) -> bool:
        return not self._messages

    @property
    def is_full(self) -> bool:
        return len(self._messages) >= self._capacity

    def stash(self, msg: T) -> None:
        if self.is_full:
            raise StashOverflowError(f"stash buffer is full ({self._capacity})")
        self._messages.append(msg)

    def foreach(self, f: Callable[[T], None]) -> None:
        """Apply ``f`` to each stashed message, in order, leaving them stashed."""
        for msg in self._messages:
            f(msg)

    def unstash_all(self, behavior: Behavior[T]) -> Behavior[T]:
        """Process the stashed messages, in order, with ``behavior`` before any new message.

        Messages stashed during the replay stay in the buffer. With nothing stashed, the
        actor just becomes ``behavior``."""
        return Unstash(self._messages, behavior)

    def unstash(
        self, behavior: Behavior[T], number_of_messages: int, wrap: Callable[[T], T]
    ) -> Behavior[T]:
        """Like ``unstash_all``, but process at most ``number_of_messages`` from the head,
        each passed through ``wrap`` first. The rest stay stashed. With nothing
        stashed, the actor just becomes ``behavior``, as with ``unstash_all``."""
        count = min(number_of_messages, len(self._messages))  # fixed now, as in Pekko
        return Unstash(self._messages, behavior, count=count, wrap=wrap)

    def clear(self) -> None:
        """Drop every stashed message."""
        self._messages.clear()


@dataclass(frozen=True, eq=False, slots=True)
class Supervised[T](Behavior[T]):
    """Template: the runtime wraps it in a supervisor when the actor starts."""

    initial: Behavior[T]
    strategy: SupervisorStrategy
    exc_type: type[Exception] = Exception


class PreStartTarget[T](Protocol):
    """Pekko's ``BehaviorInterceptor.PreStartTarget``: ``await target.start(ctx)`` starts the
    next behavior in the stack. Not for user extension."""

    async def start(self, ctx: ActorContext[Any], /) -> Behavior[T]: ...


class ReceiveTarget[T](Protocol):
    """Pekko's ``BehaviorInterceptor.ReceiveTarget``: ``await target(ctx, msg)`` passes the
    message on to the next behavior in the stack. Not for user extension."""

    async def __call__(self, ctx: ActorContext[Any], msg: T, /) -> Behavior[T]: ...


class SignalTarget[T](Protocol):
    """Pekko's ``BehaviorInterceptor.SignalTarget``: ``await target(ctx, signal)`` passes the
    signal on to the next behavior in the stack. Not for user extension."""

    async def __call__(self, ctx: ActorContext[Any], signal: Signal, /) -> Behavior[T]: ...


class BehaviorInterceptor[O, I](ABC):
    """Pekko's BehaviorInterceptor: sees an inner ``Behavior[I]`` start and each message and
    signal it gets, as a ``Behavior[O]``. Wrap a behavior with ``Behaviors.intercept``.

    Only messages that are instances of ``intercept_message_class`` are intercepted (Pekko's
    ``ClassTag``); others, such as a private protocol, go to the inner behavior untouched. It is
    a class, a union (``A | B``), a ``type`` alias of one (``type Cmd = A | B``) or a tuple of
    classes; the runtime resolves it once, when it makes the interceptor. None intercepts no
    messages."""

    intercept_message_class: InterceptMessageClass = object
    # True if around_signal also gets a backoff's restart and reset, which are signals in Pekko.
    # Internal: ohra keeps them from users' interceptors, which could lose them.
    _around_backoff: ClassVar[bool] = False

    async def around_start(self, ctx: ActorContext[O], target: PreStartTarget[I]) -> Behavior[I]:
        """Intercept the actor's start; ``await target.start(ctx)`` starts the inner behavior.
        What it returns is the started behavior for the next message or signal."""
        return await target.start(ctx)

    @abstractmethod
    async def around_receive(
        self, ctx: ActorContext[O], msg: O, target: ReceiveTarget[I]
    ) -> Behavior[I]:
        """Intercept a message: pass it on with ``await target(ctx, msg)``, or return
        ``Behaviors.same`` without calling the target to filter it out."""

    async def around_signal(
        self, ctx: ActorContext[O], signal: Signal, target: SignalTarget[I]
    ) -> Behavior[I]:
        """Intercept a signal: pass it on with ``await target(ctx, signal)``."""
        return await target(ctx, signal)

    def is_same(self, other: BehaviorInterceptor[Any, Any]) -> bool:
        """True if ``other`` is logically this interceptor, so that only one of them stays in a
        behavior stack and recursive behaviors do not grow it. Identity by default."""
        return self is other


class BehaviorSignalInterceptor[I](BehaviorInterceptor[I, I]):
    """Pekko's BehaviorSignalInterceptor: intercepts signals only, never messages."""

    intercept_message_class = None

    @final
    async def around_receive(
        self, ctx: ActorContext[I], msg: I, target: ReceiveTarget[I]
    ) -> Behavior[I]:
        # by using None as intercept_message_class no messages will pass here
        cls = type(self)
        raise RuntimeError(
            f"Unexpected message in {cls.__module__}.{cls.__qualname__}, it should only "
            "intercept signals."
        )

    @abstractmethod
    async def around_signal(
        self, ctx: ActorContext[I], signal: Signal, target: SignalTarget[I]
    ) -> Behavior[I]: ...


@dataclass(frozen=True, eq=False, slots=True)
class Intercepted[O, I](Behavior[O]):
    """Template: the runtime makes an interceptor with ``factory`` each time it starts, as
    Pekko's ``InterceptorImpl.apply``, and wraps the started ``inner`` with it."""

    factory: Callable[[], BehaviorInterceptor[O, I]]
    inner: Behavior[I]


@dataclass(frozen=True, slots=True)
class LogOptions:
    """Pekko's LogOptions, for ``Behaviors.log_messages``: whether to log, the ``logging`` level
    to log at, and the logger, None for ``ohra.interceptors``."""

    enabled: bool = True
    level: int = logging.DEBUG
    logger: logging.Logger | None = None

    def with_enabled(self, enabled: bool) -> LogOptions:
        """User control whether messages are logged or not, such as from the application's
        configuration."""
        return replace(self, enabled=enabled)

    def with_level(self, level: int) -> LogOptions:
        return replace(self, level=level)

    def with_logger(self, logger: logging.Logger) -> LogOptions:
        return replace(self, logger=logger)


class _Decorator(Protocol):
    """Wraps a behavior of any message type."""

    def __call__[T](self, behavior: Behavior[T], /) -> Behavior[T]: ...


class _SuperviseBuilder[T]:
    __slots__ = ("_behavior",)

    def __init__(self, behavior: Behavior[T]) -> None:
        self._behavior = behavior

    def on_failure(
        self, strategy: SupervisorStrategy, exc_type: type[Exception] = Exception
    ) -> Behavior[T]:
        return Supervised(self._behavior, strategy, exc_type)


SAME: Behavior[Any] = _Same()
UNHANDLED: Behavior[Any] = _Unhandled()


def _unhandled_message(_ctx: Any, _msg: Any) -> Behavior[Any]:
    return UNHANDLED


def _ignore_message(_ctx: Any, _msg: Any) -> Behavior[Any]:
    return SAME


class Behaviors:
    """Factory namespace, named after the Scala DSL."""

    same: Behavior[Any] = SAME
    unhandled: Behavior[Any] = UNHANDLED
    empty: Behavior[Any] = Receive(_unhandled_message)
    ignore: Behavior[Any] = Receive(_ignore_message)

    @staticmethod
    def stopped(post_stop: Callable[[], None] | None = None) -> Behavior[Any]:
        return Stopped(post_stop)

    @staticmethod
    def setup[T](factory: Callable[[ActorContext[T]], MaybeAwaitable[Behavior[T]]]) -> Behavior[T]:
        return Setup(factory)

    @staticmethod
    def receive[T](
        handler: Callable[[ActorContext[T], T], MaybeAwaitable[Behavior[T]]],
    ) -> Receive[T]:
        return Receive(handler)

    @staticmethod
    def receive_signal[T](
        handler: Callable[[ActorContext[T], Signal], MaybeAwaitable[Behavior[T]]],
    ) -> Receive[T]:
        """Handle signals only; messages are unhandled."""
        return Receive(_unhandled_message, handler)

    @staticmethod
    def receive_message[T](handler: Callable[[T], MaybeAwaitable[Behavior[T]]]) -> Receive[T]:
        def on_message(_ctx: ActorContext[T], msg: T) -> MaybeAwaitable[Behavior[T]]:
            return handler(msg)

        return Receive(on_message)

    @staticmethod
    def intercept[O, I](
        factory: Callable[[], BehaviorInterceptor[O, I]],
    ) -> Callable[[Behavior[I]], Behavior[O]]:
        """Wrap a behavior with an interceptor: ``Behaviors.intercept(factory)(behavior)``.
        ``factory`` makes the interceptor each time the behavior starts; an interceptor that
        ``is_same`` as one already in the started stack is left out."""

        def wrap(behavior: Behavior[I]) -> Behavior[O]:
            return Intercepted(factory, behavior)

        return wrap

    @staticmethod
    def monitor[T](
        monitor: ActorRef[T], behavior: Behavior[T], message_class: InterceptMessageClass = object
    ) -> Behavior[T]:
        """Tell ``monitor`` each message, of ``message_class``, before ``behavior`` gets it.
        One monitor per ref stays in a behavior stack."""
        from .interceptors import MonitorInterceptor

        return Behaviors.intercept(lambda: MonitorInterceptor(monitor, message_class))(behavior)

    @staticmethod
    def log_messages[T](behavior: Behavior[T], opts: LogOptions = LogOptions()) -> Behavior[T]:
        """Log each message and signal to ``opts.logger``, at ``opts.level``, before
        ``behavior`` gets it. One ``log_messages`` with equal options stays in a behavior
        stack."""
        from .interceptors import LogMessagesInterceptor

        def make() -> BehaviorInterceptor[T, T]:
            return LogMessagesInterceptor(opts)

        return Behaviors.intercept(make)(behavior)

    @staticmethod
    def transform_messages[O, I](
        behavior: Behavior[I],
        matcher: Callable[[O], I | None],
        message_class: InterceptMessageClass = object,
    ) -> Behavior[O]:
        """Accept ``O`` messages, of ``message_class``, as ``behavior``'s ``I`` ones:
        ``matcher`` turns each into an ``I``, or returns None to leave it unhandled. Others go
        to ``behavior`` untouched. Only one matcher may be in a behavior stack: the same
        matcher again, as from a recursive behavior, collapses into one, and a different one
        fails the actor with ``RuntimeError``."""
        from .interceptors import TransformMessagesInterceptor

        def make() -> BehaviorInterceptor[O, I]:
            return TransformMessagesInterceptor(matcher, message_class)

        return Behaviors.intercept(make)(behavior)

    @overload
    @staticmethod
    def with_mdc(
        static_mdc: Mapping[str, str], *, message_class: InterceptMessageClass = object
    ) -> _Decorator: ...
    @overload
    @staticmethod
    def with_mdc[T](
        static_mdc: Mapping[str, str],
        mdc_for_message: Callable[[T], Mapping[str, str]],
        message_class: InterceptMessageClass = object,
    ) -> Callable[[Behavior[T]], Behavior[T]]: ...
    @overload
    @staticmethod
    def with_mdc[T](
        *,
        mdc_for_message: Callable[[T], Mapping[str, str]],
        message_class: InterceptMessageClass = object,
    ) -> Callable[[Behavior[T]], Behavior[T]]: ...
    @staticmethod
    def with_mdc(
        static_mdc: Mapping[str, str] | None = None,
        mdc_for_message: Callable[[Any], Mapping[str, str]] | None = None,
        message_class: InterceptMessageClass = object,
    ) -> Callable[[Behavior[Any]], Behavior[Any]]:
        """Put values on the log records made while a behavior starts and while it handles a
        message or signal: ``Behaviors.with_mdc({"service": "cart"}, tx_id)(behavior)``.
        ``static_mdc`` is on all of them, and ``mdc_for_message(msg)`` on those of a message, of
        ``message_class``. Add an ``MdcFilter`` to a logging handler to see them. Of two in a
        stack the outermost applies; one that a handler returns replaces the current one."""
        from .interceptors import WithMdcBehaviorInterceptor

        values = dict(static_mdc or {})

        def make() -> BehaviorInterceptor[Any, Any]:
            return WithMdcBehaviorInterceptor(values, mdc_for_message, message_class)

        return Behaviors.intercept(make)

    @staticmethod
    def supervise[T](behavior: Behavior[T]) -> _SuperviseBuilder[T]:
        return _SuperviseBuilder(behavior)

    @staticmethod
    def persisted[S](store: Store[S], stash_capacity: int = 4096) -> _Persister[S]:
        """Make a state-to-behavior factory persisted: ``@Behaviors.persisted(store)`` on ``def
        cart(items)``. Calling the factory writes the state before becoming; ``factory.recover(id,
        empty)`` starts it. Commands that arrive while the actor recovers or writes wait in an
        internal stash of ``stash_capacity``."""
        from .persistence import persisted

        return persisted(store, stash_capacity)

    @staticmethod
    def with_timers[T](
        factory: Callable[[TimerScheduler[T]], MaybeAwaitable[Behavior[T]]],
    ) -> Behavior[T]:
        """Give the behavior access to the actor's timers. All timers are cancelled on restart."""
        return WithTimers(factory)

    @staticmethod
    def with_stash[T](
        capacity: int, factory: Callable[[StashBuffer[T]], MaybeAwaitable[Behavior[T]]]
    ) -> Behavior[T]:
        """Give the behavior a fresh StashBuffer per incarnation."""
        return Setup(lambda _ctx: factory(StashBuffer(capacity)))
