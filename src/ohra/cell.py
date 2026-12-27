"""ActorCell: the runtime behind one actor.

One asyncio task per actor runs the message loop. System messages (stop, watch,
death notifications, backoff timers) always go before user messages, as in Pekko.
A handler that awaits keeps the actor busy: messages are processed strictly one
at a time, including across awaits inside the handler.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import itertools
import logging
import random
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from types import UnionType
from typing import TYPE_CHECKING, Any, TypeAliasType, Union, cast, get_args, get_origin

from .behavior import (
    SAME,
    UNHANDLED,
    POISON_PILL,
    Behavior,
    BehaviorInterceptor,
    Held,
    Holding,
    Intercepted,
    MaybeAwaitable,
    Receive,
    Setup,
    Stopped,
    StoreAnswer,
    Supervised,
    Unstash,
    WithTimers,
)
from .context import ActorContext
from .mailbox import MailboxOverflowError, MailboxSelector
from .mdc import NO_MDC, current_mdc
from .eventstream import AddressTerminated
from .ref import ActorRef, FunctionRef, LocalRef, PromiseRef, new_uid
from .result import Failure, Success, Try
from .routers import PoolRouter
from .scheduler import Cancellable
from .signals import ChildFailed, DeathPactError, PostStop, PreRestart, Signal, Terminated
from .supervision import Backoff, Restart, Resume, Stop

if TYPE_CHECKING:
    from .remote.remoting import Address
    from .remote.sysmsg import SystemMessage
    from .system import ActorSystem


# --- internal messages ----------------------------------------------------------


class _StopMsg:
    __slots__ = ()


_STOP = _StopMsg()


@dataclass(frozen=True, slots=True)
class NamedWatcher:
    """A watcher on another node, its remote watcher, with the name its ``Watch`` gave the
    watchee: ``path#uid``, or the plain path. The ``DeathWatchNotification`` names the actor the
    same way, so the watching node matches it to the ref it watched, and an ``Unwatch`` by one
    name leaves a watch by the other."""

    ref: ActorRef[Any]
    name: ActorRef[Any]


type Watcher = ActorCell[Any] | NamedWatcher | ActorRef[Any]
"""A watcher of an actor: a local actor's cell, a remote watcher with the name it watched by, or,
for an ask ref, a ref on another node."""


@dataclass(frozen=True, slots=True)
class _Watch:
    """Pekko's ``Watch(watchee, watcher)``: ``watchee`` is this actor's own ref or one of its
    function refs."""

    watcher: Watcher
    watchee: ActorRef[Any]


@dataclass(frozen=True, slots=True)
class _Unwatch:
    watcher: Watcher
    watchee: ActorRef[Any]


@dataclass(frozen=True, slots=True)
class _DeathNotify:
    """Pekko's ``DeathWatchNotification``: ``ref`` stopped. ``cell`` is the actor that stopped when
    ``ref`` is its own ref (a parent's bookkeeping and ``ChildFailed`` need it), else None.
    ``existence_confirmed`` is false when ``ref`` never existed or was gone already, and
    ``address_terminated`` true when its node was judged dead, as Pekko's flags."""

    ref: ActorRef[Any]
    cell: ActorCell[Any] | None
    failure: BaseException | None
    existence_confirmed: bool = True
    address_terminated: bool = False


@dataclass(frozen=True, slots=True)
class _TerminatedQueued:
    """Pekko's ``self.tell(Terminated(...))`` in ``watchedActorTerminated``: the death of
    ``ref``, queued behind the messages already in the mailbox. ``signal`` is what it delivers
    unless the watch had a termination message. It takes no capacity and is never dropped."""

    ref: ActorRef[Any]
    signal: Terminated


@dataclass(frozen=True, slots=True)
class _RemoveFunctionRef:
    """Pekko's ``removeFunctionRef``: ``ref``, one of this actor's function refs, stops."""

    ref: FunctionRef[Any]


@dataclass(frozen=True, slots=True)
class _Adapted:
    thunk: Callable[[], object]  # returns the message, or _DROP to skip it
    sent: object  # what was told to the adapter or timer: a dead letter carries it


def _sent(msg: object) -> object:
    """The message as it was sent. A dead letter shows it, not the wrapper, so the event stream
    recognizes its own events coming back through an adapter."""
    return msg.sent if isinstance(msg, _Adapted) else msg


_DROP = object()
_NOT_WATCHED = object()
_POISON = object()  # a user-queue stop: processed in order, after the messages ahead of it


def _takes_capacity(msg: object) -> bool:
    """False for a queued stop or death: not a message, and not counted by a bounded mailbox."""
    return msg is not _POISON and not isinstance(msg, _TerminatedQueued)


@dataclass(frozen=True, slots=True, eq=False)
class _BackoffRestart(Signal):
    token: object


@dataclass(frozen=True, slots=True, eq=False)
class _ResetRestartCount(Signal):
    """Pekko's ResetRestartCount: sent ``reset_after`` once a backoff restart completes. It resets
    the count only if no failure came since, so a restart that fails at once never resets it."""

    token: object
    current: int


# --- runtime supervisor -----------------------------------------------------------


@dataclass(eq=False)
class _Supervisor[T](Behavior[T]):
    """Per-incarnation wrapper created when a Supervised template starts."""

    template: Supervised[T]
    inner: Behavior[T] | None = None  # None while waiting for a backoff restart
    restarts: deque[float] = field(default_factory=lambda: deque[float]())
    attempt: int = 0
    stash: deque[Any] | None = None
    token: object = field(default_factory=object)
    # what a failed store call held, until _carry has handed it over: apart from ``stash``, as it
    # goes below the new incarnation's interceptors
    held: Held | None = None


@dataclass(frozen=True, eq=False, slots=True)
class _Interceptor[O, I](Behavior[O]):
    """Pekko's InterceptorImpl: an interceptor and the started behavior it wraps. Created when an
    Intercepted template starts, and again, with the new inner, each time the inner changes."""

    interceptor: BehaviorInterceptor[O, I]
    inner: Behavior[I]
    # the interceptor's intercept_message_class, as isinstance takes it: resolved once, when the
    # interceptor is made, and kept here, since the interceptor may be immutable
    classes: type | tuple[Any, ...] | None


@dataclass(frozen=True, eq=False, slots=True)
class _Target:
    """Pekko's PreStartTarget, ReceiveTarget and SignalTarget on ``inner``: the cell's own start,
    receive and signal. They return ``SAME`` and ``UNHANDLED`` as the inner behavior did."""

    cell: ActorCell[Any]
    inner: Behavior[Any]
    signal: bool = False
    visible: Behavior[Any] | None = None  # for a Holding the start reaches, see _start

    async def start(self, ctx: ActorContext[Any], /) -> Behavior[Any]:
        return await self.cell._start(self.inner, self.visible)  # pyright: ignore[reportPrivateUsage]

    async def __call__(self, ctx: ActorContext[Any], item: Any, /) -> Behavior[Any]:
        if self.signal:
            return await self.cell._on_signal(self.inner, item)  # pyright: ignore[reportPrivateUsage]
        return await self.cell._receive(self.inner, item)  # pyright: ignore[reportPrivateUsage]


def _internal(item: object) -> bool:
    """ohra's own traffic, which no interceptor sees: a store's answers, the poison pill to a
    Holding, and the backoff signals for a supervisor further in (these only with_mdc gets)."""
    return (
        isinstance(item, (StoreAnswer, _BackoffRestart, _ResetRestartCount)) or item is POISON_PILL
    )


def _classes(c: Any) -> tuple[Any, ...]:
    """An ``intercept_message_class`` as ``isinstance`` takes it: ``type`` aliases, unions and
    tuples, nested in any way, become one tuple of classes."""
    if isinstance(c, TypeAliasType):
        return _classes(c.__value__)
    if isinstance(c, tuple):
        return tuple(x for a in cast(tuple[Any, ...], c) for x in _classes(a))
    if isinstance(c, UnionType) or get_origin(c) is Union:
        return tuple(x for a in get_args(c) for x in _classes(a))
    return (c,)


def _in_stack(b: Behavior[Any] | None, interceptor: BehaviorInterceptor[Any, Any]) -> bool:
    """Pekko's ``Behavior.existsInStack`` for an interceptor ``is_same`` as ``interceptor``,
    through interceptors and supervisors (Pekko's supervisor is an interceptor)."""
    while True:
        if isinstance(b, _Interceptor):
            w = cast(_Interceptor[Any, Any], b)
            if interceptor.is_same(w.interceptor):
                return True
            b = w.inner
        elif isinstance(b, _Supervisor):
            b = b.inner
        else:
            return False


def without_interceptor(
    b: Behavior[Any], interceptor: BehaviorInterceptor[Any, Any]
) -> Behavior[Any]:
    """The ``loop`` in Pekko's ``WithMdcBehaviorInterceptor.aroundStart``: a started behavior
    without the interceptors that are ``is_same`` as ``interceptor``, through interceptors and
    supervisors. A supervisor changes in place, and its restart starts its template again."""
    if isinstance(b, _Interceptor):
        w = cast(_Interceptor[Any, Any], b)
        inner = without_interceptor(w.inner, interceptor)
        if w.interceptor.is_same(interceptor):
            return inner
        return w if inner is w.inner else _Interceptor(w.interceptor, inner, w.classes)
    if isinstance(b, _Supervisor) and b.inner is not None:
        b.inner = without_interceptor(b.inner, interceptor)
    return b


def _wrap[O, I](
    interceptor: BehaviorInterceptor[O, I],
    started: Behavior[I],
    classes: type | tuple[Any, ...] | None,
) -> Behavior[O]:
    """Pekko's ``InterceptorImpl.deduplicate`` on a started behavior: a stopped one unwraps, and
    one with the same interceptor further in is not wrapped again."""
    if isinstance(started, Stopped) or _in_stack(started, interceptor):
        return cast(Behavior[O], started)
    return _Interceptor(interceptor, started, classes)


# --- timers -------------------------------------------------------------------------


class TimerScheduler[T]:
    """Pekko's TimerScheduler, reached as ``ctx.timers`` or through ``Behaviors.with_timers``.

    A timer message is validated when it is dequeued, so a message from a timer that
    was cancelled or restarted while it sat in the mailbox is dropped. Starting a timer
    with a key that is in use cancels the previous timer. All timers are cancelled when
    the actor restarts or stops.
    """

    __slots__ = ("_cell", "_active", "_handles")

    def __init__(self, cell: ActorCell[T]) -> None:
        self._cell = cell
        self._active: dict[object, object] = {}  # key -> generation token
        self._handles: dict[object, Cancellable] = {}

    def start_single_timer(self, key: object, msg: T, delay: float) -> None:
        self._start(key, msg, delay, None)

    def start_timer_with_fixed_delay(
        self, key: object, msg: T, delay: float, initial_delay: float | None = None
    ) -> None:
        self._start(key, msg, delay if initial_delay is None else initial_delay, delay)

    def is_timer_active(self, key: object) -> bool:
        return key in self._active

    def cancel(self, key: object) -> None:
        if self._active.pop(key, None) is not None:
            handle = self._handles.pop(key, None)
            if handle is not None:
                handle.cancel()

    def cancel_all(self) -> None:
        for key in list(self._active):
            self.cancel(key)

    def _start(self, key: object, msg: T, delay: float, interval: float | None) -> None:
        self.cancel(key)
        if self._cell.stopping:  # from PostStop: the timers are cancelled already
            return
        self._active[key] = token = object()
        scheduler = self._cell.system.scheduler

        def deliver() -> object:
            if self._active.get(key) is not token:
                return _DROP
            if interval is None:
                del self._active[key]
            return msg

        fired = False

        def fire() -> None:
            nonlocal fired
            fired = True
            if interval is None:
                self._handles.pop(key, None)
            self._cell.send_adapted(deliver, msg)

        if interval is None:
            handle = scheduler.schedule_once(delay, fire)
            if not fired:  # a scheduler may run a zero delay inside schedule_once
                self._handles[key] = handle
        else:
            self._handles[key] = scheduler.schedule_with_fixed_delay(delay, interval, fire)


async def _call[X](fn: Callable[..., MaybeAwaitable[X]], *args: Any) -> X:
    r = fn(*args)
    if inspect.isawaitable(r):
        return await cast(Awaitable[X], r)
    return r


def _close(awaitable: Awaitable[Any]) -> None:
    """End work that will not be awaited: close a coroutine, cancel a future."""
    if inspect.iscoroutine(awaitable):
        awaitable.close()
    elif isinstance(awaitable, asyncio.Future):
        awaitable.cancel()  # a failed one: marks its exception retrieved


def _uncovered(b: Behavior[Any] | None) -> Behavior[Any] | None:
    """``b`` under any interceptors around it. Supervision and persistence look through them:
    a Holding or a backoff under an interceptor works as it does without one."""
    while isinstance(b, _Interceptor):
        b = cast(_Interceptor[Any, Any], b).inner
    return b


def _held_by(b: Behavior[Any] | None) -> Holding[Any] | None:
    """The Holding under any supervisors and interceptors, if the behavior is waiting on a
    store."""
    b = _uncovered(b)
    while isinstance(b, _Supervisor):
        b = _uncovered(b.inner)
    return b if isinstance(b, Holding) else None


def _held_in(b: Behavior[Any] | None) -> Held | None:
    """What a store call held, wherever it is now: with a supervisor that has not handed it over
    yet, or in the Holding under them."""
    b = _uncovered(b)
    while isinstance(b, _Supervisor):
        if b.held is not None:
            return b.held
        b = _uncovered(b.inner)
    return b.held if isinstance(b, Holding) else None


def _rewrap[T](sup: _Supervisor[T], b: Behavior[T]) -> Behavior[T]:
    """``b`` under ``sup``, as Pekko's InterceptorImpl.deduplicate: if ``b`` already has a
    supervisor for the same exception type, that one replaces ``sup``, with fresh counts. The
    search goes through interceptors, as Pekko's goes through its interceptor stack."""
    if isinstance(b, Stopped):
        return b
    inner: Behavior[Any] | None = b
    if isinstance(inner, _Interceptor):  # no call on the plain path
        inner = _uncovered(cast(Behavior[Any], inner))
    while isinstance(inner, _Supervisor):
        if inner.template.exc_type is sup.template.exc_type:
            return b
        inner = _uncovered(inner.inner)
    sup.inner = b
    return sup


def _backing_off(b: Behavior[Any] | None) -> _Supervisor[Any] | None:
    """The supervisor waiting out a backoff, if any: it stashes what arrives until the restart."""
    b = _uncovered(b)
    while isinstance(b, _Supervisor):
        if b.inner is None:
            return b
        b = _uncovered(b.inner)
    return None


_STOPPED: Behavior[Any] = Stopped()


class _Window:
    """One unstash being replayed: ``remaining`` of its count (Pekko's ``take(min(n, size))``,
    fixed when it opens) and the ``wrap`` it passes each message through."""

    __slots__ = ("count", "remaining", "wrap")

    def __init__(
        self, msgs: deque[Any], count: int | None, wrap: Callable[[Any], Any] | None
    ) -> None:
        self.remaining = len(msgs) if count is None else min(count, len(msgs))
        self.count = count
        self.wrap = wrap


@dataclass(eq=False, slots=True)
class _Replay:
    """A replay in progress on ``msgs``: its windows, innermost last."""

    msgs: deque[Any]
    windows: list[_Window]


class ActorCell[T]:
    def __init__(
        self,
        system: ActorSystem[Any],
        parent: ActorCell[Any] | None,
        name: str,
        path: str,
        behavior: Behavior[T],
        mailbox: MailboxSelector = MailboxSelector(),
    ) -> None:
        self.system = system
        self.parent = parent
        self.name = name
        self.path = path
        self.uid = new_uid()
        """Pekko's ``path.uid``: tells this actor from a later one at the same path."""
        self.mailbox = mailbox
        self.ref: LocalRef[T] = LocalRef(self)
        self.ctx: ActorContext[T] = ActorContext(self)
        self.log = logging.getLogger("ohra.actor." + path.split("://", 1)[-1].replace("/", "."))
        loop = asyncio.get_running_loop()
        self.done: asyncio.Future[None] = loop.create_future()
        self.children: dict[str, ActorCell[Any]] = {}
        # Pekko's functionRefs: message adapters and stage actors, children of this actor that live
        # until it stops or removes them
        self.function_refs: dict[str, FunctionRef[Any]] = {}
        self._function_ref_names = itertools.count()
        # Pekko's DeathWatch: what this actor watches, by ref, with its termination message
        self.watching: dict[ActorRef[Any], tuple[T] | None] = {}
        # Pekko's terminatedQueued: a death queued as a _TerminatedQueued, with the watch's
        # termination message; unwatch removes it, so the queued one is dropped
        self._terminated_queued: dict[ActorRef[Any], tuple[T] | None] = {}
        # who watches this actor's own ref and each of its function refs
        self.watched_by: dict[ActorRef[Any], set[Watcher]] = {}
        self.failure: BaseException | None = None
        self.stopping = False
        self.terminated = False
        # a _POISON sits in _user: it takes no capacity and is never evicted
        self._poisoned = False
        self._queued_terminations = 0  # the _TerminatedQueued in _user, outside the capacity too
        # the replays in progress, innermost last; see _replay
        self._replays: list[_Replay | None] = []
        self._initial = behavior
        self._behavior: Behavior[T] = behavior
        self._last_live: Behavior[T] | None = None
        # created on the first system message; most actors never get one
        self._sys: deque[object] | None = None
        self._user: deque[object] = deque()
        self._waiter: asyncio.Future[None] | None = None  # set while the loop is idle in _run
        self._space: deque[asyncio.Future[None]] | None = None  # senders parked in offer()
        self._tasks: set[asyncio.Task[None]] = set()
        self._timers: dict[object, Cancellable] = {}
        self.timers: TimerScheduler[T] = TimerScheduler(self)
        self._anon = itertools.count()
        self._task = loop.create_task(self._run(), name=path)

    # --- mailbox -----------------------------------------------------------------

    def send_user(self, msg: object) -> None:
        if self.stopping:
            self.system.dead_letter(_sent(msg), self.ref)
            return
        cap = self.mailbox.capacity
        if cap is not None and self._occupancy() >= cap:
            match self.mailbox.overflow:
                case "drop_new":
                    self.system.dead_letter(_sent(msg), self.ref)
                    return
                case "drop_old":
                    # the oldest real message goes; a pending stop or a queued death stays
                    i = next(i for i, m in enumerate(self._user) if _takes_capacity(m))
                    victim = self._user[i]
                    del self._user[i]
                    self.system.dead_letter(_sent(victim), self.ref)
                case "fail":
                    raise MailboxOverflowError(f"mailbox of {self.path} is full ({cap})")
        self._user.append(msg)
        self._wake()

    def _occupancy(self) -> int:
        return len(self._user) - self._poisoned - self._queued_terminations

    def send_adapted(self, thunk: Callable[[], object], sent: object) -> None:
        self.send_user(_Adapted(thunk, sent))

    async def offer(self, msg: object) -> None:
        """Enqueue, waiting for room while a bounded mailbox is full. FIFO among waiters."""
        cap = self.mailbox.capacity
        granted = False
        while not self.stopping and cap is not None and self._occupancy() >= cap:
            if self._space is None:
                self._space = deque()
            slot = asyncio.get_running_loop().create_future()
            # A sender that was granted a slot and lost it to a tell keeps its place at the front.
            (self._space.appendleft if granted else self._space.append)(slot)
            try:
                await slot
            except asyncio.CancelledError:
                if slot.done() and not slot.cancelled():
                    self._release_slot()  # the grant must not die with this sender
                else:
                    with contextlib.suppress(ValueError):
                        self._space.remove(slot)
                raise
            granted = True
        if self.stopping:
            self.system.dead_letter(msg, self.ref)
            return
        self._user.append(msg)
        self._wake()

    def _release_slot(self) -> None:
        """A message left the mailbox: let the longest-waiting offer() try again."""
        while self._space:
            slot = self._space.popleft()
            if not slot.done():
                slot.set_result(None)
                return

    def send_sys(self, msg: object) -> None:
        if self.terminated:
            if isinstance(msg, _Watch):  # watching a dead actor: notify right away
                note = self._death_notify(msg.watchee)
                # a stopped FunctionRef confirms it existed (Pekko's addWatcher); a dead actor
                # does not (Pekko's DeadLetterMailbox)
                confirmed = isinstance(msg.watchee, FunctionRef)
                notify_watcher(msg.watcher, replace(note, existence_confirmed=confirmed))
            return
        if self._sys is None:
            self._sys = deque()
        self._sys.append(msg)
        self._wake()

    @property
    def is_idle(self) -> bool:
        """Stopped, or waiting for a message with nothing in its mailbox: what
        ``ManualTime`` waits for before it moves the clock."""
        if self.terminated:
            return True
        w = self._waiter
        return w is not None and not w.done() and not self._user and not self._sys

    def _wake(self) -> None:
        w = self._waiter
        if w is not None and not w.done():
            w.set_result(None)

    # --- children / watch / pipe ---------------------------------------------------

    def spawn_child[U](
        self, behavior: Behavior[U], name: str | None, mailbox: MailboxSelector | None
    ) -> ActorCell[U]:
        if self.stopping:
            raise RuntimeError(f"{self.path} is stopping; cannot spawn children")
        if name is None:
            name = f"${next(self._anon)}"
        elif not name or "/" in name or "#" in name or name.startswith("$"):
            raise ValueError(f"invalid actor name {name!r}")
        if name in self.children:
            raise ValueError(f"{self.path} already has a child named {name!r}")
        child = ActorCell(
            self.system, self, name, f"{self.path}/{name}", behavior, mailbox or MailboxSelector()
        )
        self.children[name] = child
        return child

    def add_function_ref(self, fn: Callable[[Any], None], name: str = "") -> FunctionRef[Any]:
        """Pekko's ``Children.addFunctionRef``: a ref at ``<path>/$$<n>`` (``$$<n>-<name>``) with
        a uid of its own, resolvable by path, that lives until this actor stops or removes it."""
        n = next(self._function_ref_names)
        child_name = f"$${n}-{name}" if name else f"$${n}"
        ref: FunctionRef[Any] = FunctionRef(
            f"{self.path}/{child_name}", fn, owner=self, uid=new_uid()
        )
        self.function_refs[child_name] = ref
        return ref

    def remove_function_ref(self, ref: FunctionRef[Any]) -> None:
        """Pekko's ``Children.removeFunctionRef``: ``ref`` stops, its watchers get ``Terminated``
        and a later watch is answered at once, as Pekko's ``FunctionRef.stop``. A system message,
        so a watch sent before it is answered after it."""
        ref.stop()
        self.send_sys(_RemoveFunctionRef(ref))

    def stop_child(self, ref: ActorRef[Any], after_pending: bool = False) -> None:
        cell = _cell_of(ref)
        if cell is self:
            raise ValueError("an actor stops itself by returning Behaviors.stopped")
        if self.children.get(cell.name) is not cell:
            if cell.parent is self:
                return  # a child that already stopped, as Pekko's ActorContextAdapter.stop
            raise ValueError(f"{ref.path} is not a child of {self.path}")
        if after_pending:
            if not cell.stopping and not cell._poisoned:
                cell._poisoned = True
                cell._user.append(_POISON)  # outside the capacity: a stop must not be dropped
                cell._wake()
        else:
            cell.send_sys(_STOP)

    def watch(self, ref: ActorRef[Any], custom: tuple[T] | None) -> None:
        """Pekko's ``DeathWatch.watch``/``watchWith``, per ref: an actor, one of its function
        refs, or a ref to no actor (``EmptyLocalActorRef``), which answers at once."""
        from .remote.remoting import EmptyLocalActorRef, RemoteRef  # remoting imports this module

        if ref == self.ref:
            return
        if ref in self.watching:  # Pekko's DeathWatch.checkWatchingSame
            if self.watching[ref] != custom:
                raise RuntimeError(
                    f"watch of {ref.path} by {self.path}: termination message was not "
                    f"overwritten from {self.watching[ref]!r} to {custom!r}; unwatch first to "
                    "use another"
                )
            return
        if isinstance(ref, EmptyLocalActorRef):  # Pekko's EmptyLocalActorRef answers Watch
            self.watching[ref] = custom
            self.send_sys(_DeathNotify(ref, None, None, existence_confirmed=False))
            return
        if isinstance(ref, PromiseRef):  # Pekko's PromiseActorRef: Terminated when the ask ends
            self.watching[ref] = custom
            if ref.ended:
                self.send_sys(_DeathNotify(ref, None, None))
            else:
                ref.add_watcher(self)
            return
        if isinstance(ref, RemoteRef):  # Pekko's RemoteActorRef: to the remote watcher
            from .remote.sysmsg import Watch

            self.watching[ref] = custom
            self._maintain_address_terminated_subscription()
            send_system_message(ref, Watch(ref, self.ref))
            return
        other = _cell_of(ref)
        self.watching[ref] = custom
        other.send_sys(_Watch(self, ref))

    def unwatch(self, ref: ActorRef[Any]) -> None:
        from .remote.remoting import RemoteRef  # remoting imports this module
        from .remote.sysmsg import Unwatch

        was_watching = self.watching.pop(ref, _NOT_WATCHED) is not _NOT_WATCHED
        self._terminated_queued.pop(ref, None)  # a death queued already is dropped
        if isinstance(ref, PromiseRef):
            ref.remove_watcher(self)
        elif isinstance(ref, RemoteRef):
            if was_watching:
                send_system_message(ref, Unwatch(ref, self.ref))
                self._maintain_address_terminated_subscription()
        elif is_local_actor(ref):
            _cell_of(ref).send_sys(_Unwatch(self, ref))

    def _unwatch_watched(self) -> None:
        """Pekko's ``unwatchWatchedActors``: a stopping actor leaves the books of what it
        watches, so they do not keep it as a watcher."""
        from .remote.remoting import RemoteRef  # remoting imports this module
        from .remote.sysmsg import Unwatch

        for ref in self.watching:
            if isinstance(ref, PromiseRef):
                ref.remove_watcher(self)
            elif isinstance(ref, RemoteRef):
                send_system_message(ref, Unwatch(ref, self.ref))
            elif is_local_actor(ref):
                _cell_of(ref).send_sys(_Unwatch(self, ref))
        self.watching.clear()
        self._terminated_queued.clear()
        self._queued_terminations = 0  # _finish has emptied _user already

    def _maintain_address_terminated_subscription(self) -> None:
        """Pekko's ``maintainAddressTerminatedSubscription``: subscribed to the system's
        AddressTerminatedTopic exactly while this actor watches a remote ref or is watched by
        one. Called after each change that involves a remote ref."""
        from .remote.remoting import RemoteRef  # remoting imports this module

        topic = self.system.address_terminated_topic
        if not self.terminated and (
            any(isinstance(r, RemoteRef) for r in self.watching)
            or any(not isinstance(w, ActorCell) for ws in self.watched_by.values() for w in ws)
        ):
            topic.subscribe(self)
        else:
            topic.unsubscribe(self)

    def _address_terminated(self, address: Address) -> None:
        """Pekko's ``addressTerminated``: the node at ``address`` is dead, so its watchers are
        forgotten and each watched actor there is reported terminated."""
        from .remote.remoting import RemoteRef  # remoting imports this module

        for watchee, watchers in list(self.watched_by.items()):
            watchers -= {
                w
                for w in watchers
                if isinstance(w, NamedWatcher)
                and isinstance(w.ref, RemoteRef)
                and w.ref.address == address
            }
            if not watchers:
                del self.watched_by[watchee]
        for ref in self.watching:
            if isinstance(ref, RemoteRef) and ref.address == address:
                self.send_sys(
                    _DeathNotify(
                        ref, None, None, existence_confirmed=False, address_terminated=True
                    )
                )
        self._maintain_address_terminated_subscription()

    def _function_ref(self, ref: ActorRef[Any]) -> FunctionRef[Any] | None:
        """The function ref of this actor named as ``ref``'s last path element: a stream
        supervisor owns one per live ``ActorSource``, so a lookup, not a scan."""
        return self.function_refs.get(ref.path.rsplit("/", 1)[1])

    def _stop_function_ref(self, ref: FunctionRef[Any]) -> None:
        """Pekko's ``FunctionRef.stop``: its watchers are told, the remote ones first."""
        del self.function_refs[ref.path.rsplit("/", 1)[1]]
        watchers = self.watched_by.pop(ref, set())
        self._tell_watchers(ref, watchers)
        if not all(isinstance(w, ActorCell) for w in watchers):
            self._maintain_address_terminated_subscription()

    def _tell_watchers(self, watchee: ActorRef[Any], watchers: set[Watcher]) -> None:
        """Pekko's ``sendTerminated``: ``watchee`` stopped; its remote watchers are told first,
        then the local ones."""
        note = self._death_notify(watchee)
        for local in (False, True):
            for w in watchers:
                if isinstance(w, ActorCell) == local:
                    notify_watcher(w, note)

    def _death_notify(self, ref: ActorRef[Any]) -> _DeathNotify:
        """The notification for ``ref``, this actor's own ref or one of its function refs."""
        if ref is self.ref:
            return _DeathNotify(ref, self, self.failure)
        return _DeathNotify(ref, None, None)

    def pipe_to_self[R](self, awaitable: Awaitable[R], adapt: Callable[[Try[R]], T]) -> None:
        if self.stopping:  # from PostStop: its work in flight is cancelled already, so is this
            _close(awaitable)
            return

        async def run() -> None:
            result: Try[R]
            try:
                result = Success(await awaitable)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                result = Failure(e)
            self.send_adapted(lambda: adapt(result), result)

        def settle(task: asyncio.Task[None]) -> None:
            self._tasks.discard(task)
            if task.cancelled():  # perhaps before run() reached its await: end the work too
                _close(awaitable)

        task = asyncio.get_running_loop().create_task(run(), name=f"{self.path}/$pipe")
        self._tasks.add(task)
        task.add_done_callback(settle)

    # --- message loop ----------------------------------------------------------------

    async def _run(self) -> None:
        current_mdc.set(NO_MDC)  # not the one of the message this actor was spawned under
        try:
            self._set(await self._start(self._initial))
            while not isinstance(self._behavior, Stopped):
                if self._sys:
                    await self._system_message(self._sys.popleft())
                elif self._user:
                    msg = self._user.popleft()
                    if isinstance(msg, _TerminatedQueued):
                        self._queued_terminations -= 1
                        await self._received_terminated(msg)
                        continue
                    self._release_slot()
                    if isinstance(msg, _Adapted):
                        try:
                            msg = msg.thunk()
                        except Exception:
                            self.log.exception("message adapter failed; message dropped")
                            continue
                        if msg is _DROP:
                            continue
                    if msg is _POISON:
                        self._poisoned = False
                        self._set(await self._poison(self._behavior))
                        continue
                    self._set(await self._deliver(self._behavior, msg))
                else:
                    self._waiter = asyncio.get_running_loop().create_future()
                    await self._waiter
                    self._waiter = None
        except asyncio.CancelledError:
            await self._finish()
            raise
        except Exception as e:
            self.failure = e
            self.log.error("actor failed and is stopping: %r", e, exc_info=e)
        await self._finish()

    def _set(self, b: Behavior[T]) -> None:
        self._behavior = b
        if not isinstance(b, Stopped):
            self._last_live = b

    async def _system_message(self, m: object) -> None:
        match m:
            case _StopMsg():
                self._behavior = _STOPPED
            case _Watch(watcher, watchee):
                # Pekko's addWatcher: the watchee is this actor or one of its function refs
                if watchee == self.ref or self._function_ref(watchee) == watchee:
                    self.watched_by.setdefault(watchee, set()).add(watcher)
                    if not isinstance(watcher, ActorCell):
                        self._maintain_address_terminated_subscription()
                elif isinstance(watchee, FunctionRef) and watchee.owner is self:
                    # a removed function ref: Pekko's FunctionRef.addWatcher once it has stopped
                    notify_watcher(watcher, self._death_notify(watchee))
                else:
                    self.log.warning(
                        "BUG: illegal Watch(%s,%s) for %s", watchee, watcher, self.ref
                    )
            case _Unwatch(watcher, watchee):
                watchers = self.watched_by.get(watchee)
                if watchers is not None:
                    watchers.discard(watcher)
                    if not watchers:
                        del self.watched_by[watchee]
                if not isinstance(watcher, ActorCell):
                    self._maintain_address_terminated_subscription()
            case _RemoveFunctionRef(ref):
                if self._function_ref(ref) is ref:
                    self._stop_function_ref(ref)
            case AddressTerminated(address):
                self._address_terminated(address)
            case _DeathNotify(ref, cell, failure):
                if cell is not None and self.children.get(cell.name) is cell:
                    del self.children[cell.name]
                if ref in self.watching:
                    custom = self.watching.pop(ref)
                    from .remote.remoting import RemoteRef  # remoting imports this module

                    if isinstance(ref, RemoteRef):  # Pekko's watchedActorTerminated
                        self._maintain_address_terminated_subscription()
                    # Pekko's isTerminating, mirrored: this loop ends before _finish sets
                    # stopping, so it never is here
                    if not self.stopping:  # queued behind the messages already in the mailbox
                        sig = (
                            ChildFailed(ref, failure)
                            if failure is not None and cell is not None and cell.parent is self
                            else Terminated(
                                ref,
                                _existence_confirmed=m.existence_confirmed,
                                _address_terminated=m.address_terminated,
                            )
                        )
                        self._terminated_queued.setdefault(ref, custom)
                        self._user.append(_TerminatedQueued(ref, sig))
                        self._queued_terminations += 1
            case _BackoffRestart() | _ResetRestartCount():
                self._set(await self._signal(self._behavior, m))
            case _:
                self.log.warning("unknown system message %r", m)

    async def _received_terminated(self, t: _TerminatedQueued) -> None:
        """Pekko's ``receivedTerminated``: delivered only if not unwatched since it was queued."""
        if t.ref not in self._terminated_queued:
            return
        custom = self._terminated_queued.pop(t.ref)
        if custom is not None:
            self._set(await self._deliver(self._behavior, custom[0]))
        else:
            self._set(await self._signal(self._behavior, t.signal))

    # --- behavior interpretation ---------------------------------------------------

    async def _start(self, b: Behavior[T], visible: Behavior[T] | None = None) -> Behavior[T]:
        """Turn a behavior into one that can receive: run setup, wrap supervisors. A Holding it
        reaches, through supervisors and interceptors too, gets ``visible``, the behavior from
        before the write, if it has none."""
        while True:
            if isinstance(b, Receive):  # the common case, ready to receive
                if visible is not None and isinstance(b, Holding) and b.visible is None:
                    return replace(b, visible=visible)
                return b
            if isinstance(b, Setup):
                b = await _call(b.factory, self.ctx)
            elif isinstance(b, WithTimers):
                b = await _call(b.factory, self.timers)
            elif isinstance(b, PoolRouter):
                b = b.start(self.ctx)
            elif isinstance(b, Unstash):
                b = await self._unstash(await self._start(b.behavior, visible), b)
            elif isinstance(b, Supervised):
                return await self._start_supervised(b, visible)
            elif isinstance(b, Intercepted):
                # Pekko's InterceptorImpl.preStart: around_start, then start and deduplicate
                t = cast(Intercepted[T, Any], b)
                i = t.factory()
                cls = i.intercept_message_class
                classes = cls if cls is None or isinstance(cls, type) else _classes(cls)
                target = _Target(self, t.inner, visible=visible)
                started = await i.around_start(self.ctx, target)
                return _wrap(i, await self._start(started, visible), classes)
            elif b is SAME or b is UNHANDLED:
                raise ValueError(f"{b!r} is not allowed as an initial behavior")
            else:
                return b

    async def _start_supervised(
        self, template: Supervised[T], visible: Behavior[T] | None = None
    ) -> Behavior[T]:
        sup = _Supervisor(template)
        try:
            inner = await self._start(template.initial, visible)
        except template.exc_type as e:
            return await self._on_failure(sup, e, during_start=True)
        return _rewrap(sup, inner)

    async def _canonicalize(self, nb: Behavior[T], current: Behavior[T]) -> Behavior[T]:
        if nb is SAME or nb is UNHANDLED:
            return current
        if isinstance(nb, Unstash):
            return await self._unstash(await self._canonicalize(nb.behavior, current), nb)
        return await self._start(nb, current)

    async def _unstash(self, b: Behavior[T], u: Unstash[T]) -> Behavior[T]:
        replay = self._replays[-1] if self._replays else None
        if replay is not None and replay.msgs is u.messages and u.held is None:
            # a replayed message unstashes again from the buffer being replayed: the replay in
            # progress takes this window next, before the rest of its own (see _replay)
            replay.windows.append(_Window(u.messages, u.count, u.wrap))
            return b
        if u.held is not None:
            u.held.answered = b  # what a resume during the replay below goes back to
            signals = u.held.signals
            # an unstash from a signal here does not join an outer replay
            self._replays.append(None)
            try:
                while signals and not isinstance(b, Stopped):
                    b = await self._signal(b, signals.pop(0))
            finally:
                self._replays.pop()
        b = await self._replay(b, u.messages, u.count, u.wrap)
        if u.held is not None and u.held.poisoned and not isinstance(b, Stopped):
            self._stop_next()
        return b

    def _stop_next(self) -> None:
        """A stop before anything else in the mailbox."""
        self._poisoned = True
        self._user.appendleft(_POISON)

    async def _poison(self, b: Behavior[T]) -> Behavior[T]:
        """A stop after the messages ahead of it. A backoff stashes it behind them, as Pekko's
        RestartSupervisor stashes a PoisonPill; a store call in flight finishes first."""
        sup = _backing_off(b)
        if sup is not None and sup.stash is not None:
            sup.stash.append(_POISON)  # even when full: a stop must not be dropped
            return b
        if _held_by(b) is not None:
            return await self._deliver(b, POISON_PILL)
        return _STOPPED

    async def _replay(
        self,
        b: Behavior[T],
        msgs: deque[Any],
        count: int | None = None,
        wrap: Callable[[Any], Any] | None = None,
    ) -> Behavior[T]:
        """Deliver as many messages as are queued now, in order, so messages added meanwhile
        stay queued. If the actor stops midway, the rest become dead letters.

        Each is taken from the live buffer, as in Pekko's StashBufferImpl.unstash. A replayed
        message whose handler unstashes again from the same buffer opens a window of its own,
        which is replayed first, then this one goes on with what is left of its count, as
        Pekko's nested interpretUnstashedMessages. The windows are a stack, not a recursion,
        so a chain of them (each message unstashing the next) is as deep as one."""
        replay = _Replay(msgs, [_Window(msgs, count, wrap)])
        windows = replay.windows
        self._replays.append(replay)
        try:
            while windows and not isinstance(b, Stopped):
                w = windows[-1]
                if w.remaining <= 0 or not msgs:
                    windows.pop()
                    continue
                w.remaining -= 1
                msg = msgs.popleft()
                if msg is _POISON:
                    b = await self._poison(b)
                elif isinstance(msg, Signal):  # a Terminated stashed by a backoff
                    b = await self._signal(b, msg)
                else:
                    b = await self._deliver(b, msg if w.wrap is None else w.wrap(msg))
        finally:
            self._replays.pop()
        if isinstance(b, Stopped):
            # Pekko's unstashRestToDeadLetters, once per window in progress, innermost first.
            # The windowed case is Pekko's; unstash_all also drains messages stashed during
            # the replay, where Pekko's take(size) covers only those present at the call.
            for w in reversed(windows):
                if w.count is None:
                    self._dead_letters(msgs)  # unstash_all: everything left
                else:  # the rest of the window, wrapped
                    self._dead_letters(msgs, min(w.remaining, len(msgs)), w.wrap)
        return b

    def _dead_letters(
        self,
        msgs: deque[Any],
        limit: int | None = None,
        wrap: Callable[[Any], Any] | None = None,
    ) -> None:
        """Empty ``msgs`` (or its first ``limit``) into dead letters, each passed through
        ``wrap``. A queued stop, death or signal is not a message: it goes quietly."""
        for _ in range(len(msgs) if limit is None else limit):
            if _takes_capacity(msg := msgs.popleft()) and not isinstance(msg, Signal):
                self.system.dead_letter(_sent(msg if wrap is None else wrap(msg)), self.ref)

    async def _deliver(self, b: Behavior[T], msg: Any) -> Behavior[T]:
        """``msg`` to ``b``, the outermost behavior: an unhandled one is published here, once,
        as it entered, whichever behavior in the stack declined it."""
        nb = await self._receive(b, msg)
        if nb is UNHANDLED:
            self.system.unhandled(msg, self.ref)
        return b if nb is SAME or nb is UNHANDLED else nb

    async def _signal(self, b: Behavior[T], sig: Signal) -> Behavior[T]:
        nb = await self._on_signal(b, sig)
        return b if nb is SAME or nb is UNHANDLED else nb

    async def _receive(self, b: Behavior[T], msg: Any) -> Behavior[T]:
        """Pekko's ``Behavior.interpretMessage``: ``SAME``, ``UNHANDLED`` or the next behavior,
        started. A Receive comes first: neither wrapper is one, and it is the common case."""
        if isinstance(b, Receive):
            r = b
            if isinstance(msg, StoreAnswer) and not isinstance(r, Holding):
                return SAME  # a store answer for an earlier incarnation, which a restart replaced
            nb = await _call(r.on_message, self.ctx, msg)
            if nb is SAME or nb is UNHANDLED:
                return nb
            return await self._canonicalize(nb, r)
        if isinstance(b, _Supervisor):
            return await self._supervise(b, msg, is_signal=False)
        if isinstance(b, _Interceptor):
            w = cast(_Interceptor[T, Any], b)
            cls = w.classes
            if cls is not None and isinstance(msg, cls) and not _internal(msg):
                nb = await w.interceptor.around_receive(self.ctx, msg, _Target(self, w.inner))
            else:
                nb = await self._receive(w.inner, msg)
            return await self._intercepted(w, nb)
        raise TypeError(f"cannot deliver to {b!r}")

    async def _on_signal(self, b: Behavior[T], sig: Signal) -> Behavior[T]:
        """Pekko's ``Behavior.interpretSignal``: as ``_receive``, for a signal."""
        if isinstance(b, Receive):
            r = b
            if isinstance(sig, (_BackoffRestart, _ResetRestartCount)):
                return SAME
            if isinstance(r, Holding) and (sig is PostStop or sig is PreRestart):
                if r.visible is not None:
                    await self._signal(r.visible, sig)
                return SAME
            nb = UNHANDLED if r.on_signal is None else await _call(r.on_signal, self.ctx, sig)
            if nb is UNHANDLED and isinstance(sig, Terminated):
                raise DeathPactError(sig.ref)
            if nb is SAME or nb is UNHANDLED:
                return nb
            return await self._canonicalize(nb, r)
        if isinstance(b, _Supervisor):
            return await self._supervise(b, sig, is_signal=True)
        if isinstance(b, _Interceptor):
            w = cast(_Interceptor[T, Any], b)
            if _internal(sig) and not w.interceptor._around_backoff:  # pyright: ignore[reportPrivateUsage]
                return await self._intercepted(w, await self._on_signal(w.inner, sig))
            target = _Target(self, w.inner, signal=True)
            nb = await self._intercepted(
                w, await w.interceptor.around_signal(self.ctx, sig, target)
            )
            if nb is UNHANDLED and isinstance(sig, Terminated):
                raise DeathPactError(sig.ref)  # Pekko's interpretSignal checks at each level
            return nb
        return SAME

    async def _intercepted(self, w: _Interceptor[T, Any], nb: Behavior[Any]) -> Behavior[T]:
        """Pekko's ``InterceptorImpl.deduplicate``: ``SAME`` and ``UNHANDLED`` keep ``w``; the
        rest is started and wrapped again. An unchanged inner is checked too: a supervisor in
        it changes in place, and may hold the same interceptor now."""
        if nb is SAME or nb is UNHANDLED:
            # Not quite Pekko's: if the target's inner is a supervisor, _rewrap has already put
            # the target's result in it, in place, so returning SAME keeps that change, where
            # Pekko's value would drop it (appendix B)
            return nb
        started = await self._canonicalize(nb, w.inner)
        if started is w.inner and not _in_stack(started, w.interceptor):
            return w
        return _wrap(w.interceptor, started, w.classes)

    async def _supervise(self, sup: _Supervisor[T], item: Any, is_signal: bool) -> Behavior[T]:
        if isinstance(item, _BackoffRestart) and item.token is sup.token:
            return await self._backoff_restart(sup)
        if isinstance(item, _ResetRestartCount) and item.token is sup.token:
            if item.current == sup.attempt:
                sup.attempt = 0
            return sup
        if sup.inner is None:  # backing off: stash messages and Terminated, as Pekko does
            if not is_signal or isinstance(item, Terminated):
                strategy = cast(Backoff, sup.template.strategy)
                if sup.stash is not None and len(sup.stash) < strategy.stash_capacity:
                    sup.stash.append(item)
                else:  # Pekko's RestartSupervisor publishes Dropped here
                    self.system.dropped(item, "Stash is full in [RestartSupervisor]", self.ref)
            return sup
        try:
            if is_signal:
                nb = await self._on_signal(sup.inner, item)
            else:
                nb = await self._receive(sup.inner, item)
        except sup.template.exc_type as e:
            if item is PostStop or item is PreRestart:
                raise
            # a failing recovery is a failing start, as when recover's load ran in a setup
            holding = _held_by(sup.inner)
            starting = holding is not None and holding.held.recovery_failed
            held = _held_in(sup.inner)
            if isinstance(sup.template.strategy, Resume) and not isinstance(item, StoreAnswer):
                # an interceptor may fail on another message during the store call: then, as in
                # Pekko, only that message is dropped, and the Holding waits on for its answer
                if holding is not None:
                    holding = held = None
            nb = await self._on_failure(sup, e, during_start=starting, holding=holding)
            return nb if held is None else await self._carry(held, nb)
        if nb is SAME or nb is UNHANDLED:
            return nb
        return _rewrap(sup, nb)

    async def _on_failure(
        self,
        sup: _Supervisor[T],
        e: Exception,
        during_start: bool = False,
        holding: Holding[Any] | None = None,
    ) -> Behavior[T]:
        """What ``sup`` becomes after ``e``. The caller hands over what a store call held, with
        _carry; ``holding`` is the Holding that a resume ends."""
        strategy = sup.template.strategy
        now = asyncio.get_running_loop().time()
        match strategy:
            case Resume():
                if during_start:
                    raise e
                if holding is None:
                    self.log.warning("resuming after %r", e)
                    return sup
                # carry on with the behavior built once the store answered, or, if the store call
                # itself failed, the one from before it
                answered = holding.held.answered
                resumed = answered if answered is not None else holding.visible
                if resumed is None:
                    raise e
                self.log.warning("resuming after %r", e)
                return await self._reintercept(sup, resumed)
            case Stop():
                raise e
            case Restart(max_restarts=max_restarts, within=within, stop_children=stop_children):
                if during_start:
                    raise e  # plain restart on a failing setup would spin; use backoff for that
                if within is not None:
                    while sup.restarts and now - sup.restarts[0] > within:
                        sup.restarts.popleft()
                if 0 <= max_restarts <= len(sup.restarts):
                    raise e
                sup.restarts.append(now)
                self.log.warning("restarting after %r", e)
                await self._pre_restart(sup)
                if stop_children:
                    await self._stop_children()
                return _rewrap(sup, await self._start(sup.template.initial))
            case Backoff():
                if 0 <= strategy.max_restarts <= sup.attempt:
                    raise e
                await self._pre_restart(sup)
                await self._stop_children()
                sup.inner = None
                if sup.stash is None:
                    sup.stash = deque()
                delay = strategy.delay(sup.attempt, random.random())
                sup.attempt += 1
                self.log.warning("restarting in %.3fs after %r", delay, e)
                self._schedule_sys(sup.token, delay, _BackoffRestart(sup.token))
                return sup
            case _:
                raise e

    async def _carry(self, h: Held, b: Behavior[T]) -> Behavior[T]:
        """What a failed store call held, signals first, to ``b``, the behavior after the failure:
        below its interceptors, which may change the message type and saw these once already, and
        under its supervisors. One that fails here goes to its supervisor as any other, and the
        rest goes on, as in Pekko's restartCompleted."""
        if isinstance(b, _Interceptor):
            w = cast(_Interceptor[T, Any], b)
            return await self._intercepted(w, await self._carry(h, w.inner))
        if not isinstance(b, _Supervisor):
            return await self._unstash(b, Unstash(h.stash, b, held=h))
        sup = b
        # until it is handed over, for a supervisor further out, or for _finish's dead letters
        sup.held = h
        while sup.inner is not None:
            try:
                inner = await self._carry(h, sup.inner)
            except sup.template.exc_type as e:
                nb = await self._on_failure(sup, e)
                if nb is not sup:  # stopped, or replaced by one for the same type further in
                    return await self._carry(h, nb)
            else:
                sup.held = None
                return _rewrap(sup, inner)
        if h.poisoned and sup.stash is not None:  # a backoff: the restart carries h, then the stop
            h.poisoned = False
            sup.stash.append(_POISON)
        return sup

    async def _reintercept(self, b: Behavior[T] | None, resumed: Behavior[Any]) -> Behavior[T]:
        """``resumed`` in place of the Holding under ``b``'s supervisors and interceptors, which
        wrap it again, as each does a behavior its inner returned."""
        if isinstance(b, _Supervisor):
            return _rewrap(b, await self._reintercept(b.inner, resumed))
        if isinstance(b, _Interceptor):
            w = cast(_Interceptor[T, Any], b)
            return await self._intercepted(w, await self._reintercept(w.inner, resumed))
        return cast(Behavior[T], resumed)

    def _schedule_sys(self, key: object, delay: float, msg: Signal) -> None:
        """Send ``msg`` to this actor as a system message after ``delay``, in place of a pending
        one under ``key``. ``_finish`` cancels what is still pending."""
        old = self._timers.pop(key, None)
        if old is not None:
            old.cancel()
        fired = False

        def fire() -> None:
            nonlocal fired
            fired = True
            self._timers.pop(key, None)
            self.send_sys(msg)

        handle = self.system.scheduler.schedule_once(delay, fire)
        if not fired:  # a scheduler may run a zero delay inside schedule_once
            self._timers[key] = handle

    async def _backoff_restart(self, sup: _Supervisor[T]) -> Behavior[T]:
        # Pekko's restartCompleted: the reset counts from here, with the count as it is now
        strategy = cast(Backoff, sup.template.strategy)
        reset = _ResetRestartCount(sup.token, sup.attempt)
        self._schedule_sys((sup.token, "reset"), strategy.reset_backoff_after, reset)
        stash, sup.stash = sup.stash or deque(), None
        try:
            try:
                b = _rewrap(sup, await self._start(sup.template.initial))
            except sup.template.exc_type as e:
                b = await self._on_failure(sup, e)  # backing off again: it stashes the stash
            else:
                if sup.held is not None:  # carried before the stash, which came after it
                    b = await self._carry(sup.held, b)
            return await self._replay(b, stash)
        except BaseException:
            self._abandon(stash)  # what the restart didn't reach
            raise

    def _abandon(self, stash: deque[Any]) -> None:
        """A backoff's stash that no restart will replay becomes dead letters. A stop in it still
        holds: a supervisor further out may go on."""
        if _POISON in stash:
            self._stop_next()
        self._dead_letters(stash)

    async def _pre_restart(self, sup: _Supervisor[T]) -> None:
        self.timers.cancel_all()  # as Pekko's RestartSupervisor: timers do not survive a restart
        if sup.inner is None:
            return
        try:
            await self._signal(sup.inner, PreRestart)
        except Exception:
            self.log.exception("PreRestart handler failed")
        backing_off = _backing_off(sup.inner)  # a supervisor further in, which goes with it
        if backing_off is not None and backing_off.stash is not None:
            self._abandon(backing_off.stash)

    async def _stop_children(self) -> None:
        kids = list(self.children.values())
        self.children.clear()
        for k in kids:
            self.watching.pop(k.ref, None)
            k.send_sys(_STOP)
        if kids:
            await asyncio.gather(*(k.done for k in kids))

    async def _finish(self) -> None:
        self.stopping = True
        while self._space:  # parked senders wake, see stopping, and dead-letter their message
            slot = self._space.popleft()
            if not slot.done():
                slot.set_result(None)
        self.timers.cancel_all()
        for h in self._timers.values():
            h.cancel()
        self._timers.clear()
        for t in list(self._tasks):
            t.cancel()
        await self._stop_children()
        if self._last_live is not None:
            try:
                await self._signal(self._last_live, PostStop)
            except Exception:
                self.log.exception("PostStop handler failed")
        if isinstance(self._behavior, Stopped) and self._behavior.post_stop is not None:
            try:
                self._behavior.post_stop()
            except Exception:
                self.log.exception("post_stop callback failed")
        # From here on no awaits: nothing can interleave between these steps.
        self.terminated = True
        for m in self._sys or ():
            if isinstance(m, _Watch):
                self.watched_by.setdefault(m.watchee, set()).add(m.watcher)
        self._sys = None
        held = _held_in(self._last_live)
        if held is not None:
            self._dead_letters(held.stash)  # commands stashed during a store call
        backing_off = _backing_off(self._last_live)
        if backing_off is not None and backing_off.stash is not None:
            self._dead_letters(backing_off.stash)  # messages stashed during a backoff
        self._dead_letters(self._user)
        for function_ref in self.function_refs.values():
            function_ref.stop(self.ref)  # Pekko's stopFunctionRefs: later tells are dead letters
        self.function_refs.clear()
        self._unwatch_watched()
        # Pekko's stopFunctionRefs, then tellWatchersWeDied: each function ref's watchers before
        # this actor's own, so a watcher of both forgets the function ref first
        for watchee, watchers in self.watched_by.items():
            if watchee != self.ref:
                self._tell_watchers(watchee, watchers)
        self._tell_watchers(self.ref, self.watched_by.get(self.ref, set()))
        if self.parent is not None and self.parent not in self.watched_by.get(self.ref, ()):
            self.parent.send_sys(self._death_notify(self.ref))
        self.system.address_terminated_topic.unsubscribe(self)
        if not self.done.done():
            self.done.set_result(None)


def death_notification(ref: ActorRef[Any]) -> object:
    """The system message telling a watcher that ``ref``, which is not an actor of its own (an ask
    ref), has ended."""
    return _DeathNotify(ref, None, None)


def notify_watcher(watcher: Watcher, note: object) -> None:
    """Tells ``watcher`` of the death in ``note``, a ``_DeathNotify``: a cell gets it as its
    system message, a ref on another node a ``DeathWatchNotification`` (never address
    terminated: that one each node decides for itself)."""
    assert isinstance(note, _DeathNotify)
    if isinstance(watcher, ActorCell):
        watcher.send_sys(note)
        return
    from .remote.sysmsg import DeathWatchNotification

    if isinstance(watcher, NamedWatcher):
        dwn = DeathWatchNotification(watcher.name, note.existence_confirmed, False)
        send_system_message(watcher.ref, dwn)
    else:
        send_system_message(
            watcher, DeathWatchNotification(note.ref, note.existence_confirmed, False)
        )


def send_system_message(
    recipient: ActorRef[Any], message: SystemMessage, name: ActorRef[Any] | None = None
) -> None:
    """Pekko's ``InternalActorRef.sendSystemMessage`` for ohra's refs: a ref on another node sends
    it there; a local actor, or the owner of a message adapter, gets it as its own system
    message; an ask ref and a ref to no actor answer a watch as Pekko's ``PromiseActorRef`` and
    ``EmptyLocalActorRef`` do. ``name`` is the recipient as a ``Watch`` or ``Unwatch`` from
    another node addressed it, kept with the watcher (``NamedWatcher``)."""
    from .remote.remoting import EmptyLocalActorRef, RemoteRef  # remoting imports this module
    from .remote.sysmsg import DeathWatchNotification, Unwatch, Watch

    match recipient, message:
        case RemoteRef(), _:
            recipient.send_system_message(message)
        case EmptyLocalActorRef(), Watch(watchee, watcher):
            # Pekko's EmptyLocalActorRef.specialHandle: no actor, so it is dead already
            if watchee == recipient and watcher != recipient:
                send_system_message(watcher, DeathWatchNotification(watchee, False, False))
        case EmptyLocalActorRef(), _:
            pass  # Unwatch is ignored, as Pekko's
        case PromiseRef(), Watch(watchee, watcher):
            if watchee == recipient and watcher != recipient:
                if recipient.ended:
                    send_system_message(watcher, DeathWatchNotification(watchee, True, False))
                else:
                    recipient.add_watcher(watcher)
        case PromiseRef(), Unwatch(watchee, watcher):
            if watchee == recipient and watcher != recipient:
                recipient.remove_watcher(watcher)
        case _, Watch(watchee, watcher) if is_local_actor(recipient):
            named = watcher if name is None else NamedWatcher(watcher, name)
            _cell_of(recipient).send_sys(_Watch(named, watchee))
        case _, Unwatch(watchee, watcher) if is_local_actor(recipient):
            named = watcher if name is None else NamedWatcher(watcher, name)
            _cell_of(recipient).send_sys(_Unwatch(named, watchee))
        case _, DeathWatchNotification(actor, existence_confirmed, address_terminated) if (
            is_local_actor(recipient)
        ):
            _cell_of(recipient).send_sys(
                _DeathNotify(actor, None, None, existence_confirmed, address_terminated)
            )
        case _:
            pass  # not an actor: ignored, as Pekko's MinimalActorRef


def _cell_of(ref: ActorRef[Any]) -> ActorCell[Any]:
    if isinstance(ref, LocalRef):
        return ref._cell  # pyright: ignore[reportPrivateUsage]
    # a function ref (a message adapter, a stage actor): its actor keeps its watchers
    if isinstance(ref, FunctionRef) and ref.owner is not None:
        return ref.owner
    raise TypeError(f"{ref!r} is not a local actor")


def is_local_actor(ref: ActorRef[Any]) -> bool:
    """True for a ref that can be watched: a local actor, or a function ref of one."""
    return isinstance(ref, LocalRef) or (isinstance(ref, FunctionRef) and ref.owner is not None)


def watched_ref(ref: ActorRef[Any]) -> ActorRef[Any] | None:
    """What a watch of ``ref`` watches, and what its ``Terminated`` names: an actor's own ref, or
    a function ref itself, as in Pekko (a stage actor stops before its owner does; a message
    adapter is told when its actor stops). None for a ref that is not a local actor."""
    if isinstance(ref, FunctionRef):
        return cast(ActorRef[Any], ref) if ref.owner is not None else None
    return _cell_of(ref).ref if is_local_actor(ref) else None
