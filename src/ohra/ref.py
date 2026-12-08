"""Actor references. ``ActorRef[T]`` is contravariant: a ref accepting a base
message type can be used where a ref to a subtype is expected."""

from __future__ import annotations

import asyncio
import logging
import random
from abc import ABC, abstractmethod
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from .cell import ActorCell, Watcher

_dead_letters = logging.getLogger("ohra.dead_letters")

UNDEFINED_UID = 0
"""Pekko's ``ActorCell.undefinedUid``: a ref or path that names no particular incarnation."""


def new_uid() -> int:
    """Pekko's ``ActorCell.newUid``: a random non-zero 32-bit signed int."""
    while True:
        uid = random.getrandbits(32) - (1 << 31)
        if uid != UNDEFINED_UID:
            return uid


class ActorRef[T](ABC):
    __slots__ = ("__weakref__",)  # refs can be weakly held, e.g. by remoting's temp table

    @property
    @abstractmethod
    def path(self) -> str: ...

    @property
    def uid(self) -> int:
        """The incarnation this ref names, Pekko's ``path.uid``: 0 (``UNDEFINED_UID``) for a ref
        that names none, such as one resolved from a plain path. Refs are equal when path and uid
        are."""
        return UNDEFINED_UID

    def _identity(self) -> tuple[str, int] | None:
        """(path, uid) for a ref that names an actor, which Pekko's ``ActorRef.equals`` compares;
        None for one compared by identity (an ask ref, a callback with no actor)."""
        return None

    def __eq__(self, other: object) -> bool:
        mine = self._identity()
        if mine is None or not isinstance(other, ActorRef):
            return self is other
        return mine == cast(ActorRef[Any], other)._identity()

    def __hash__(self) -> int:
        mine = self._identity()
        return hash(mine[0]) if mine is not None else object.__hash__(self)

    @abstractmethod
    def tell(self, msg: T) -> None: ...

    async def offer(self, msg: T) -> None:
        """Like tell, but on a full bounded mailbox wait for room instead of dropping or raising.
        Backpressure for producers that can await; tell never waits."""
        self.tell(msg)

    def __repr__(self) -> str:
        uid = self.uid
        return f"ActorRef({self.path}#{uid})" if uid != UNDEFINED_UID else f"ActorRef({self.path})"


class LocalRef[T](ActorRef[T]):
    __slots__ = ("_cell",)

    def __init__(self, cell: ActorCell[T]) -> None:
        self._cell = cell

    @property
    def path(self) -> str:
        return self._cell.path

    @property
    def uid(self) -> int:
        return self._cell.uid

    def _identity(self) -> tuple[str, int] | None:
        return (self._cell.path, self._cell.uid)

    def tell(self, msg: T) -> None:
        self._cell.send_user(msg)

    async def offer(self, msg: T) -> None:
        await self._cell.offer(msg)


class PromiseRef[T](ActorRef[T]):
    """Temporary ref used by ask: the first message completes the future, later ones are dead
    letters. Watchable, as Pekko's ``PromiseActorRef``: its watchers get ``Terminated`` when the
    ask ends, by a reply, a timeout or a cancel."""

    __slots__ = ("_future", "_path", "_watchers")

    def __init__(self, future: asyncio.Future[T], path: str) -> None:
        self._future = future
        self._path = path
        self._watchers: set[Watcher] = set()

    @property
    def ended(self) -> bool:
        return self._future.done()

    def add_watcher(self, watcher: Watcher) -> None:
        # only a watched ask holds its ref from the future: remoting's temp table is weak
        if not self._watchers:
            self._future.add_done_callback(self._ended)
        self._watchers.add(watcher)

    def remove_watcher(self, watcher: Watcher) -> None:
        self._watchers.discard(watcher)
        if not self._watchers:
            self._future.remove_done_callback(self._ended)

    def _ended(self, _future: asyncio.Future[T]) -> None:
        from .cell import death_notification, notify_watcher  # cell imports this module

        watchers, self._watchers = self._watchers, set()
        for watcher in watchers:
            notify_watcher(watcher, death_notification(self))

    @property
    def path(self) -> str:
        return self._path

    def tell(self, msg: T) -> None:
        if self._future.done():
            _dead_letters.debug(
                "dead letter to %s (ask already completed or timed out): %r", self._path, msg
            )
        else:
            self._future.set_result(msg)


class FunctionRef[T](ActorRef[T]):
    """A ref that runs a callback on tell, Pekko's function ref child: a message adapter, or a
    stream's stage actor. ``owner`` is its actor; it has a path and uid of its own, can be
    watched, and stops with its actor or when removed from it. Without an owner it is compared
    by identity."""

    __slots__ = ("_fn", "_path", "_stopped", "_uid", "owner")

    def __init__(
        self,
        path: str,
        fn: Callable[[T], None],
        owner: ActorCell[Any] | None = None,
        uid: int = UNDEFINED_UID,
    ) -> None:
        self._path = path
        self._fn = fn
        self._uid = uid
        self._stopped = False
        self.owner = owner

    @property
    def path(self) -> str:
        return self._path

    @property
    def uid(self) -> int:
        return self._uid

    def _identity(self) -> tuple[str, int] | None:
        return (self._path, self._uid) if self.owner is not None else None

    def tell(self, msg: T) -> None:
        self._fn(msg)

    def stop(self, recipient: ActorRef[Any] | None = None) -> None:
        """Pekko's ``FunctionRef.stop`` swaps the handler: later tells are dead letters, and the
        callback, which may hold a stream's graph, can be collected. The dead letters name
        ``recipient``: this ref, or the actor it stopped with, as an adapter's always have. Only
        the first stop counts."""
        owner = self.owner
        if owner is not None and not self._stopped:
            self._stopped = True
            to = recipient if recipient is not None else self

            def dead_letter(msg: T) -> None:
                owner.system.dead_letter(msg, to)

            self._fn = dead_letter
