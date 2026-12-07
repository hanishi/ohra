"""Lifecycle signals, delivered to ``Receive.on_signal``."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .ref import ActorRef


class Signal:
    __slots__ = ()


class _PreRestart(Signal):
    __slots__ = ()

    def __repr__(self) -> str:
        return "PreRestart"


class _PostStop(Signal):
    __slots__ = ()

    def __repr__(self) -> str:
        return "PostStop"


PreRestart: Signal = _PreRestart()
PostStop: Signal = _PostStop()


@dataclass(frozen=True, slots=True)
class Terminated(Signal):
    """``ref`` has stopped. Its private flags are Pekko's classic ``existenceConfirmed`` and
    ``addressTerminated``, outside equality as there; the remote watcher reads them."""

    ref: ActorRef[Any]
    _existence_confirmed: bool = field(default=True, compare=False, repr=False, kw_only=True)
    _address_terminated: bool = field(default=False, compare=False, repr=False, kw_only=True)


def existence_confirmed(t: Terminated) -> bool:
    """False when the watched actor never existed or was gone already: internal."""
    return t._existence_confirmed  # pyright: ignore[reportPrivateUsage]


def address_terminated(t: Terminated) -> bool:
    """True when the watched actor's node was judged dead: internal."""
    return t._address_terminated  # pyright: ignore[reportPrivateUsage]


@dataclass(frozen=True, slots=True)
class ChildFailed(Terminated):
    cause: BaseException


class DeathPactError(Exception):
    """Raised when a watched actor terminates and the watcher leaves Terminated unhandled."""

    def __init__(self, ref: ActorRef[Any]) -> None:
        super().__init__(f"death pact with {ref.path}")
        self.ref = ref
