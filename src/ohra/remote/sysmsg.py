"""The system messages of death watch as they travel between nodes: Apache Pekko's
``Watch``, ``Unwatch`` and ``DeathWatchNotification`` from ``pekko.dispatch.sysmsg``. Remoting
sends them with acked delivery; on arrival each is handed to the recipient's cell."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from ..ref import ActorRef
from .serialization import remotable


class SystemMessage:
    """Pekko's ``SystemMessage``: sent to another node, it travels with acked delivery."""


@remotable
@dataclass(frozen=True)
class Watch(SystemMessage):
    """``watcher`` watches ``watchee``; sent to ``watchee``."""

    watchee: ActorRef[Any]
    watcher: ActorRef[Any]


@remotable
@dataclass(frozen=True)
class Unwatch(SystemMessage):
    watchee: ActorRef[Any]
    watcher: ActorRef[Any]


@remotable
@dataclass(frozen=True)
class DeathWatchNotification(SystemMessage):
    """``actor`` has stopped, or never existed (``existence_confirmed`` false), or its node was
    judged dead (``address_terminated``); sent to a watcher of it."""

    actor: ActorRef[Any]
    existence_confirmed: bool
    address_terminated: bool
