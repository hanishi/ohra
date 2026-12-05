"""The quarantine events on ``system.event_stream``: Apache Pekko's ``QuarantinedEvent.scala``."""

from __future__ import annotations

from dataclasses import dataclass

from .remoting import UniqueAddress


@dataclass(frozen=True)
class QuarantinedEvent:
    """This node quarantined ``unique_address``: nothing more is delivered to or from it."""

    unique_address: UniqueAddress


@dataclass(frozen=True)
class GracefulShutdownQuarantinedEvent:
    """This node quarantined ``unique_address`` after it shut down gracefully: harmless."""

    unique_address: UniqueAddress
    reason: str


@dataclass(frozen=True)
class ThisActorSystemQuarantinedEvent:
    """``remote_address`` quarantined this node, ``local_address``."""

    local_address: UniqueAddress
    remote_address: UniqueAddress
