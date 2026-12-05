"""The transport's control messages: Apache Pekko's ``Control.scala`` and the handshake's
messages from ``Handshake.scala``. They travel in ``ctl`` frames on the same connection as user
messages."""

from __future__ import annotations

from dataclasses import dataclass

from .remoting import Address, UniqueAddress
from .serialization import remotable


class HeartbeatMessage:
    """Pekko's ``pekko.remote.HeartbeatMessage``: a failure detector's heartbeat. A quarantined
    node's heartbeats are dropped without telling it it is quarantined."""


@remotable
@dataclass(frozen=True)
class HandshakeReq:
    """Sent first on every new connection, and again while unanswered; ``to`` must be the
    receiver's own address, else the receiver drops it."""

    from_: UniqueAddress
    to: Address


@remotable
@dataclass(frozen=True)
class HandshakeRsp:
    """The answer to a ``HandshakeReq``, through the receiver's own outbound association."""

    from_: UniqueAddress


@remotable
@dataclass(frozen=True)
class Quarantined:
    """``from_`` has quarantined ``to``: nothing from ``to``'s incarnation is delivered there."""

    from_: UniqueAddress
    to: UniqueAddress


@remotable
@dataclass(frozen=True)
class ActorSystemTerminating:
    """Sent to every peer while a system terminates, as a hint to quarantine it as harmless."""

    from_: UniqueAddress


@remotable
@dataclass(frozen=True)
class ActorSystemTerminatingAck:
    from_: UniqueAddress
