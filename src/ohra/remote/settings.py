"""RemoteSettings: Apache Pekko's ``pekko.remote.artery.advanced`` settings that ohra's transport
reads, in seconds."""

from __future__ import annotations

from dataclasses import dataclass, fields


@dataclass(frozen=True)
class RemoteSettings:
    """Pass as ``ActorSystem(..., address=(host, port), remote=RemoteSettings(...))``.

    - ``handshake_timeout``: how long an association holds messages for a handshake before they
      are dead letters, as Pekko's ``handshake-timeout``.
    - ``handshake_retry_interval``: ``HandshakeReq`` is sent again this often until answered.
    - ``inject_handshake_interval``: once answered, a ``HandshakeReq`` goes out this often while
      messages are sent, so a restarted peer is noticed.
    - ``stop_quarantined_after_idle``: a quarantined association's connection closes after this.
    - ``remove_quarantined_association_after``: an unused quarantined association is forgotten.
    - ``shutdown_flush_timeout``: how long terminating waits for its peers' acks and closing
      connections, as ``shutdown-flush-timeout``.
    - ``propagate_harmless_quarantine_events``: log a harmless quarantine's drops at warning, as
      ``propagate-harmless-quarantine-events``.
    """

    handshake_timeout: float = 20.0
    handshake_retry_interval: float = 1.0
    inject_handshake_interval: float = 1.0
    stop_quarantined_after_idle: float = 3.0
    remove_quarantined_association_after: float = 3600.0
    shutdown_flush_timeout: float = 1.0
    propagate_harmless_quarantine_events: bool = False

    def __post_init__(self) -> None:
        for f in fields(self):
            value = getattr(self, f.name)
            if not isinstance(value, bool) and value <= 0:
                raise ValueError(f"{f.name} must be > 0, was {value}")
