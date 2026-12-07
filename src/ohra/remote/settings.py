"""RemoteSettings: Apache Pekko's ``pekko.remote.artery.advanced`` settings that ohra's transport
reads, in seconds."""

from __future__ import annotations

from dataclasses import dataclass, field, fields


@dataclass(frozen=True)
class WatchFailureDetectorSettings:
    """Apache Pekko's ``pekko.remote.watch-failure-detector``: the phi accrual failure detector
    the remote watcher runs for each node it watches an actor on.

    - ``heartbeat_interval``: how often the remote watcher heartbeats each watched node, as
      ``heartbeat-interval``; also the first heartbeat estimate.
    - ``threshold``: phi above which a node is unavailable, as ``threshold``.
    - ``max_sample_size``: heartbeat intervals kept, as ``max-sample-size``.
    - ``min_std_deviation``: the least standard deviation of the intervals, as
      ``min-std-deviation``.
    - ``acceptable_heartbeat_pause``: missing heartbeats tolerated this long, as
      ``acceptable-heartbeat-pause``.
    - ``unreachable_nodes_reaper_interval``: how often unavailable nodes are looked for, as
      ``unreachable-nodes-reaper-interval``.
    - ``expected_response_after``: after the first heartbeat, a missing answer counts as one
      heartbeat this much later, so a node that never answers is judged too, as
      ``expected-response-after``.
    """

    heartbeat_interval: float = 1.0
    threshold: float = 10.0
    max_sample_size: int = 200
    min_std_deviation: float = 0.1
    acceptable_heartbeat_pause: float = 10.0
    unreachable_nodes_reaper_interval: float = 1.0
    expected_response_after: float = 1.0

    def __post_init__(self) -> None:
        for f in fields(self):
            value = getattr(self, f.name)
            if f.name == "acceptable_heartbeat_pause":
                if value < 0:
                    raise ValueError(f"{f.name} must be >= 0, was {value}")
            elif value <= 0:
                raise ValueError(f"{f.name} must be > 0, was {value}")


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
    - ``system_message_buffer_size``: past this many unacknowledged system messages to one peer,
      the association is quarantined, as ``system-message-buffer-size``.
    - ``system_message_resend_interval``: unacknowledged system messages are resent this often,
      as ``system-message-resend-interval``.
    - ``give_up_system_message_after``: with system messages unacknowledged this long since the
      last ack, delivery gives up and the association is quarantined, as
      ``give-up-system-message-after``.
    - ``use_unsafe_remote_features_outside_cluster``: watch remote actors without a cluster: the
      remote watcher starts and heartbeats the nodes of watched actors, as Pekko's
      ``pekko.remote.use-unsafe-remote-features-outside-cluster``. Off, a remote watch is
      dropped with a warning, except of an actor on a cluster member from a cluster node.
    - ``watch_failure_detector``: the remote watcher's failure detector.
    """

    handshake_timeout: float = 20.0
    handshake_retry_interval: float = 1.0
    inject_handshake_interval: float = 1.0
    stop_quarantined_after_idle: float = 3.0
    remove_quarantined_association_after: float = 3600.0
    shutdown_flush_timeout: float = 1.0
    propagate_harmless_quarantine_events: bool = False
    system_message_buffer_size: int = 20000
    system_message_resend_interval: float = 1.0
    give_up_system_message_after: float = 21600.0
    use_unsafe_remote_features_outside_cluster: bool = False
    watch_failure_detector: WatchFailureDetectorSettings = field(
        default_factory=WatchFailureDetectorSettings
    )

    def __post_init__(self) -> None:
        for f in fields(self):
            value = getattr(self, f.name)
            if isinstance(value, int | float) and not isinstance(value, bool) and value <= 0:
                raise ValueError(f"{f.name} must be > 0, was {value}")
