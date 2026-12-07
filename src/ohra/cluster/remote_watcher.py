"""Apache Pekko's ``ClusterRemoteWatcher`` (cluster/src/main/scala/org/apache/pekko/cluster/
ClusterRemoteWatcher.scala): the remote watcher of a cluster node. It watches actors on members
without ``use_unsafe_remote_features_outside_cluster`` and never heartbeats members, since the
cluster's own failure detector covers them; it publishes ``AddressTerminated`` when a member is
removed and quarantines it. ``RemoteWatcher`` still handles non-member nodes, and the cluster
takes a node over from it when the node becomes a member. Internal."""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

from ..behavior import Behavior, Behaviors
from ..remote.remote_watcher import RemoteWatcher, RemoteWatcherState
from ..remote.remoting import Address, UniqueAddress
from ..remote.sysmsg import DeathWatchNotification
from .core import (
    MemberEvent,
    MemberJoined,
    MemberRemoved,
    MemberTombstonesChanged,
    MemberUp,
    MemberWeaklyUp,
    Subscribe,
    Unsubscribe,
)
from .gossip import Member, MemberStatus

if TYPE_CHECKING:
    from ..cell import TimerScheduler
    from ..context import ActorContext
    from ..ref import ActorRef
    from .core import Cluster
    from .failure_detector import FailureDetectorRegistry

# allowed to watch even though address not in cluster membership, i.e. remote watch
_WATCH_PATH_ALLOW_LIST = frozenset({"/system/sharding/"})


def _pekko_status(status: MemberStatus) -> str:
    """A status as Pekko's ``MemberStatus`` prints it: ``down`` is ``Down``, ``weakly_up``
    ``WeaklyUp``."""
    return "".join(word.capitalize() for word in status.split("_"))


@dataclass(frozen=True)
class ClusterRemoteWatcherState(RemoteWatcherState):
    cluster_nodes: frozenset[Address] = frozenset()
    member_tombstones: frozenset[UniqueAddress] = frozenset()
    pending_delayed_quarantine: frozenset[UniqueAddress] = frozenset()


@dataclass(frozen=True)
class _DelayedQuarantine:
    member: Member
    previous_status: MemberStatus


class ClusterRemoteWatcher(RemoteWatcher[ClusterRemoteWatcherState]):
    """Specialization of ``RemoteWatcher`` that keeps track of cluster member nodes and is
    responsible for watchees on cluster nodes. ``AddressTerminated`` is published when a node is
    removed from the cluster.

    ``RemoteWatcher`` handles non-cluster nodes. ``ClusterRemoteWatcher`` will take over
    responsibility from ``RemoteWatcher`` if a watch is added before a node is member of the
    cluster and then later becomes cluster member."""

    def __init__(
        self,
        ctx: ActorContext[Any],
        timers: TimerScheduler[Any],
        failure_detector: FailureDetectorRegistry,
        heartbeat_interval: float,
        unreachable_reaper_interval: float,
        heartbeat_expected_response_after: float,
        cluster: Cluster,
    ) -> None:
        super().__init__(
            ctx,
            timers,
            failure_detector,
            heartbeat_interval,
            unreachable_reaper_interval,
            heartbeat_expected_response_after,
        )
        self.cluster = cluster
        self.self_address = cluster.self_address

    def post_stop(self) -> None:
        super().post_stop()
        if not self.cluster.is_terminated:  # a stopped daemon has dropped it already
            self.cluster.subscriptions.tell(Unsubscribe(self.ctx.self))

    def receive(self, msg: object, st: ClusterRemoteWatcherState) -> ClusterRemoteWatcherState:
        """Pekko's ``receiveClusterEvent orElse super.receive``."""
        match msg:
            case MemberJoined(m):
                return self.member_joined(m, st)
            case MemberUp(m) | MemberWeaklyUp(m):
                return self.member_up(m, st)
            case MemberRemoved(m, previous_status):
                return self.member_removed(m, previous_status, st)
            case MemberTombstonesChanged(tombstones):
                return replace(st, member_tombstones=tombstones)
            case MemberEvent():
                return st  # not interesting
            case _DelayedQuarantine(m, previous_status):
                return self.delayed_quarantine(m, previous_status, st)
            case _:
                return super().receive(msg, st)

    def member_joined(self, m: Member, st: ClusterRemoteWatcherState) -> ClusterRemoteWatcherState:
        if m.address != self.self_address:
            st = self.quarantine_old_incarnation(m, st)
        return st

    def member_up(self, m: Member, st: ClusterRemoteWatcherState) -> ClusterRemoteWatcherState:
        if m.address == self.self_address:
            return st
        st = self.quarantine_old_incarnation(m, st)
        st = replace(st, cluster_nodes=st.cluster_nodes | {m.address})
        st = self.take_over_responsibility(m.address, st)
        return replace(st, unreachable=st.unreachable - {m.address})

    def member_removed(
        self, m: Member, previous_status: MemberStatus, st: ClusterRemoteWatcherState
    ) -> ClusterRemoteWatcherState:
        if m.address == self.self_address:
            return st
        st = replace(st, cluster_nodes=st.cluster_nodes - {m.address})
        if previous_status == "down":
            self.quarantine(
                m.address,
                m.unique_address.uid,
                f"Cluster member removed, previous status [{_pekko_status(previous_status)}]",
                False,
            )
        else:
            # Don't quarantine gracefully removed members (leaving) directly,
            # give Cluster Singleton some time to exchange TakeOver/HandOver messages.
            # If new incarnation of same host:port is seen then the quarantine of previous
            # incarnation is triggered earlier.
            st = replace(
                st, pending_delayed_quarantine=st.pending_delayed_quarantine | {m.unique_address}
            )
            self.timers.start_single_timer(
                m.unique_address,
                _DelayedQuarantine(m, previous_status),
                self.cluster.settings.quarantine_removed_node_after,
            )
        self.publish_address_terminated(m.address)
        return st

    def quarantine_old_incarnation(
        self, new_incarnation: Member, st: ClusterRemoteWatcherState
    ) -> ClusterRemoteWatcherState:
        # If new incarnation of same host:port is seen then quarantine previous incarnation
        for old_incarnation in st.pending_delayed_quarantine:
            if old_incarnation.address == new_incarnation.address:
                st = replace(
                    st,
                    pending_delayed_quarantine=st.pending_delayed_quarantine - {old_incarnation},
                )
                self.quarantine(
                    old_incarnation.address,
                    old_incarnation.uid,
                    "Cluster member removed, new incarnation joined",
                    True,
                )
                break
        return st

    def delayed_quarantine(
        self, m: Member, previous_status: MemberStatus, st: ClusterRemoteWatcherState
    ) -> ClusterRemoteWatcherState:
        if m.unique_address in st.pending_delayed_quarantine:
            st = replace(
                st, pending_delayed_quarantine=st.pending_delayed_quarantine - {m.unique_address}
            )
            self.quarantine(
                m.address,
                m.unique_address.uid,
                f"Cluster member removed, previous status [{_pekko_status(previous_status)}]",
                True,
            )
        return st

    def add_watch(
        self, watchee: ActorRef[Any], watcher: ActorRef[Any], st: ClusterRemoteWatcherState
    ) -> ClusterRemoteWatcherState:
        from ..cell import send_system_message  # cell imports remoting

        watchee_node = self.address_of(watchee)
        if watchee_node not in st.cluster_nodes and any(
            t.address == watchee_node for t in st.member_tombstones
        ):
            # node is not currently, but was previously part of cluster, trigger death watch
            # notification immediately
            self.log.debug(
                "Death watch for [%s] triggered immediately because member was removed from "
                "cluster",
                watchee,
            )
            send_system_message(watcher, DeathWatchNotification(watchee, False, True))
            return st
        return super().add_watch(watchee, watcher, st)

    def watch_node(
        self, watchee: ActorRef[Any], st: ClusterRemoteWatcherState
    ) -> ClusterRemoteWatcherState:
        if self.address_of(watchee) in st.cluster_nodes:
            return st
        return super().watch_node(watchee, st)

    def should_watch(self, watchee: ActorRef[Any], st: ClusterRemoteWatcherState) -> bool:
        return (
            self.address_of(watchee) in st.cluster_nodes
            or super().should_watch(watchee, st)
            or self.is_watch_outside_cluster_allowed(watchee)
        )

    def is_watch_outside_cluster_allowed(self, watchee: ActorRef[Any]) -> bool:
        """Allowed to watch some paths even though address not in cluster membership, i.e.
        remote watch. Needed for ShardCoordinator that has to watch old incarnations of region
        ActorRef from the recovered state."""
        address = self.address_of(watchee)
        if self.ctx.system.name != address.name:
            return False
        elements = watchee.path[len(address.root) :].split("/")[1:3]
        return "/" + "/".join(elements) + "/" in _WATCH_PATH_ALLOW_LIST

    def take_over_responsibility(
        self, address: Address, st: ClusterRemoteWatcherState
    ) -> ClusterRemoteWatcherState:
        """When a cluster node is added this class takes over the responsibility for watchees on
        that node already handled by super RemoteWatcher."""
        if address in st.watchee_by_nodes:
            self.log.debug("Cluster is taking over responsibility of node: [%s]", address)
            return self.unwatch_node(address, st)
        return st


def cluster_remote_watcher(
    failure_detector: FailureDetectorRegistry,
    heartbeat_interval: float,
    unreachable_reaper_interval: float,
    heartbeat_expected_response_after: float,
    cluster: Cluster,
) -> Behavior[Any]:
    """Pekko's ``ClusterRemoteWatcher.props``, at ``/system/remote-watcher`` on a cluster node."""

    @Behaviors.setup
    def setup(ctx: ActorContext[Any]) -> Behavior[Any]:
        # Pekko subscribes with the initial state as a snapshot; ohra's Subscribe sends it as
        # events. The two agree because this runs at system start, before the node joins, when
        # the state is still empty.
        cluster.subscriptions.tell(Subscribe(ctx.self, MemberEvent))
        cluster.subscriptions.tell(Subscribe(ctx.self, MemberTombstonesChanged))

        @Behaviors.with_timers
        def with_timers(timers: TimerScheduler[Any]) -> Behavior[Any]:
            return ClusterRemoteWatcher(
                ctx,
                timers,
                failure_detector,
                heartbeat_interval,
                unreachable_reaper_interval,
                heartbeat_expected_response_after,
                cluster,
            ).start(ClusterRemoteWatcherState({}, {}, frozenset(), {}))

        return with_timers

    return setup
