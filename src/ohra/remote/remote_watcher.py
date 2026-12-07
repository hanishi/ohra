"""Apache Pekko's ``RemoteWatcher`` (remote/src/main/scala/org/apache/pekko/remote/
RemoteWatcher.scala): the actor at ``/system/remote-watcher`` that watches remote actors on
behalf of local ones, heartbeats their nodes, and, when a node stops answering, quarantines it
and publishes ``AddressTerminated``. Internal."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any, ClassVar

from ..behavior import Behavior, Behaviors
from ..ref import ActorRef
from ..signals import PostStop, Signal, Terminated, address_terminated, existence_confirmed
from .control import HeartbeatMessage
from .remoting import Address, RemoteRef, UniqueAddress
from .serialization import remotable
from .sysmsg import DeathWatchNotification, Watch

if TYPE_CHECKING:
    from ..cell import TimerScheduler
    from ..cluster.failure_detector import FailureDetectorRegistry
    from ..context import ActorContext
    from .settings import WatchFailureDetectorSettings


@dataclass(frozen=True)
class WatchRemote:
    """Pekko's ``WatchRemote``: the local ``watcher`` watches the remote ``watchee``."""

    watchee: ActorRef[Any]
    watcher: ActorRef[Any]


@dataclass(frozen=True)
class UnwatchRemote:
    watchee: ActorRef[Any]
    watcher: ActorRef[Any]


@dataclass(frozen=True)
class HeartbeatTick:
    """Sent to itself every ``heartbeat_interval``."""


@dataclass(frozen=True)
class ReapUnreachableTick:
    """Sent to itself every ``unreachable_reaper_interval``."""


@dataclass(frozen=True)
class ExpectedFirstHeartbeat:
    """Sent to itself ``heartbeat_expected_response_after`` the first heartbeat to ``from_``."""

    from_: Address


@remotable
@dataclass(frozen=True)
class ArteryHeartbeat(HeartbeatMessage):
    """Pekko's ``ArteryHeartbeat``, to the remote watcher of a watched node; ``reply_to`` stands
    in for Pekko's ``sender()``."""

    reply_to: ActorRef[ArteryHeartbeatRsp]


@remotable
@dataclass(frozen=True)
class ArteryHeartbeatRsp(HeartbeatMessage):
    """Pekko's ``ArteryHeartbeatRsp(uid)``; ``from_`` carries the address Pekko reads from
    ``sender()`` with the uid."""

    from_: UniqueAddress


@dataclass(frozen=True)
class Stats:
    """For tests: what is watched. Compared by the two counts only, as Pekko's."""

    watching: int
    watching_nodes: int
    watching_refs: frozenset[tuple[ActorRef[Any], ActorRef[Any]]] = field(
        default=frozenset(), compare=False
    )
    watching_addresses: frozenset[Address] = field(default=frozenset(), compare=False)
    EMPTY: ClassVar[Stats]

    @staticmethod
    def counts(watching: int, watching_nodes: int) -> Stats:
        return Stats(watching, watching_nodes)


Stats.EMPTY = Stats.counts(0, 0)


@dataclass(frozen=True)
class GetStats:
    """For tests, Pekko's ``Stats`` request: answered with ``Stats``."""

    reply_to: ActorRef[Stats]


type RemoteWatcherCommand = (
    WatchRemote
    | UnwatchRemote
    | HeartbeatTick
    | ReapUnreachableTick
    | ExpectedFirstHeartbeat
    | ArteryHeartbeat
    | ArteryHeartbeatRsp
    | GetStats
)


@dataclass(frozen=True)
class RemoteWatcherState:
    """The remote watcher's state, passed to each of its methods and returned changed."""

    # actors this node watches: watchee -> its local watchers
    watching: Mapping[ActorRef[Any], frozenset[ActorRef[Any]]]
    # nodes this node expects heartbeats from: address -> its watchees
    watchee_by_nodes: Mapping[Address, frozenset[ActorRef[Any]]]
    unreachable: frozenset[Address]
    address_uids: Mapping[Address, int]


def watch_failure_detector(
    settings: WatchFailureDetectorSettings, clock: Callable[[], float]
) -> FailureDetectorRegistry:
    """Pekko's ``createRemoteWatcherFailureDetector``: a phi accrual detector per node, from
    ``watch_failure_detector``, with the heartbeat interval as the first heartbeat estimate."""
    from ..cluster.failure_detector import FailureDetectorRegistry, PhiAccrualFailureDetector

    return FailureDetectorRegistry(
        lambda: PhiAccrualFailureDetector(
            threshold=settings.threshold,
            max_sample_size=settings.max_sample_size,
            min_std_deviation=settings.min_std_deviation,
            acceptable_heartbeat_pause=settings.acceptable_heartbeat_pause,
            first_heartbeat_estimate=settings.heartbeat_interval,
            clock=clock,
        )
    )


class RemoteWatcher[S: RemoteWatcherState]:
    """Pekko's ``RemoteWatcher`` class, method for method, with its state passed in and returned
    rather than kept in fields. ``ClusterRemoteWatcher`` subclasses it, as the Scala class does."""

    def __init__(
        self,
        ctx: ActorContext[Any],
        timers: TimerScheduler[Any],
        failure_detector: FailureDetectorRegistry,
        heartbeat_interval: float,
        unreachable_reaper_interval: float,
        heartbeat_expected_response_after: float,
    ) -> None:
        remoting = ctx.system.remoting
        assert remoting is not None, "the remote watcher needs remoting"
        self.ctx = ctx
        self.timers = timers
        self.remoting = remoting
        self.log = ctx.log
        self.failure_detector = failure_detector
        self.heartbeat_interval = heartbeat_interval
        self.unreachable_reaper_interval = unreachable_reaper_interval
        self.heartbeat_expected_response_after = heartbeat_expected_response_after
        # this actor's path on any node: Pekko's RootActorPath(a) / self.path.elements
        self.elements = ctx.self.path[len(remoting.address.root) :]

    def start(self, st: S) -> Behavior[Any]:
        """Pekko's constructor: the heartbeat and reaper ticks, then ``receive``."""
        self.timers.start_timer_with_fixed_delay(
            "heartbeat", HeartbeatTick(), self.heartbeat_interval
        )
        self.timers.start_timer_with_fixed_delay(
            "reap", ReapUnreachableTick(), self.unreachable_reaper_interval
        )
        return self.behavior(st)

    def behavior(self, st: S) -> Behavior[Any]:
        def on_message(_: ActorContext[Any], msg: object) -> Behavior[Any]:
            new = self.receive(msg, st)
            return Behaviors.same if new is st else self.behavior(new)

        def on_signal(_: ActorContext[Any], sig: Signal) -> Behavior[Any]:
            if isinstance(sig, Terminated):
                return self.behavior(self.terminated(sig, st))
            if sig is PostStop:
                self.post_stop()
            return Behaviors.same

        return Behaviors.receive(on_message).receive_signal(on_signal)

    def post_stop(self) -> None:
        """Pekko's ``postStop``."""

    def receive(self, msg: object, st: S) -> S:
        match msg:
            case HeartbeatTick():
                self.send_heartbeat(st)
            case ArteryHeartbeat(reply_to):
                reply_to.tell(ArteryHeartbeatRsp(self.remoting.address))
            case ArteryHeartbeatRsp(from_):
                return self.receive_heartbeat_rsp(from_, st)
            case ReapUnreachableTick():
                return self.reap_unreachable(st)
            case ExpectedFirstHeartbeat(from_):
                self.trigger_first_heartbeat(from_, st)
            case WatchRemote(watchee, watcher):
                return self.add_watch(watchee, watcher, st)
            case UnwatchRemote(watchee, watcher):
                return self.remove_watch(watchee, watcher, st)
            case GetStats(reply_to):
                reply_to.tell(self.stats(st))
            case _:
                pass
        return st

    def receive_heartbeat_rsp(self, from_: UniqueAddress, st: S) -> S:
        address = from_.address
        if self.failure_detector.is_monitoring(address):
            self.log.debug("Received heartbeat rsp from [%s]", address)
        else:
            self.log.debug("Received first heartbeat rsp from [%s]", address)
        if address in st.watchee_by_nodes and address not in st.unreachable:
            if st.address_uids.get(address) != from_.uid:
                self.re_watch(address, st)
            st = replace(st, address_uids={**st.address_uids, address: from_.uid})
            self.failure_detector.heartbeat(address)
        return st

    def reap_unreachable(self, st: S) -> S:
        for a in st.watchee_by_nodes:
            if a not in st.unreachable and not self.failure_detector.is_available(a):
                self.log.warning("Detected unreachable: [%s]", a)
                self.quarantine(
                    a,
                    st.address_uids.get(a),
                    "Deemed unreachable by remote failure detector",
                    False,
                )
                self.publish_address_terminated(a)
                st = replace(st, unreachable=st.unreachable | {a})
        return st

    def publish_address_terminated(self, address: Address) -> None:
        self.log.debug("Publish AddressTerminated [%s]", address)
        self.ctx.system.address_terminated_topic.publish(address)

    def quarantine(self, address: Address, uid: int | None, reason: str, harmless: bool) -> None:
        self.remoting.quarantine(address, uid, reason, harmless)

    def should_watch(self, watchee: ActorRef[Any], st: S) -> bool:
        """Whether ``use_unsafe_remote_features_outside_cluster`` is on; the cluster's watcher
        overrides it."""
        return self.remoting.settings.use_unsafe_remote_features_outside_cluster

    def address_of(self, ref: ActorRef[Any]) -> Address:
        return ref.address if isinstance(ref, RemoteRef) else self.remoting.address.address

    def add_watch(self, watchee: ActorRef[Any], watcher: ActorRef[Any], st: S) -> S:
        assert watcher != self.ctx.self
        self.log.debug("Watching: [%s -> %s]", watcher, watchee)
        if self.should_watch(watchee, st):
            watchers = st.watching.get(watchee, frozenset())
            st = replace(st, watching={**st.watching, watchee: watchers | {watcher}})
            st = self.watch_node(watchee, st)
            # add watch from self, this will actually send a Watch to the target when necessary
            self.ctx.watch(watchee)
        else:
            self.remoting.warn_if_unsafe_deathwatch_without_cluster(watchee, watcher, "Watch")
        return st

    def watch_node(self, watchee: ActorRef[Any], st: S) -> S:
        address = self.address_of(watchee)
        if address not in st.watchee_by_nodes and address in st.unreachable:
            # first watch to that node after a previous unreachable
            st = replace(st, unreachable=st.unreachable - {address})
            self.failure_detector.remove(address)
        watchees = st.watchee_by_nodes.get(address, frozenset())
        return replace(st, watchee_by_nodes={**st.watchee_by_nodes, address: watchees | {watchee}})

    def remove_watch(self, watchee: ActorRef[Any], watcher: ActorRef[Any], st: S) -> S:
        assert watcher != self.ctx.self
        if not self.should_watch(watchee, st):
            self.remoting.warn_if_unsafe_deathwatch_without_cluster(watchee, watcher, "Unwatch")
            return st
        watchers = st.watching.get(watchee)
        if watchers is None:
            return st
        watchers -= {watcher}
        if watchers:
            return replace(st, watching={**st.watching, watchee: watchers})
        self.log.debug("Unwatching: [%s -> %s]", watcher, watchee)
        # clean up self watch when no more watchers of this watchee
        self.log.debug("Cleanup self watch of [%s]", watchee.path)
        self.ctx.unwatch(watchee)
        return self.remove_watchee(watchee, st)

    def remove_watchee(self, watchee: ActorRef[Any], st: S) -> S:
        address = self.address_of(watchee)
        st = replace(st, watching={k: v for k, v in st.watching.items() if k != watchee})
        watchees = st.watchee_by_nodes.get(address)
        if watchees is None:
            return st
        watchees -= {watchee}
        if watchees:
            return replace(st, watchee_by_nodes={**st.watchee_by_nodes, address: watchees})
        # unwatched last watchee on that node
        self.log.debug("Unwatched last watchee of node: [%s]", address)
        return self.unwatch_node(address, st)

    def unwatch_node(self, address: Address, st: S) -> S:
        self.failure_detector.remove(address)
        return replace(
            st,
            watchee_by_nodes={k: v for k, v in st.watchee_by_nodes.items() if k != address},
            address_uids={k: v for k, v in st.address_uids.items() if k != address},
        )

    def terminated(self, t: Terminated, st: S) -> S:
        from ..cell import send_system_message  # cell imports remoting

        watchee = t.ref
        self.log.debug("Watchee terminated: [%s]", watchee.path)
        # When watchee is stopped it sends DeathWatchNotification to this RemoteWatcher,
        # which will propagate it to all watchers of this watchee.
        # addressTerminated case is already handled by the watcher itself in DeathWatch
        if not address_terminated(t):
            for watcher in st.watching.get(watchee, ()):
                send_system_message(
                    watcher, DeathWatchNotification(watchee, existence_confirmed(t), False)
                )
        return self.remove_watchee(watchee, st)

    def send_heartbeat(self, st: S) -> None:
        for a in st.watchee_by_nodes:
            if a in st.unreachable:
                continue
            if self.failure_detector.is_monitoring(a):
                self.log.debug("Sending Heartbeat to [%s]", a)
            else:
                self.log.debug("Sending first Heartbeat to [%s]", a)
                # schedule the expected first heartbeat for later, which will give the
                # other side a chance to reply, and also trigger some resends if needed
                expected = ExpectedFirstHeartbeat(a)
                if not self.timers.is_timer_active(expected):
                    self.timers.start_single_timer(
                        expected, expected, self.heartbeat_expected_response_after
                    )
            RemoteRef[ArteryHeartbeat](f"{a.root}{self.elements}", self.remoting).tell(
                ArteryHeartbeat(self.ctx.self)
            )

    def trigger_first_heartbeat(self, address: Address, st: S) -> None:
        if address in st.watchee_by_nodes and not self.failure_detector.is_monitoring(address):
            self.log.debug("Trigger extra expected heartbeat from [%s]", address)
            self.failure_detector.heartbeat(address)

    def re_watch(self, address: Address, st: S) -> None:
        """To ensure that we receive heartbeat messages from the right actor system incarnation
        we send Watch again for the first HeartbeatRsp (containing the system UID) and if
        HeartbeatRsp contains a new system UID. Terminated will be triggered if the watchee
        (including correct Actor UID) does not exist."""
        from ..cell import send_system_message  # cell imports remoting

        for watchee in st.watchee_by_nodes.get(address, ()):
            self.log.debug("Re-watch [%s -> %s]", self.ctx.self.path, watchee.path)
            send_system_message(watchee, Watch(watchee, self.ctx.self))

    def stats(self, st: S) -> Stats:
        watch_set = frozenset((wee, wer) for wee, wers in st.watching.items() for wer in wers)
        return Stats(
            len(watch_set), len(st.watchee_by_nodes), watch_set, frozenset(st.watchee_by_nodes)
        )


def remote_watcher(
    failure_detector: FailureDetectorRegistry,
    heartbeat_interval: float,
    unreachable_reaper_interval: float,
    heartbeat_expected_response_after: float,
    *,
    quarantine: Callable[[Address, int | None, str, bool], None] | None = None,
    publish_address_terminated: Callable[[Address], None] | None = None,
) -> Behavior[RemoteWatcherCommand]:
    """Pekko's ``RemoteWatcher``. ``quarantine`` and ``publish_address_terminated`` stand in for
    its two overridable methods; by default they quarantine in remoting and publish on the
    system's AddressTerminatedTopic."""

    class _Watcher(RemoteWatcher[RemoteWatcherState]):
        def quarantine(
            self, address: Address, uid: int | None, reason: str, harmless: bool
        ) -> None:
            if quarantine is None:
                super().quarantine(address, uid, reason, harmless)
            else:
                quarantine(address, uid, reason, harmless)

        def publish_address_terminated(self, address: Address) -> None:
            if publish_address_terminated is None:
                super().publish_address_terminated(address)
            else:
                publish_address_terminated(address)

    @Behaviors.setup
    def setup(ctx: ActorContext[RemoteWatcherCommand]) -> Behavior[RemoteWatcherCommand]:
        @Behaviors.with_timers
        def with_timers(
            timers: TimerScheduler[RemoteWatcherCommand],
        ) -> Behavior[RemoteWatcherCommand]:
            return _Watcher(
                ctx,
                timers,
                failure_detector,
                heartbeat_interval,
                unreachable_reaper_interval,
                heartbeat_expected_response_after,
            ).start(RemoteWatcherState({}, {}, frozenset(), {}))

        return with_timers

    return setup
