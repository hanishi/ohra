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
from ..signals import Signal, Terminated, address_terminated, existence_confirmed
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
class _State:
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

    @Behaviors.setup
    def setup(ctx: ActorContext[RemoteWatcherCommand]) -> Behavior[RemoteWatcherCommand]:
        from ..cell import send_system_message  # cell imports remoting

        remoting = ctx.system.remoting
        assert remoting is not None, "the remote watcher needs remoting"
        log = ctx.log
        fd = failure_detector
        # this actor's path on any node: Pekko's RootActorPath(a) / self.path.elements
        elements = ctx.self.path[len(remoting.address.root) :]

        def do_quarantine(address: Address, uid: int | None, reason: str, harmless: bool) -> None:
            if quarantine is not None:
                quarantine(address, uid, reason, harmless)
            else:
                remoting.quarantine(address, uid, reason, harmless)

        def publish(address: Address) -> None:
            if publish_address_terminated is not None:
                publish_address_terminated(address)
            else:
                log.debug("Publish AddressTerminated [%s]", address)
                ctx.system.address_terminated_topic.publish(address)

        def should_watch(_watchee: ActorRef[Any]) -> bool:
            return remoting.settings.use_unsafe_remote_features_outside_cluster

        def address_of(ref: ActorRef[Any]) -> Address:
            return ref.address if isinstance(ref, RemoteRef) else remoting.address.address

        @Behaviors.with_timers
        def with_timers(
            timers: TimerScheduler[RemoteWatcherCommand],
        ) -> Behavior[RemoteWatcherCommand]:
            timers.start_timer_with_fixed_delay("heartbeat", HeartbeatTick(), heartbeat_interval)
            timers.start_timer_with_fixed_delay(
                "reap", ReapUnreachableTick(), unreachable_reaper_interval
            )

            def receive_heartbeat_rsp(from_: UniqueAddress, st: _State) -> _State:
                address = from_.address
                if fd.is_monitoring(address):
                    log.debug("Received heartbeat rsp from [%s]", address)
                else:
                    log.debug("Received first heartbeat rsp from [%s]", address)
                if address in st.watchee_by_nodes and address not in st.unreachable:
                    if st.address_uids.get(address) != from_.uid:
                        re_watch(address, st)
                    st = replace(st, address_uids={**st.address_uids, address: from_.uid})
                    fd.heartbeat(address)
                return st

            def reap_unreachable(st: _State) -> _State:
                for a in st.watchee_by_nodes:
                    if a not in st.unreachable and not fd.is_available(a):
                        log.warning("Detected unreachable: [%s]", a)
                        do_quarantine(
                            a,
                            st.address_uids.get(a),
                            "Deemed unreachable by remote failure detector",
                            False,
                        )
                        publish(a)
                        st = replace(st, unreachable=st.unreachable | {a})
                return st

            def add_watch(watchee: ActorRef[Any], watcher: ActorRef[Any], st: _State) -> _State:
                assert watcher != ctx.self
                log.debug("Watching: [%s -> %s]", watcher, watchee)
                if should_watch(watchee):
                    watchers = st.watching.get(watchee, frozenset())
                    st = replace(st, watching={**st.watching, watchee: watchers | {watcher}})
                    st = watch_node(watchee, st)
                    # add watch from self, this will actually send a Watch to the target
                    ctx.watch(watchee)
                else:
                    remoting.warn_if_unsafe_deathwatch_without_cluster(watchee, watcher, "Watch")
                return st

            def watch_node(watchee: ActorRef[Any], st: _State) -> _State:
                address = address_of(watchee)
                if address not in st.watchee_by_nodes and address in st.unreachable:
                    # first watch to that node after a previous unreachable
                    st = replace(st, unreachable=st.unreachable - {address})
                    fd.remove(address)
                watchees = st.watchee_by_nodes.get(address, frozenset())
                return replace(
                    st, watchee_by_nodes={**st.watchee_by_nodes, address: watchees | {watchee}}
                )

            def remove_watch(watchee: ActorRef[Any], watcher: ActorRef[Any], st: _State) -> _State:
                assert watcher != ctx.self
                if not should_watch(watchee):
                    remoting.warn_if_unsafe_deathwatch_without_cluster(watchee, watcher, "Unwatch")
                    return st
                watchers = st.watching.get(watchee)
                if watchers is None:
                    return st
                watchers -= {watcher}
                if watchers:
                    return replace(st, watching={**st.watching, watchee: watchers})
                log.debug("Unwatching: [%s -> %s]", watcher, watchee)
                # clean up self watch when no more watchers of this watchee
                log.debug("Cleanup self watch of [%s]", watchee.path)
                ctx.unwatch(watchee)
                return remove_watchee(watchee, st)

            def remove_watchee(watchee: ActorRef[Any], st: _State) -> _State:
                address = address_of(watchee)
                st = replace(st, watching={k: v for k, v in st.watching.items() if k != watchee})
                watchees = st.watchee_by_nodes.get(address)
                if watchees is None:
                    return st
                watchees -= {watchee}
                if watchees:
                    return replace(st, watchee_by_nodes={**st.watchee_by_nodes, address: watchees})
                # unwatched last watchee on that node
                log.debug("Unwatched last watchee of node: [%s]", address)
                return unwatch_node(address, st)

            def unwatch_node(address: Address, st: _State) -> _State:
                fd.remove(address)
                return replace(
                    st,
                    watchee_by_nodes={
                        k: v for k, v in st.watchee_by_nodes.items() if k != address
                    },
                    address_uids={k: v for k, v in st.address_uids.items() if k != address},
                )

            def terminated(t: Terminated, st: _State) -> _State:
                watchee = t.ref
                log.debug("Watchee terminated: [%s]", watchee.path)
                # When watchee is stopped it sends DeathWatchNotification to this RemoteWatcher,
                # which will propagate it to all watchers of this watchee.
                # addressTerminated case is already handled by the watcher itself in DeathWatch
                if not address_terminated(t):
                    for watcher in st.watching.get(watchee, ()):
                        send_system_message(
                            watcher,
                            DeathWatchNotification(watchee, existence_confirmed(t), False),
                        )
                return remove_watchee(watchee, st)

            def send_heartbeat(st: _State) -> None:
                for a in st.watchee_by_nodes:
                    if a in st.unreachable:
                        continue
                    if fd.is_monitoring(a):
                        log.debug("Sending Heartbeat to [%s]", a)
                    else:
                        log.debug("Sending first Heartbeat to [%s]", a)
                        # schedule the expected first heartbeat for later, which will give the
                        # other side a chance to reply, and also trigger some resends if needed
                        expected = ExpectedFirstHeartbeat(a)
                        if not timers.is_timer_active(expected):
                            timers.start_single_timer(
                                expected, expected, heartbeat_expected_response_after
                            )
                    RemoteRef[ArteryHeartbeat](f"{a.root}{elements}", remoting).tell(
                        ArteryHeartbeat(ctx.self)
                    )

            def trigger_first_heartbeat(address: Address, st: _State) -> None:
                if address in st.watchee_by_nodes and not fd.is_monitoring(address):
                    log.debug("Trigger extra expected heartbeat from [%s]", address)
                    fd.heartbeat(address)

            def re_watch(address: Address, st: _State) -> None:
                """To ensure that we receive heartbeat messages from the right actor system
                incarnation we send Watch again for the first HeartbeatRsp (containing the system
                UID) and if HeartbeatRsp contains a new system UID. Terminated will be triggered
                if the watchee (including correct Actor UID) does not exist."""
                for watchee in st.watchee_by_nodes.get(address, ()):
                    log.debug("Re-watch [%s -> %s]", ctx.self.path, watchee.path)
                    send_system_message(watchee, Watch(watchee, ctx.self))

            def stats(st: _State) -> Stats:
                watch_set = frozenset(
                    (wee, wer) for wee, wers in st.watching.items() for wer in wers
                )
                return Stats(
                    len(watch_set),
                    len(st.watchee_by_nodes),
                    watch_set,
                    frozenset(st.watchee_by_nodes),
                )

            def active(st: _State) -> Behavior[RemoteWatcherCommand]:
                def on_message(
                    ctx: ActorContext[RemoteWatcherCommand], msg: RemoteWatcherCommand
                ) -> Behavior[RemoteWatcherCommand]:
                    match msg:
                        case HeartbeatTick():
                            send_heartbeat(st)
                            return Behaviors.same
                        case ArteryHeartbeat(reply_to):
                            reply_to.tell(ArteryHeartbeatRsp(remoting.address))
                            return Behaviors.same
                        case ArteryHeartbeatRsp(from_):
                            return active(receive_heartbeat_rsp(from_, st))
                        case ReapUnreachableTick():
                            return active(reap_unreachable(st))
                        case ExpectedFirstHeartbeat(from_):
                            trigger_first_heartbeat(from_, st)
                            return Behaviors.same
                        case WatchRemote(watchee, watcher):
                            return active(add_watch(watchee, watcher, st))
                        case UnwatchRemote(watchee, watcher):
                            return active(remove_watch(watchee, watcher, st))
                        case GetStats(reply_to):
                            reply_to.tell(stats(st))
                            return Behaviors.same

                def on_signal(
                    ctx: ActorContext[RemoteWatcherCommand], sig: Signal
                ) -> Behavior[RemoteWatcherCommand]:
                    if isinstance(sig, Terminated):
                        return active(terminated(sig, st))
                    return Behaviors.same

                return Behaviors.receive(on_message).receive_signal(on_signal)

            return active(_State({}, {}, frozenset(), {}))

        return with_timers

    return setup
