"""Remote death watch between real nodes: Apache Pekko's RemoteNodeDeathWatchSpec,
RemoteNodeRestartDeathWatchSpec (remote-tests/src/multi-jvm/) and RemoteDeathWatchSpec
(remote/src/test/scala/org/apache/pekko/remote/artery/), the two SystemMessageDeliverySpec cases
that need watch, and the parts of DeathWatch.scala, EmptyLocalActorRef and
RemoteActorRef.sendSystemMessage that only a remote ref reaches.

The nodes share one process, so a test hands a node a ref with its uid directly, where Pekko's
specs ask with ``Identify``. Not ported: RemoteNodeDeathWatchSpec's slow scenario, which differs
from the fast one only by a 3 s sleep between steps; RemoteDeathWatchSpec's ``Identify`` case,
since ohra has no ``Identify``; and the DeathWatchSpec cases RemoteDeathWatchSpec mixes in, which
run ohra's cell unchanged and are covered by the local watch tests."""

import asyncio
import logging
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from typing import Any

import pytest

from ohra import (
    ActorContext,
    ActorRef,
    ActorSystem,
    Behavior,
    Behaviors,
    EventStream,
    Terminated,
    remotable,
)
from ohra.cell import _cell_of  # pyright: ignore[reportPrivateUsage]
from ohra.ref import FunctionRef
from ohra.patterns import ask
from ohra.remote import (
    Direction,
    QuarantinedEvent,
    RemoteSettings,
    Serialization,
    WatchFailureDetectorSettings,
)
from ohra.remote.association import Association
from ohra.remote.remote_watcher import GetStats, Stats, UnwatchRemote, WatchRemote
from ohra.remote.throttler import Blackhole, Throttler, Unthrottled
from ohra.testkit.multi_node_spec import crash
from ohra.remote.remoting import with_uid
from ohra.remote.serialization import Json
from ohra.remote.sysmsg import DeathWatchNotification, Unwatch, Watch
from tests.util import FAST_REMOTE, eventually, free_port

SETTINGS = replace(FAST_REMOTE, system_message_resend_interval=0.05)
FAST_WATCH = WatchFailureDetectorSettings(
    heartbeat_interval=0.05,
    acceptable_heartbeat_pause=0.5,
    unreachable_nodes_reaper_interval=0.05,
    expected_response_after=0.1,
)
WATCH = replace(
    SETTINGS, use_unsafe_remote_features_outside_cluster=True, watch_failure_detector=FAST_WATCH
)
# a failure detector that never judges within a test: a Terminated then comes from the
# watched node's DeathWatchNotification
PATIENT = replace(WATCH, watch_failure_detector=replace(FAST_WATCH, acceptable_heartbeat_pause=30))


@remotable
@dataclass(frozen=True)
class Note:
    text: str


@dataclass(frozen=True)
class Spawn:
    name: str
    behavior: Behavior[Any]
    made: asyncio.Future[ActorRef[Any]]


@dataclass(frozen=True)
class Stop:
    ref: ActorRef[Any]


def parent() -> Behavior[Any]:
    """A guardian that spawns and stops children on request."""

    @Behaviors.receive
    def on_message(ctx: ActorContext[Any], msg: Any) -> Behavior[Any]:
        match msg:
            case Spawn(name, behavior, made):
                made.set_result(ctx.spawn(behavior, name))
            case Stop(ref):
                ctx.stop(ref)
            case _:
                pass
        return Behaviors.same

    return on_message


async def spawn(
    system: ActorSystem[Any], name: str, behavior: Behavior[Any] | None = None
) -> ActorRef[Any]:
    made: asyncio.Future[ActorRef[Any]] = asyncio.get_running_loop().create_future()
    system.tell(Spawn(name, behavior or Behaviors.ignore, made))
    return await made


async def stopped(system: ActorSystem[Any], ref: ActorRef[Any]) -> None:
    """Stops the child ``ref`` and waits until its path#uid no longer resolves."""
    system.tell(Stop(ref))

    def gone() -> bool:
        try:
            system.resolve(with_uid(ref.path, ref.uid))
        except LookupError:
            return True
        return False

    await eventually(gone)


def with_adapter(made: asyncio.Future[ActorRef[Any]]) -> Behavior[Any]:
    """An actor that hands out a message adapter of its own."""

    def setup(ctx: ActorContext[Any]) -> Behavior[Any]:
        made.set_result(ctx.message_adapter(lambda m: m))
        return Behaviors.ignore

    return Behaviors.setup(setup)


@dataclass(frozen=True)
class WatchIt:
    watchee: ActorRef[Any]
    custom: object = None


@dataclass(frozen=True)
class UnwatchIt:
    watchee: ActorRef[Any]


def prober(events: list[object]) -> Behavior[Any]:
    """Watches and unwatches on request; records each Terminated's ref and each custom
    termination message, as Pekko's ProbeActor forwards them."""

    def on_message(ctx: ActorContext[Any], msg: Any) -> Behavior[Any]:
        match msg:
            case WatchIt(watchee, None):
                ctx.watch(watchee)
            case WatchIt(watchee, custom):
                ctx.watch_with(watchee, custom)
            case UnwatchIt(watchee):
                ctx.unwatch(watchee)
            case other:
                events.append(other)
        return Behaviors.same

    def on_signal(ctx: ActorContext[Any], sig: object) -> Behavior[Any]:
        if isinstance(sig, Terminated):
            events.append(sig.ref)
        return Behaviors.same

    return Behaviors.receive(on_message).receive_signal(on_signal)


def recording_remote_watcher(system: ActorSystem[Any]) -> list[object]:
    """Stands a recording ref in for the system's remote watcher."""
    assert system.remoting is not None
    got: list[object] = []
    system.remoting.remote_watcher = FunctionRef(f"{system.path}/rw", got.append)
    return got


@asynccontextmanager
async def node(
    name: str,
    behavior: Behavior[Any] | None = None,
    port: int | None = None,
    settings: RemoteSettings = SETTINGS,
) -> AsyncGenerator[ActorSystem[Any]]:
    address = ("127.0.0.1", port or free_port())
    async with ActorSystem(behavior or parent(), name, address=address, remote=settings) as system:
        yield system


def frames(system: ActorSystem[Any]) -> list[dict[str, Json]]:
    """Every frame ``system`` receives, before it is handled."""
    remoting = system.remoting
    assert remoting is not None
    handle = remoting._handle  # pyright: ignore[reportPrivateUsage]
    seen: list[dict[str, Json]] = []

    def recording(frame: Json) -> None:
        if isinstance(frame, dict):
            seen.append(frame)
        handle(frame)

    remoting._handle = recording  # pyright: ignore[reportPrivateUsage]
    return seen


def notifications(system: ActorSystem[Any]) -> list[DeathWatchNotification]:
    """The DeathWatchNotifications ``system`` receives, once per sequence number."""
    remoting = system.remoting
    assert remoting is not None
    handle = remoting._handle  # pyright: ignore[reportPrivateUsage]
    by_seq: dict[int, DeathWatchNotification] = {}
    got: list[DeathWatchNotification] = []

    def recording(frame: Json) -> None:
        if isinstance(frame, dict) and frame.get("kind") == "sys":
            msg = Serialization.decode(frame.get("message"), remoting.resolve_payload)
            seq = frame.get("seq")
            if isinstance(msg, DeathWatchNotification) and isinstance(seq, int):
                if seq not in by_seq:
                    by_seq[seq] = msg
                    got.append(msg)
        handle(frame)

    remoting._handle = recording  # pyright: ignore[reportPrivateUsage]
    return got


def association(a: ActorSystem[Any], b: ActorSystem[Any]) -> Association:
    assert a.remoting is not None and b.address is not None
    return a.remoting.association(b.address.address)


async def all_acked(a: ActorSystem[Any], b: ActorSystem[Any], n: int) -> None:
    """``n`` system messages from ``a`` to ``b`` were numbered and acked, so each is in its
    cell's queue."""
    delivery = association(a, b).system_delivery
    await eventually(lambda: delivery.seq_no == n and not delivery.unacknowledged)


def send(a: ActorSystem[Any], to: ActorRef[Any], msg: object) -> None:
    assert a.remoting is not None
    a.remoting.send(to.path, msg, to.uid)


def remote(a: ActorSystem[Any], path: str, uid: int) -> Any:
    """``a``'s ref to the actor at ``path`` with ``uid``, as a ref in a message would decode."""
    return a.resolve(with_uid(path, uid))


async def test_a_watch_travels_as_a_numbered_system_frame():
    async with node("a") as a, node("b") as b:
        assert a.remoting is not None
        seen = frames(b)
        watchee = remote(a, b.path, b.uid)
        a.remoting.send(watchee.path, Watch(watchee, a), watchee.uid)
        await eventually(lambda: any(f.get("kind") == "sys" for f in seen))
        (sys,) = [f for f in seen if f.get("kind") == "sys"]
        assert sys["seq"] == 1


async def test_a_remote_ref_knows_its_address():
    async with node("a") as a, node("b") as b:
        assert b.address is not None
        assert a.resolve(f"{b.path}/x").address == b.address.address


# --- the watched side: a remote watcher in the cell (Pekko's DeathWatch.scala) -----------------


async def test_a_remote_watcher_is_told_when_the_actor_stops():
    async with node("a") as a, node("b") as b:
        got = notifications(a)
        subject = await spawn(b, "subject")
        watchee = remote(a, subject.path, subject.uid)
        send(a, watchee, Watch(watchee, a))
        await all_acked(a, b, 1)
        await stopped(b, subject)
        await eventually(lambda: got == [DeathWatchNotification(watchee, True, False)])


async def test_an_unwatched_actor_tells_no_remote_watcher():
    async with node("a") as a, node("b") as b:
        got = notifications(a)
        seen = frames(a)
        subject = await spawn(b, "subject")
        watchee = remote(a, subject.path, subject.uid)
        send(a, watchee, Watch(watchee, a))
        send(a, watchee, Unwatch(watchee, a))
        await all_acked(a, b, 2)
        await stopped(b, subject)
        b.resolve(a.path).tell(Note("after"))
        await eventually(lambda: any(f.get("kind") == "msg" for f in seen))
        assert got == []


async def test_a_watch_of_a_stopped_actor_is_answered_at_once():
    async with node("a") as a, node("b") as b:
        got = notifications(a)
        subject = await spawn(b, "subject")
        await stopped(b, subject)
        watchee = remote(a, subject.path, subject.uid)
        send(a, watchee, Watch(watchee, a))
        await eventually(lambda: got == [DeathWatchNotification(watchee, False, False)])


async def test_a_watch_of_an_actor_replaced_at_its_path_is_answered_at_once():
    async with node("a") as a, node("b") as b:
        got = notifications(a)
        old = await spawn(b, "subject")
        await stopped(b, old)
        new = await spawn(b, "subject")
        assert new.uid != old.uid
        watchee = remote(a, old.path, old.uid)
        send(a, watchee, Watch(watchee, a))
        await eventually(lambda: got == [DeathWatchNotification(watchee, False, False)])


async def test_a_remotely_watched_message_adapter_reports_itself():
    async with node("a") as a, node("b") as b:
        got = notifications(a)
        made: asyncio.Future[ActorRef[Any]] = asyncio.get_running_loop().create_future()
        owner = await spawn(b, "owner", with_adapter(made))
        adapter = await made
        watchee = remote(a, adapter.path, adapter.uid)
        send(a, watchee, Watch(watchee, a))
        await all_acked(a, b, 1)
        await stopped(b, owner)
        await eventually(lambda: got == [DeathWatchNotification(watchee, True, False)])


async def test_an_illegal_watch_is_logged_and_ignored(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.WARNING)
    async with node("a") as a, node("b") as b:
        got = notifications(a)
        seen = frames(a)
        x = await spawn(b, "x")
        y = await spawn(b, "y")
        send(a, remote(a, x.path, x.uid), Watch(remote(a, y.path, y.uid), a))
        await all_acked(a, b, 1)
        await eventually(lambda: "BUG: illegal Watch(" in caplog.text)
        await stopped(b, x)
        await stopped(b, y)
        b.resolve(a.path).tell(Note("after"))
        await eventually(lambda: any(f.get("kind") == "msg" for f in seen))
        assert got == []


# --- the watching side: Pekko's RemoteActorRef.sendSystemMessage and AddressTerminated -------


async def test_without_a_remote_watcher_a_watch_logs_pekkos_warning_and_sends_nothing(
    caplog: pytest.LogCaptureFixture,
):
    caplog.set_level(logging.WARNING)
    async with node("a") as a, node("b") as b:
        seen = frames(b)
        subject = await spawn(b, "subject")
        watcher = await spawn(a, "watcher", prober([]))
        watcher.tell(WatchIt(remote(a, subject.path, subject.uid)))
        await eventually(lambda: "Dropped remote Watch: disabled for [" in caplog.text)
        a.resolve(b.path).tell(Note("after"))
        await eventually(lambda: any(f.get("kind") == "msg" for f in seen))
        assert not [f for f in seen if f.get("kind") == "sys"]


async def test_a_watch_goes_to_the_remote_watcher():
    async with node("a") as a, node("b") as b:
        got = recording_remote_watcher(a)
        watchee = remote(a, f"{b.path}/subject", 7)
        watcher = await spawn(a, "watcher", prober([]))
        watcher.tell(WatchIt(watchee))
        await eventually(lambda: got == [WatchRemote(watchee, watcher)])
        watcher.tell(UnwatchIt(watchee))
        await eventually(lambda: got[1:] == [UnwatchRemote(watchee, watcher)])
        watcher.tell(WatchIt(watchee))
        await eventually(lambda: len(got) == 3)
        await stopped(a, watcher)
        assert got[2:] == [WatchRemote(watchee, watcher), UnwatchRemote(watchee, watcher)]


async def test_address_terminated_terminates_the_watchees_at_that_address():
    async with node("a") as a, node("b") as b:
        assert b.address is not None
        recording_remote_watcher(a)
        events: list[object] = []
        first = remote(a, f"{b.path}/first", 7)
        second = remote(a, f"{b.path}/second", 8)
        watcher = await spawn(a, "watcher", prober(events))
        watcher.tell(WatchIt(first))
        watcher.tell(WatchIt(second, "second is gone"))
        await eventually(lambda: _cell_of(watcher) in a.address_terminated_topic._subscribers)  # pyright: ignore[reportPrivateUsage]
        a.address_terminated_topic.publish(b.address.address)
        await eventually(
            lambda: sorted(map(str, events)) == sorted([str(first), "second is gone"])
        )


async def test_address_terminated_forgets_the_watchers_at_that_address():
    async with node("a") as a, node("b") as b:
        assert a.address is not None
        got = notifications(a)
        seen = frames(a)
        subject = await spawn(b, "subject")
        watchee = remote(a, subject.path, subject.uid)
        send(a, watchee, Watch(watchee, a))
        await all_acked(a, b, 1)
        b.address_terminated_topic.publish(a.address.address)
        await stopped(b, subject)
        b.resolve(a.path).tell(Note("after"))
        await eventually(lambda: any(f.get("kind") == "msg" for f in seen))
        assert got == []


async def test_a_cell_subscribes_only_while_it_watches_a_remote_ref():
    async with node("a") as a, node("b") as b:
        recording_remote_watcher(a)
        watchee = remote(a, f"{b.path}/subject", 7)
        watcher = await spawn(a, "watcher", prober([]))
        cell = _cell_of(watcher)
        subscribers = a.address_terminated_topic._subscribers  # pyright: ignore[reportPrivateUsage]
        watcher.tell(WatchIt(watchee))
        await eventually(lambda: cell in subscribers)
        watcher.tell(UnwatchIt(watchee))
        await eventually(lambda: cell not in subscribers)


async def test_a_cell_unsubscribes_when_its_remote_watchee_terminates():
    async with node("a", settings=PATIENT) as a, node("b", settings=PATIENT) as b:
        events: list[object] = []
        watcher = await spawn(a, "watcher", prober(events))
        subject = await spawn(b, "subject")
        ref = remote(a, subject.path, subject.uid)
        cell = _cell_of(watcher)
        subscribers = a.address_terminated_topic._subscribers  # pyright: ignore[reportPrivateUsage]
        watcher.tell(WatchIt(ref))
        await eventually(lambda: cell in subscribers)
        await stopped(b, subject)
        await eventually(lambda: events == [ref])
        assert cell not in subscribers


# --- end to end, through /system/remote-watcher ------------------------------------------------


async def remote_watcher_stats(system: ActorSystem[Any]) -> Stats:
    assert system.remoting is not None and system.remoting.remote_watcher is not None
    return await ask(system.remoting.remote_watcher, GetStats, 1.0)


async def assert_cleanup(*systems: ActorSystem[Any], timeout: float = 5.0) -> None:
    """Pekko's assertCleanup: each remote watcher watches nothing, within ``timeout``."""
    deadline = asyncio.get_running_loop().time() + timeout
    for system in systems:
        while await remote_watcher_stats(system) != Stats.EMPTY:
            assert asyncio.get_running_loop().time() < deadline, "remote watcher not cleaned up"
            await asyncio.sleep(0.01)


async def watching(system: ActorSystem[Any], counts: Stats, timeout: float = 2.0) -> None:
    """Waits until the remote watcher of ``system`` watches as ``counts`` says."""
    deadline = asyncio.get_running_loop().time() + timeout
    while await remote_watcher_stats(system) != counts:
        assert asyncio.get_running_loop().time() < deadline, "watch not established"
        await asyncio.sleep(0.01)


@dataclass(frozen=True)
class Sync:
    n: int


async def settled(prober_ref: ActorRef[Any], events: list[object], n: int) -> None:
    """Every message the prober got before now is recorded: a Sync behind them comes back."""
    prober_ref.tell(Sync(n))
    await eventually(lambda: Sync(n) in events)
    events.remove(Sync(n))


async def test_receive_terminated_when_remote_actor_is_stopped():
    async with (
        node("first", settings=WATCH) as first,
        node("second", settings=WATCH) as second,
        node("third", settings=WATCH) as third,
    ):
        events: list[object] = []
        watcher = await spawn(first, "watcher1", prober(events))
        subject = await spawn(second, "subject1")
        ref = remote(first, subject.path, subject.uid)
        watcher.tell(WatchIt(ref))
        await watching(first, Stats.counts(1, 1))
        await stopped(second, subject)
        await eventually(lambda: events == [ref])
        await assert_cleanup(first, second, third)


async def test_cleanup_after_watch_unwatch():
    async with (
        node("first", settings=WATCH) as first,
        node("second", settings=WATCH) as second,
        node("third", settings=WATCH) as third,
    ):
        watcher = await spawn(first, "watcher2", prober([]))
        subject = await spawn(second, "subject2")
        ref = remote(first, subject.path, subject.uid)
        watcher.tell(WatchIt(ref))
        await watching(first, Stats.counts(1, 1))
        watcher.tell(UnwatchIt(ref))
        await assert_cleanup(first, second, third)


async def test_cleanup_after_bi_directional_watch_unwatch():
    async with (
        node("first", settings=WATCH) as first,
        node("second", settings=WATCH) as second,
        node("third", settings=WATCH) as third,
    ):
        pairs: list[tuple[ActorRef[Any], ActorRef[Any]]] = []
        for me, other in ((first, second), (second, first)):
            watcher = await spawn(me, "watcher3", prober([]))
            subject = await spawn(other, "subject3")
            pairs.append((watcher, remote(me, subject.path, subject.uid)))
        for (watcher, ref), me in zip(pairs, (first, second), strict=True):
            watcher.tell(WatchIt(ref))
            await watching(me, Stats.counts(1, 1))
        for watcher, ref in pairs:
            watcher.tell(UnwatchIt(ref))
        await assert_cleanup(first, second, third)


async def test_cleanup_after_bi_directional_watch_stop_unwatch():
    async with (
        node("first", settings=WATCH) as first,
        node("second", settings=WATCH) as second,
        node("third", settings=WATCH) as third,
    ):
        sides = ((first, second), (second, first))
        w1_events: list[list[object]] = [[], []]
        w2_events: list[list[object]] = [[], []]
        w1s: list[ActorRef[Any]] = []
        w2s: list[ActorRef[Any]] = []
        s1s: list[ActorRef[Any]] = []
        s2s: list[ActorRef[Any]] = []
        for i, (me, _) in enumerate(sides):
            w1s.append(await spawn(me, "w1", prober(w1_events[i])))
            w2s.append(await spawn(me, "w2", prober(w2_events[i])))
            s1s.append(await spawn(me, "s1"))
            s2s.append(await spawn(me, "s2"))
        subjects1 = [
            remote(first, s1s[1].path, s1s[1].uid),
            remote(second, s1s[0].path, s1s[0].uid),
        ]
        subjects2 = [
            remote(first, s2s[1].path, s2s[1].uid),
            remote(second, s2s[0].path, s2s[0].uid),
        ]
        for i, (me, _) in enumerate(sides):
            w1s[i].tell(WatchIt(subjects1[i]))
            w2s[i].tell(WatchIt(subjects2[i]))
            await watching(me, Stats.counts(2, 1))
        for i, (me, _) in enumerate(sides):
            w1s[i].tell(UnwatchIt(subjects1[i]))
            await watching(me, Stats.counts(1, 1))
        for i, (me, _) in enumerate(sides):
            await stopped(me, s1s[i])
        for i, (me, _) in enumerate(sides):
            await stopped(me, s2s[i])
        for i in range(2):
            await eventually(lambda i=i: w2_events[i] == [subjects2[i]])
        await assert_cleanup(first, second, third)
        for i in range(2):
            await settled(w1s[i], w1_events[i], i)
            assert w1_events[i] == []


async def test_cleanup_after_stop():
    async with (
        node("first", settings=WATCH) as first,
        node("second", settings=WATCH) as second,
        node("third", settings=WATCH) as third,
    ):
        a_events: list[list[object]] = [[], [], []]
        b_events: list[list[object]] = [[], [], []]
        a = [await spawn(first, f"a{i + 1}", prober(a_events[i])) for i in range(3)]
        b = [await spawn(second, f"b{i + 1}", prober(b_events[i])) for i in range(3)]
        ra = [remote(second, x.path, x.uid) for x in a]
        rb = [remote(first, x.path, x.uid) for x in b]
        a[0].tell(WatchIt(rb[0]))
        a[0].tell(WatchIt(rb[1]))
        a[1].tell(WatchIt(rb[1]))
        a[2].tell(WatchIt(rb[2]))
        b[0].tell(WatchIt(ra[0]))
        b[0].tell(WatchIt(ra[1]))
        b[1].tell(WatchIt(ra[1]))
        b[2].tell(WatchIt(ra[2]))
        b[2].tell(WatchIt(ra[2]))
        await watching(first, Stats.counts(4, 1))
        await watching(second, Stats.counts(4, 1))
        a[1].tell(UnwatchIt(rb[1]))
        b[1].tell(UnwatchIt(ra[1]))
        await watching(first, Stats.counts(3, 1))
        await watching(second, Stats.counts(3, 1))
        for x in a:
            await stopped(first, x)
        await eventually(lambda: set(b_events[0]) == {ra[0], ra[1]} and b_events[2] == [ra[2]])
        await assert_cleanup(first, second, third)
        await settled(b[1], b_events[1], 0)
        assert b_events[1] == [] and len(b_events[0]) == 2


async def test_receive_terminated_when_watched_node_crash():
    async with (
        node("first", settings=WATCH) as first,
        node("second", settings=WATCH) as second,
        node("third", settings=WATCH) as third,
    ):
        events: list[object] = []
        watcher = await spawn(first, "watcher6", prober(events))
        watcher2 = await spawn(first, "watcher6b", prober([]))
        subject = await spawn(second, "subject6")
        ref = remote(first, subject.path, subject.uid)
        watcher.tell(WatchIt(ref))
        watcher2.tell(WatchIt(ref))
        await watching(first, Stats.counts(2, 1))
        watcher2.tell(UnwatchIt(ref))
        await watching(first, Stats.counts(1, 1))
        await crash(second)
        await eventually(lambda: events == [ref], timeout=5.0)
        await assert_cleanup(first, third)


async def test_cleanup_when_watching_node_crash():
    async with (
        node("first", settings=WATCH) as first,
        node("third", settings=WATCH) as third,
    ):
        watcher = await spawn(third, "watcher7", prober([]))
        subject = await spawn(first, "subject7")
        watcher.tell(WatchIt(remote(third, subject.path, subject.uid)))
        await watching(third, Stats.counts(1, 1))
        await crash(third)
        await assert_cleanup(first, timeout=20.0)


async def test_receive_terminated_when_remote_actor_system_is_restarted():
    port = free_port()
    async with node("first", settings=WATCH) as first:
        assert first.remoting is not None
        events: list[object] = []
        watcher = await spawn(first, "watcher", prober(events))
        async with node("second", port=port, settings=WATCH) as second:
            subject = await spawn(second, "subject")
            ref = remote(first, subject.path, subject.uid)
            watcher.tell(WatchIt(ref))
            await watching(first, Stats.counts(1, 1))
            assert second.remoting is not None and first.address is not None
            second.remoting.throttler = throttler = Throttler()
            throttler.set_throttle("127.0.0.1", first.address.port, Direction.SEND, Blackhole())
        async with node("second", port=port, settings=WATCH) as second:
            await spawn(second, "subject")
            await eventually(lambda: events == [ref], timeout=15.0)


async def test_receive_terminated_when_system_of_deserialized_ref_is_not_running(
    caplog: pytest.LogCaptureFixture,
):
    caplog.set_level(logging.WARNING)
    # as Pekko's spec: the handshake timeout must still be longer than failure detection
    async with node("a", settings=replace(WATCH, handshake_timeout=10.0)) as a:
        events: list[object] = []
        ref = a.resolve(f"ohra://OtherSystem@127.0.0.1:{free_port()}/user/foo/bar#1752527294")
        watcher = await spawn(a, "watcher", prober(events))
        watcher.tell(WatchIt(ref))
        await eventually(lambda: events == [ref], timeout=10.0)
        # no real quarantine when the uid is unknown
        assert caplog.text.count("Detected unreachable") == 1
        assert caplog.text.count("ignored because unknown UID") == 1


async def test_receive_terminated_when_watched_node_is_unknown_host():
    async with node("a", settings=WATCH) as a:
        events: list[object] = []
        ref = a.resolve("ohra://a@unknownhost.invalid:7355/user/subject")
        watcher = await spawn(a, "observer2", prober(events))
        watcher.tell(WatchIt(ref))
        await eventually(lambda: events == [ref], timeout=10.0)


# SystemMessageDeliverySpec's cases that need watch


async def test_system_messages_are_delivered_with_real_actors():
    async with node("a", settings=PATIENT) as a, node("b", settings=PATIENT) as b:
        events: list[object] = []
        watcher = await spawn(a, "watcher", prober(events))
        echo = await spawn(b, "echo")
        ref = remote(a, echo.path, echo.uid)
        watcher.tell(WatchIt(ref))
        await watching(a, Stats.counts(1, 1))
        await stopped(b, echo)
        await eventually(lambda: events == [ref])


async def test_system_messages_are_flushed_on_shutdown():
    async with node("a", settings=PATIENT) as a:
        events: list[object] = []
        watcher = await spawn(a, "watcher", prober(events))
        async with node("c", settings=PATIENT) as c:
            echo = await spawn(c, "echo")
            ref = remote(a, echo.path, echo.uid)
            watcher.tell(WatchIt(ref))
            await watching(a, Stats.counts(1, 1))
        # the DeathWatchNotification is sent from c; failure detection would take 30 s
        await eventually(lambda: events == [ref], timeout=3.0)


async def test_a_dropped_connection_mid_stream_loses_no_watch():
    async with node("a", settings=PATIENT) as a, node("b", settings=PATIENT) as b:
        assert a.remoting is not None and b.address is not None
        events: list[object] = []
        watcher = await spawn(a, "watcher", prober(events))
        subject = await spawn(b, "subject")
        ref = remote(a, subject.path, subject.uid)
        await all_acked_handshake(a, b)
        a.remoting.throttler = throttler = Throttler()
        throttler.set_throttle("127.0.0.1", b.address.port, Direction.SEND, Blackhole())
        watcher.tell(WatchIt(ref))
        await watching(a, Stats.counts(1, 1))
        await eventually(lambda: bool(association(a, b).system_delivery.unacknowledged))
        throttler.set_throttle("127.0.0.1", b.address.port, Direction.SEND, Unthrottled())
        await eventually(lambda: not association(a, b).system_delivery.unacknowledged)
        await stopped(b, subject)
        await eventually(lambda: events == [ref])


async def all_acked_handshake(a: ActorSystem[Any], b: ActorSystem[Any]) -> None:
    a.resolve(f"{b.path}/nobody").tell(Note("hello"))
    await eventually(lambda: association(a, b).state.unique_remote_address is not None)


# Review focus


async def test_watching_a_ref_without_a_uid_gets_terminated():
    async with node("a", settings=WATCH) as a, node("b", settings=WATCH) as b:
        events: list[object] = []
        watcher = await spawn(a, "watcher", prober(events))
        subject = await spawn(b, "subject")
        plain = a.resolve(subject.path)
        assert plain.uid == 0
        watcher.tell(WatchIt(plain))
        await watching(a, Stats.counts(1, 1))
        await stopped(b, subject)
        await eventually(lambda: events == [plain])
        await assert_cleanup(a)


async def test_watch_with_is_delivered_once_when_the_node_is_judged_dead():
    async with node("a", settings=WATCH) as a:
        events: list[object] = []
        watcher = await spawn(a, "watcher", prober(events))
        async with node("b", settings=WATCH) as b:
            subject = await spawn(b, "subject")
            watcher.tell(WatchIt(remote(a, subject.path, subject.uid), "gone"))
            await watching(a, Stats.counts(1, 1))
            await crash(b)
        await eventually(lambda: events == ["gone"], timeout=5.0)
        await assert_cleanup(a)
        await settled(watcher, events, 0)
        assert events == ["gone"]


async def test_a_short_blackhole_is_not_a_death():
    async with node("a", settings=WATCH) as a, node("b", settings=WATCH) as b:
        assert a.remoting is not None and b.remoting is not None
        assert a.address is not None and b.address is not None
        quarantined: list[object] = []
        a.event_stream.tell(
            EventStream.Subscribe(QuarantinedEvent, FunctionRef("q", quarantined.append))
        )
        events: list[object] = []
        watcher = await spawn(a, "watcher", prober(events))
        subject = await spawn(b, "subject")
        ref = remote(a, subject.path, subject.uid)
        watcher.tell(WatchIt(ref))
        await watching(a, Stats.counts(1, 1))
        a.remoting.throttler = ta = Throttler()
        b.remoting.throttler = tb = Throttler()
        ta.set_throttle("127.0.0.1", b.address.port, Direction.BOTH, Blackhole())
        tb.set_throttle("127.0.0.1", a.address.port, Direction.BOTH, Blackhole())
        await asyncio.sleep(0.2)  # shorter than acceptable_heartbeat_pause (0.5 s)
        ta.set_throttle("127.0.0.1", b.address.port, Direction.BOTH, Unthrottled())
        tb.set_throttle("127.0.0.1", a.address.port, Direction.BOTH, Unthrottled())
        await asyncio.sleep(0.6)  # past the pause, with heartbeats answered again
        assert events == [] and quarantined == []
        await stopped(b, subject)
        await eventually(lambda: events == [ref])
        assert quarantined == []


async def test_watching_an_actor_on_a_quarantined_node_gets_terminated():
    async with node("a", settings=WATCH) as a, node("b", settings=WATCH) as b:
        assert a.remoting is not None and b.address is not None
        await all_acked_handshake(a, b)
        a.remoting.quarantine(b.address.address, b.address.uid, "test")
        events: list[object] = []
        watcher = await spawn(a, "watcher", prober(events))
        subject = await spawn(b, "subject")
        ref = remote(a, subject.path, subject.uid)
        watcher.tell(WatchIt(ref))
        await eventually(lambda: events == [ref], timeout=5.0)


async def test_terminating_a_watching_system_is_prompt():
    async with node("b", settings=WATCH) as b:
        subject = await spawn(b, "subject")
        a = ActorSystem(parent(), "a", address=("127.0.0.1", free_port()), remote=WATCH)
        async with a:
            watcher = await spawn(a, "watcher", prober([]))
            watcher.tell(WatchIt(remote(a, subject.path, subject.uid)))
            await watching(a, Stats.counts(1, 1))
            started = asyncio.get_running_loop().time()
        assert asyncio.get_running_loop().time() - started < 2.0


async def watched_both_ways(
    a: ActorSystem[Any], b: ActorSystem[Any], watch: Callable[[ActorRef[Any], ActorRef[Any]], None]
) -> tuple[ActorRef[Any], ActorRef[Any], ActorRef[Any]]:
    """Spawns a subject on ``b``; ``watch(plain, with_uid)`` watches it from ``a`` by its plain
    path and by ``path#uid``. Returns once both watches and the remote watcher's re-watch of each,
    on the first heartbeat response, are acked: the state a watch is in for most of its life."""
    subject = await spawn(b, "subject")
    plain = a.resolve(subject.path)
    uidd = remote(a, subject.path, subject.uid)
    watch(plain, uidd)
    await watching(a, Stats.counts(2, 1))
    await all_acked(a, b, 4)
    return subject, plain, uidd


async def test_a_plain_and_a_uid_watch_from_one_node_are_both_terminated():
    async with node("a", settings=PATIENT) as a, node("b", settings=PATIENT) as b:
        e1: list[object] = []
        e2: list[object] = []
        w1 = await spawn(a, "w1", prober(e1))
        w2 = await spawn(a, "w2", prober(e2))

        def watch(plain: ActorRef[Any], uidd: ActorRef[Any]) -> None:
            w1.tell(WatchIt(uidd))
            w2.tell(WatchIt(plain))

        subject, plain, uidd = await watched_both_ways(a, b, watch)
        await stopped(b, subject)
        await eventually(lambda: e1 == [uidd] and e2 == [plain])


async def test_one_actor_watching_both_names_gets_both_terminated():
    async with node("a", settings=PATIENT) as a, node("b", settings=PATIENT) as b:
        events: list[object] = []
        w = await spawn(a, "w", prober(events))

        def watch(plain: ActorRef[Any], uidd: ActorRef[Any]) -> None:
            w.tell(WatchIt(uidd))
            w.tell(WatchIt(plain))

        subject, plain, uidd = await watched_both_ways(a, b, watch)
        await stopped(b, subject)
        await eventually(lambda: sorted(map(str, events)) == sorted(map(str, [plain, uidd])))


async def test_unwatching_the_uid_name_keeps_the_plain_watch():
    async with node("a", settings=PATIENT) as a, node("b", settings=PATIENT) as b:
        e1: list[object] = []
        e2: list[object] = []
        w1 = await spawn(a, "w1", prober(e1))
        w2 = await spawn(a, "w2", prober(e2))

        def watch(plain: ActorRef[Any], uidd: ActorRef[Any]) -> None:
            w2.tell(WatchIt(plain))
            w1.tell(WatchIt(uidd))

        subject, plain, uidd = await watched_both_ways(a, b, watch)
        w1.tell(UnwatchIt(uidd))
        await watching(a, Stats.counts(1, 1))
        await all_acked(a, b, 5)  # the Unwatch reached the subject's queue
        await stopped(b, subject)
        await eventually(lambda: e2 == [plain])


async def test_a_stale_uid_watch_does_not_terminate_a_plain_watch_of_the_live_actor():
    async with node("a", settings=PATIENT) as a, node("b", settings=PATIENT) as b:
        e1: list[object] = []
        e2: list[object] = []
        w1 = await spawn(a, "w1", prober(e1))
        w2 = await spawn(a, "w2", prober(e2))
        old = await spawn(b, "subject")
        await stopped(b, old)
        new = await spawn(b, "subject")
        plain = a.resolve(new.path)
        stale = remote(a, old.path, old.uid)
        w2.tell(WatchIt(plain))
        await watching(a, Stats.counts(1, 1))
        w1.tell(WatchIt(stale))
        w1.tell(UnwatchIt(stale))
        await all_acked(b, a, 1)  # b answered the stale Watch at once
        await remote_watcher_stats(a)  # and the remote watcher handled that answer
        await settled(w2, e2, 0)
        assert e2 == []
