"""The remote watcher on its own: Apache Pekko's RemoteWatcherSpec
(remote/src/test/scala/org/apache/pekko/remote/artery/). As Pekko's ``TestRemoteWatcher``, each
test's monitor has its periodic ticks turned off, records its quarantines and its
``AddressTerminated`` instead of acting on them, and is ticked by hand. Its failure detector
reads a clock the test moves, so no test waits on real time for it. The monitor is set as its
system's remote watcher, so its own watches go on the wire, as the real one's do. A remote
actor at the monitor's name records the heartbeats, Pekko's ``TestActorProxy``."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from typing import Any

from ohra import ActorContext, ActorRef, ActorSystem, Behavior, Behaviors, remotable
from ohra.cluster.failure_detector import FailureDetectorRegistry, PhiAccrualFailureDetector
from ohra.patterns import ask
from ohra.remote import Address, Serialization, UniqueAddress
from ohra.remote.remote_watcher import (
    ArteryHeartbeat,
    ArteryHeartbeatRsp,
    GetStats,
    HeartbeatTick,
    ReapUnreachableTick,
    Stats,
    UnwatchRemote,
    WatchRemote,
    remote_watcher,
)
from ohra.remote.remoting import with_uid
from ohra.remote.serialization import Json
from ohra.remote.sysmsg import Watch
from tests.util import FAST_REMOTE, eventually, free_port

SETTINGS = replace(
    FAST_REMOTE,
    system_message_resend_interval=0.05,
    use_unsafe_remote_features_outside_cluster=True,
)
TURN_OFF = 300.0  # Pekko's TurnOff: no periodic activity


@remotable
@dataclass(frozen=True)
class Sync:
    """Sent after the heartbeats a test expects, on the same connection, so their arrival can be
    awaited before asserting that no more came."""

    n: int


@dataclass(frozen=True)
class Spawn:
    name: str
    behavior: Behavior[Any]
    made: asyncio.Future[ActorRef[Any]]


@dataclass(frozen=True)
class Stop:
    ref: ActorRef[Any]


def parent() -> Behavior[Any]:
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


def recorder(got: list[object]) -> Behavior[Any]:
    @Behaviors.receive_message
    def on_message(msg: object) -> Behavior[Any]:
        got.append(msg)
        return Behaviors.same

    return on_message


async def spawn(
    system: ActorSystem[Any], name: str, behavior: Behavior[Any] | None = None
) -> ActorRef[Any]:
    made: asyncio.Future[ActorRef[Any]] = asyncio.get_running_loop().create_future()
    system.tell(Spawn(name, behavior or Behaviors.ignore, made))
    return await made


@asynccontextmanager
async def node(name: str) -> AsyncGenerator[ActorSystem[Any]]:
    address = ("127.0.0.1", free_port())
    async with ActorSystem(parent(), name, address=address, remote=SETTINGS) as system:
        yield system


class Clock:
    """The failure detector's clock, moved by the test."""

    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def failure_detector(clock: Clock) -> FailureDetectorRegistry:
    """RemoteWatcherSpec's createFailureDetector."""
    return FailureDetectorRegistry(
        lambda: PhiAccrualFailureDetector(
            threshold=8.0,
            max_sample_size=200,
            min_std_deviation=0.1,
            acceptable_heartbeat_pause=3.0,
            first_heartbeat_estimate=1.0,
            clock=clock,
        )
    )


@dataclass
class Monitor:
    """A TestRemoteWatcher on ``a`` with its proxy on ``b``."""

    a: ActorSystem[Any]
    b: ActorSystem[Any]
    ref: ActorRef[Any]
    clock: Clock
    fd: FailureDetectorRegistry
    heartbeats: list[object]
    address_terms: list[Address]
    quarantines: list[tuple[Address, int | None]]
    syncs: int = 0

    @property
    def b_unique(self) -> UniqueAddress:
        assert self.b.address is not None
        return self.b.address

    @property
    def heartbeat_rsp_b(self) -> ArteryHeartbeatRsp:
        return ArteryHeartbeatRsp(self.b_unique)

    async def stats(self) -> Stats:
        return await ask(self.ref, GetStats, 1.0)

    async def heartbeats_after_tick(self) -> int:
        """Ticks, then returns how many heartbeats reached the proxy for it, waiting for a
        Sync sent behind them on the same connection."""
        before = len([h for h in self.heartbeats if isinstance(h, ArteryHeartbeat)])
        self.ref.tell(HeartbeatTick())
        await self.stats()  # the tick is handled, and its heartbeats sent
        self.syncs += 1
        n = self.syncs
        self.a.resolve(f"{self.b.path}/{self.ref.path.rsplit('/', 1)[1]}").tell(Sync(n))
        await eventually(lambda: Sync(n) in self.heartbeats)
        return len([h for h in self.heartbeats if isinstance(h, ArteryHeartbeat)]) - before


@asynccontextmanager
async def monitor(
    name: str, heartbeat_expected_response_after: float = TURN_OFF
) -> AsyncGenerator[Monitor]:
    async with node("a") as a, node("b") as b:
        assert a.remoting is not None
        clock = Clock()
        fd = failure_detector(clock)
        address_terms: list[Address] = []
        quarantines: list[tuple[Address, int | None]] = []
        heartbeats: list[object] = []
        await spawn(b, name, recorder(heartbeats))
        ref = await spawn(
            a,
            name,
            remote_watcher(
                fd,
                TURN_OFF,
                TURN_OFF,
                heartbeat_expected_response_after,
                quarantine=lambda address, uid, _reason, _harmless: quarantines.append(
                    (address, uid)
                ),
                publish_address_terminated=address_terms.append,
            ),
        )
        a.remoting.remote_watcher = ref
        yield Monitor(a, b, ref, clock, fd, heartbeats, address_terms, quarantines)


def remote(a: ActorSystem[Any], ref: ActorRef[Any]) -> ActorRef[Any]:
    return a.resolve(with_uid(ref.path, ref.uid))


async def until_unreachable(m: Monitor, address: Address) -> None:
    """Pekko's awaitAssert loop: heartbeat ticks without a response, the clock moving a second
    each, and a reap, until the monitor publishes AddressTerminated."""
    for _ in range(60):
        m.clock.now += 1.0
        m.ref.tell(HeartbeatTick())
        m.ref.tell(ReapUnreachableTick())
        await m.stats()
        if m.address_terms:
            break
    assert m.address_terms == [address]


async def test_have_correct_interaction_when_watching():
    async with monitor("monitor1") as m:
        a1 = await spawn(m.a, "a1")
        a2 = await spawn(m.a, "a2")
        b1 = remote(m.a, await spawn(m.b, "b1"))
        b2 = remote(m.a, await spawn(m.b, "b2"))
        m.ref.tell(WatchRemote(b1, a1))
        m.ref.tell(WatchRemote(b2, a1))
        m.ref.tell(WatchRemote(b2, a2))
        # (a1->b1), (a1->b2), (a2->b2)
        assert await m.stats() == Stats.counts(watching=3, watching_nodes=1)
        assert await m.heartbeats_after_tick() == 1
        assert await m.heartbeats_after_tick() == 1
        m.ref.tell(m.heartbeat_rsp_b)
        assert await m.heartbeats_after_tick() == 1
        m.ref.tell(UnwatchRemote(b1, a1))
        # still (a1->b2) and (a2->b2) left
        assert await m.stats() == Stats.counts(watching=2, watching_nodes=1)
        assert await m.heartbeats_after_tick() == 1
        m.ref.tell(UnwatchRemote(b2, a2))
        # still (a1->b2) left
        assert await m.stats() == Stats.counts(watching=1, watching_nodes=1)
        assert await m.heartbeats_after_tick() == 1
        m.ref.tell(UnwatchRemote(b2, a1))
        # all unwatched
        assert await m.stats() == Stats.EMPTY
        assert await m.heartbeats_after_tick() == 0
        assert await m.heartbeats_after_tick() == 0


async def test_generate_address_terminated_when_missing_heartbeats():
    async with monitor("monitor4") as m:
        a = await spawn(m.a, "a4")
        b = remote(m.a, await spawn(m.b, "b4"))
        m.ref.tell(WatchRemote(b, a))
        assert await m.heartbeats_after_tick() == 1
        m.ref.tell(m.heartbeat_rsp_b)
        m.clock.now += 1.0
        assert await m.heartbeats_after_tick() == 1
        m.ref.tell(m.heartbeat_rsp_b)
        await until_unreachable(m, m.b_unique.address)
        assert m.quarantines == [(m.b_unique.address, m.b_unique.uid)]


async def test_generate_address_terminated_when_missing_first_heartbeat():
    async with monitor("monitor5", heartbeat_expected_response_after=0.05) as m:
        a = await spawn(m.a, "a5")
        b = remote(m.a, await spawn(m.b, "b5"))
        m.ref.tell(WatchRemote(b, a))
        assert await m.heartbeats_after_tick() == 1
        # no HeartbeatRsp sent: the expected first heartbeat starts the detector
        await eventually(lambda: m.fd.is_monitoring(m.b_unique.address))
        await until_unreachable(m, m.b_unique.address)
        # no real quarantine when missing first heartbeat, uid unknown
        assert m.quarantines == [(m.b_unique.address, None)]


async def test_generate_address_terminated_for_new_watch_after_broken_connection_that_was_re_established_and_broken_again():  # noqa: E501
    async with monitor("monitor6") as m:
        a = await spawn(m.a, "a6")
        b_local = await spawn(m.b, "b6")
        b = remote(m.a, b_local)
        m.ref.tell(WatchRemote(b, a))
        assert await m.heartbeats_after_tick() == 1
        m.ref.tell(m.heartbeat_rsp_b)
        m.clock.now += 1.0
        assert await m.heartbeats_after_tick() == 1
        m.ref.tell(m.heartbeat_rsp_b)
        await until_unreachable(m, m.b_unique.address)
        assert m.quarantines == [(m.b_unique.address, m.b_unique.uid)]
        # a real AddressTerminated would trigger Terminated for b6, simulate that here
        m.b.tell(Stop(b_local))

        for _ in range(500):  # awaitAssert
            if await m.stats() == Stats.EMPTY:
                break
            await asyncio.sleep(0.002)
        assert await m.stats() == Stats.EMPTY
        # assume that connection comes up again, or remote system is restarted
        m.address_terms.clear()
        m.quarantines.clear()
        c = remote(m.a, await spawn(m.b, "c6"))
        m.ref.tell(WatchRemote(c, a))
        m.clock.now += 1.0
        assert await m.heartbeats_after_tick() == 1
        m.ref.tell(m.heartbeat_rsp_b)
        m.clock.now += 1.0
        assert await m.heartbeats_after_tick() == 1
        m.ref.tell(m.heartbeat_rsp_b)
        m.clock.now += 1.0
        assert await m.heartbeats_after_tick() == 1
        m.ref.tell(ReapUnreachableTick())
        await m.stats()
        assert m.address_terms == []
        m.clock.now += 1.0
        assert await m.heartbeats_after_tick() == 1
        m.ref.tell(m.heartbeat_rsp_b)
        m.clock.now += 1.0
        assert await m.heartbeats_after_tick() == 1
        m.ref.tell(ReapUnreachableTick())
        await m.stats()
        assert m.address_terms == [] and m.quarantines == []
        # then stop heartbeating again, should generate new AddressTerminated
        await until_unreachable(m, m.b_unique.address)
        assert m.quarantines == [(m.b_unique.address, m.b_unique.uid)]


async def test_a_new_uid_rewatches_the_node():
    async with monitor("monitor7") as m:
        assert m.b.remoting is not None
        remoting = m.b.remoting
        handle = remoting._handle  # pyright: ignore[reportPrivateUsage]
        watches: dict[int, Watch] = {}

        def recording(frame: Json) -> None:
            if isinstance(frame, dict) and frame.get("kind") == "sys":
                msg = Serialization.decode(frame.get("message"), remoting.resolve_payload)
                seq = frame.get("seq")
                if isinstance(msg, Watch) and isinstance(seq, int):
                    watches[seq] = msg
            handle(frame)

        remoting._handle = recording  # pyright: ignore[reportPrivateUsage]
        a = await spawn(m.a, "a7")
        b = remote(m.a, await spawn(m.b, "b7"))
        m.ref.tell(WatchRemote(b, a))
        await eventually(lambda: len(watches) == 1)  # the monitor's own watch
        m.ref.tell(m.heartbeat_rsp_b)  # first uid seen: re-watch
        await eventually(lambda: len(watches) == 2)
        m.ref.tell(m.heartbeat_rsp_b)  # same uid: nothing
        u = m.b_unique
        m.ref.tell(ArteryHeartbeatRsp(UniqueAddress(u.host, u.port, u.uid + 1, u.name)))
        await m.stats()  # both responses handled, their watches numbered
        assert m.a.remoting is not None
        delivery = m.a.remoting.association(u.address).system_delivery
        await eventually(lambda: not delivery.unacknowledged)
        assert delivery.seq_no == 3 and len(watches) == 3
        assert all(w.watchee == b and w.watcher == m.ref for w in watches.values())
