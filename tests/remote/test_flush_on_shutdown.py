"""Flush on shutdown: a terminating node tells its peers, waits for their acks so what it sent
is through, and its peers quarantine its uid as harmless. Ported from Apache Pekko's
FlushOnShutdownSpec (remote/src/test/scala/org/apache/pekko/remote/artery/)."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from typing import Any

from ohra import (
    ActorRef,
    ActorSystem,
    Behavior,
    Behaviors,
    EventStream,
    GracefulShutdownQuarantinedEvent,
    remotable,
)
from ohra.ref import FunctionRef
from ohra.remote import Direction, RemoteSettings, UniqueAddress
from ohra.remote.throttler import Blackhole, Throttler
from tests.util import FAST_REMOTE, eventually, free_port

# FAST_REMOTE, but a quarantined association is kept as long as by default. With FAST_REMOTE's
# 0.2 s, a stalled event loop lets the stop timer cancel the connect to a restarted peer, and the
# message is a dead letter; with its 0.5 s, a slow step lets the association be forgotten, and the
# next one starts again at incarnation 1, not quarantined.
PATIENT = replace(
    FAST_REMOTE,
    stop_quarantined_after_idle=RemoteSettings().stop_quarantined_after_idle,
    remove_quarantined_association_after=RemoteSettings().remove_quarantined_association_after,
)


@remotable
@dataclass(frozen=True)
class Flushed:
    n: int
    reply_to: ActorRef[int]


class Replies(list[int]):
    """The replies a node gets, with the reply ref kept alive: a ref sent to another node is
    only weakly held by the sender's temp table."""

    def __init__(self) -> None:
        super().__init__()
        self.ref = FunctionRef("replies", self.append)


def echo() -> Behavior[Flushed]:
    @Behaviors.receive_message
    def on_message(msg: Flushed) -> Behavior[Flushed]:
        msg.reply_to.tell(msg.n)
        return Behaviors.same

    return on_message


@asynccontextmanager
async def node(
    name: str,
    behavior: Behavior[Flushed] | None = None,
    port: int | None = None,
    remote: RemoteSettings = FAST_REMOTE,
) -> AsyncGenerator[ActorSystem[Flushed]]:
    address = ("127.0.0.1", port or free_port())
    async with ActorSystem(behavior or echo(), name, address=address, remote=remote) as system:
        yield system


def uaddr(system: ActorSystem[Any]) -> UniqueAddress:
    assert system.address is not None
    return system.address


async def test_messages_enqueued_before_shutdown_are_delivered():
    got = Replies()

    @Behaviors.receive_message
    def collect(msg: Flushed) -> Behavior[Flushed]:
        got.append(msg.n)
        return Behaviors.same

    async with node("b", collect) as b:
        async with node("a") as a:
            target = a.resolve(b.path)
            target.tell(Flushed(-1, a.ignore_ref))
            await eventually(lambda: got == [-1])
            for i in range(100):
                target.tell(Flushed(i, a.ignore_ref))
            a.terminate()
        await eventually(lambda: got == [-1, *range(100)])


async def test_the_terminated_peer_is_quarantined_as_harmless():
    async with node("b", remote=PATIENT) as b:
        assert b.remoting
        graceful: list[GracefulShutdownQuarantinedEvent] = []
        b.event_stream.tell(
            EventStream.Subscribe(
                GracefulShutdownQuarantinedEvent, FunctionRef("g", graceful.append)
            )
        )
        async with node("a") as a:
            replies = Replies()
            a.resolve(b.path).tell(Flushed(1, replies.ref))
            await eventually(lambda: replies == [1])
            gone = uaddr(a)
        expected = GracefulShutdownQuarantinedEvent(gone, "ActorSystem terminated")
        await eventually(lambda: graceful == [expected], timeout=2)
        assert b.remoting.association(gone.address).state.quarantined_but_harmless(gone.uid)


async def test_flush_waits_at_most_shutdown_flush_timeout():
    async with node("b") as b:
        assert b.address
        async with node("a") as a:
            assert a.remoting
            replies = Replies()
            a.resolve(b.path).tell(Flushed(1, replies.ref))
            await eventually(lambda: replies == [1])
            # b's acks never reach a
            a.remoting.throttler = throttler = Throttler()
            throttler.set_throttle("127.0.0.1", b.address.port, Direction.RECEIVE, Blackhole())
            loop = asyncio.get_running_loop()
            started = loop.time()
            a.terminate()
            await a.when_terminated()
            assert loop.time() - started < FAST_REMOTE.shutdown_flush_timeout + 0.5


async def test_a_node_restarted_after_graceful_shutdown_is_reachable():
    port = free_port()
    async with node("b", remote=PATIENT) as b:
        assert b.remoting
        graceful: list[GracefulShutdownQuarantinedEvent] = []
        b.event_stream.tell(
            EventStream.Subscribe(
                GracefulShutdownQuarantinedEvent, FunctionRef("g", graceful.append)
            )
        )
        async with node("a", port=port) as a:
            replies = Replies()
            b.resolve(a.path).tell(Flushed(1, replies.ref))
            await eventually(lambda: replies == [1])
        await eventually(lambda: bool(graceful), timeout=2)
        async with node("a", port=port) as a2:
            replies2 = Replies()
            b.resolve(a2.path).tell(Flushed(2, replies2.ref))
            await eventually(lambda: replies2 == [2], timeout=2)
            association = b.remoting.association(uaddr(a2).address)
            assert association.state.incarnation == 2
            assert not association.state.is_quarantined()


async def test_a_crash_does_not_flush():
    """multi_node_spec's crash stands for a process exit: no ActorSystemTerminating, so the
    peer publishes no GracefulShutdownQuarantinedEvent."""
    from ohra.testkit.multi_node_spec import crash

    async with node("a") as a, node("b") as b:
        replies = Replies()
        a.resolve(b.path).tell(Flushed(1, replies.ref))
        await eventually(lambda: replies == [1])
        graceful: list[GracefulShutdownQuarantinedEvent] = []
        a.event_stream.tell(
            EventStream.Subscribe(
                GracefulShutdownQuarantinedEvent, FunctionRef("graceful", graceful.append)
            )
        )
        back = Replies()
        b.resolve(a.path).tell(Flushed(2, back.ref))  # b's own connection to a, handshaken
        await eventually(lambda: back == [2])
        await crash(b)
        # a graceful peer is quarantined shutdown_flush_timeout after its hint
        await asyncio.sleep(FAST_REMOTE.shutdown_flush_timeout + 0.3)
        assert graceful == []
