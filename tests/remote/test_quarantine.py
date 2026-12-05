"""Quarantine: a node judged dead is never heard again in that incarnation. Ported from Apache
Pekko's HarmlessQuarantineSpec, OutboundIdleShutdownSpec (the quarantine cases),
PiercingShouldKeepQuarantineSpec, RemoteQuarantinePiercingSpec, RemoteRestartedQuarantinedSpec
and ActorRefResolveCacheQuarantineSpec (remote/src/test/scala/org/apache/pekko/remote/artery/
and remote/src/multi-jvm/), over real connections on one event loop.

UntrustedSpec is not ported: it has no quarantine cases, and ohra has no untrusted mode."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

import pytest

from ohra import (
    ActorRef,
    ActorSystem,
    Behavior,
    Behaviors,
    DeadLetter,
    EventStream,
    GracefulShutdownQuarantinedEvent,
    QuarantinedEvent,
    ThisActorSystemQuarantinedEvent,
    remotable,
)
from ohra.cluster.core import Heartbeat
from ohra.ref import FunctionRef
from ohra.remote import Address, UniqueAddress
from tests.util import FAST_REMOTE, eventually, free_port


@remotable
@dataclass(frozen=True)
class Echoed:
    text: str
    reply_to: ActorRef[str]


class Replies(list[str]):
    """The replies a node gets, with the reply ref kept alive: a ref sent to another node is
    only weakly held by the sender's temp table."""

    def __init__(self) -> None:
        super().__init__()
        self.ref = FunctionRef("replies", self.append)


def echo() -> Behavior[Echoed]:
    @Behaviors.receive_message
    def on_message(msg: Echoed) -> Behavior[Echoed]:
        msg.reply_to.tell(msg.text)
        return Behaviors.same

    return on_message


@asynccontextmanager
async def node(name: str, port: int | None = None) -> AsyncGenerator[ActorSystem[Echoed]]:
    address = ("127.0.0.1", port or free_port())
    async with ActorSystem(echo(), name, address=address, remote=FAST_REMOTE) as system:
        yield system


def events[E](system: ActorSystem[Any], kind: type[E]) -> list[E]:
    seen: list[E] = []
    system.event_stream.tell(EventStream.Subscribe(kind, FunctionRef(kind.__name__, seen.append)))
    return seen


def uaddr(system: ActorSystem[Any]) -> UniqueAddress:
    assert system.address is not None
    return system.address


async def handshake(a: ActorSystem[Echoed], b: ActorSystem[Echoed]) -> Replies:
    """A round trip from a to b's echo; returns the list a's replies arrive in."""
    replies = Replies()
    a.resolve(b.path).tell(Echoed("hello", replies.ref))
    await eventually(lambda: replies == ["hello"])
    return replies


@asynccontextmanager
async def pair() -> AsyncGenerator[tuple[ActorSystem[Echoed], ActorSystem[Echoed], Replies]]:
    async with node("a") as a, node("b") as b:
        yield a, b, await handshake(a, b)


async def test_quarantine_publishes_quarantined_event_and_marks_the_uid():
    async with pair() as (a, b, _):
        assert a.remoting
        quarantined = events(a, QuarantinedEvent)
        a.remoting.quarantine(uaddr(b).address, uaddr(b).uid, "Test")
        state = a.remoting.association(uaddr(b).address).state
        assert state.is_quarantined(uaddr(b).uid)
        assert not state.quarantined_but_harmless(uaddr(b).uid)
        await eventually(lambda: quarantined == [QuarantinedEvent(uaddr(b))])


async def test_harmless_quarantine_publishes_graceful_shutdown_event():
    async with pair() as (a, b, _):
        assert a.remoting
        graceful = events(a, GracefulShutdownQuarantinedEvent)
        a.remoting.quarantine(uaddr(b).address, uaddr(b).uid, "HarmlessTest", harmless=True)
        state = a.remoting.association(uaddr(b).address).state
        assert state.quarantined_but_harmless(uaddr(b).uid)
        await eventually(
            lambda: graceful == [GracefulShutdownQuarantinedEvent(uaddr(b), "HarmlessTest")]
        )


async def test_the_quarantined_node_learns_it_was_quarantined():
    async with pair() as (a, b, _):
        assert a.remoting
        told = events(b, ThisActorSystemQuarantinedEvent)
        a.remoting.quarantine(uaddr(b).address, uaddr(b).uid, "Test")
        replies = Replies()
        b.resolve(a.path).tell(Echoed("ping", replies.ref))
        await eventually(lambda: ThisActorSystemQuarantinedEvent(uaddr(b), uaddr(a)) in told)
        await asyncio.sleep(0.2)
        assert replies == []  # a dropped the ping: it never answered


async def test_a_harmless_quarantine_tells_the_peer_nothing():
    async with pair() as (a, b, _):
        assert a.remoting
        told = events(b, ThisActorSystemQuarantinedEvent)
        a.remoting.quarantine(uaddr(b).address, uaddr(b).uid, "HarmlessTest", harmless=True)
        replies = Replies()
        b.resolve(a.path).tell(Echoed("ping", replies.ref))
        await asyncio.sleep(0.3)  # Pekko's expectNoMessage
        assert told == [] and replies == []


async def test_a_tell_to_a_quarantined_uid_is_a_dead_letter():
    async with pair() as (a, b, replies):
        assert a.remoting
        dead = events(a, DeadLetter)
        a.remoting.quarantine(uaddr(b).address, uaddr(b).uid, "Test")
        ref = a.resolve(f"{b.path}#{b.uid}")
        ref.tell(Echoed("lost", replies.ref))
        await eventually(lambda: any(d.recipient == ref for d in dead))


async def test_piercing_keeps_the_quarantine():
    async with pair() as (a, b, replies):
        assert a.remoting
        a.remoting.quarantine(uaddr(b).address, uaddr(b).uid, "Test")
        target = a.resolve(b.path)  # a plain path: Pekko's actor selection
        for i in range(4):
            target.tell(Echoed(f"pierce {i}", replies.ref))
        await asyncio.sleep(0.3)
        assert replies == ["hello"]  # b's answers come from its quarantined incarnation
        assert a.remoting.association(uaddr(b).address).state.is_quarantined(uaddr(b).uid)


@pytest.mark.parametrize("harmless", [False, True])
async def test_a_quarantined_association_is_removed_when_unused(harmless: bool):
    async with pair() as (a, b, _):
        remoting = a.remoting
        assert remoting
        association = remoting.association(uaddr(b).address)
        remoting.quarantine(uaddr(b).address, uaddr(b).uid, "Test", harmless=harmless)
        await eventually(lambda: not association.connected)
        await eventually(lambda: uaddr(b).address not in remoting.remote_addresses, timeout=3)


async def test_piercing_reaches_a_restarted_node():
    port = free_port()
    async with node("a") as a:
        assert a.remoting
        async with node("b", port) as b:
            await handshake(a, b)
            old = uaddr(b)
            resolved_before = a.resolve(b.path)
            a.remoting.quarantine(old.address, old.uid, "Test")
        async with node("b", port) as b2:
            assert uaddr(b2).uid != old.uid
            for target in (resolved_before, a.resolve(b2.path)):
                replies = Replies()

                def pierce(target: ActorRef[Echoed] = target, replies: Replies = replies) -> bool:
                    target.tell(Echoed("pierce", replies.ref))
                    return bool(replies)

                await eventually(pierce, timeout=3)


async def test_a_restarted_quarantined_node_can_talk_again():
    port = free_port()
    async with node("a") as a:
        assert a.remoting
        async with node("b", port) as b:
            await handshake(a, b)
            told = events(b, ThisActorSystemQuarantinedEvent)
            a.remoting.quarantine(uaddr(b).address, uaddr(b).uid, "Test")
            await eventually(lambda: bool(told))
        async with node("b", port) as b2:
            replies = Replies()
            b2.resolve(a.path).tell(Echoed("again", replies.ref))
            await eventually(lambda: replies == ["again"], timeout=3)


async def test_quarantine_of_an_old_or_unknown_uid_is_ignored():
    async with pair() as (a, b, _):
        assert a.remoting
        quarantined = events(a, QuarantinedEvent)
        graceful = events(a, GracefulShutdownQuarantinedEvent)
        a.remoting.quarantine(uaddr(b).address, uaddr(b).uid + 1, "old uid")
        a.remoting.quarantine(uaddr(b).address, None, "no uid")
        never = Address("c", "127.0.0.1", free_port())
        a.remoting.quarantine(never, 5, "no handshake")
        await asyncio.sleep(0.2)
        assert quarantined == [] and graceful == []
        assert not a.remoting.association(uaddr(b).address).state.is_quarantined()
        assert not a.remoting.association(never).state.is_quarantined(5)


async def test_heartbeats_from_a_quarantined_node_are_not_answered():
    async with pair() as (a, b, _):
        assert a.remoting
        told = events(b, ThisActorSystemQuarantinedEvent)
        a.remoting.quarantine(uaddr(b).address, uaddr(b).uid, "Test")
        await eventually(lambda: len(told) == 1)  # the Quarantined a sent when it quarantined
        b.resolve(a.path).tell(Heartbeat(uaddr(b).address, 1, 0, b.ignore_ref))
        await asyncio.sleep(0.3)
        assert len(told) == 1
        b.resolve(a.path).tell(Echoed("not a heartbeat", b.ignore_ref))
        await eventually(lambda: len(told) >= 2)
