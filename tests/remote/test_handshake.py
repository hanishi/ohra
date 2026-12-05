"""The handshake that opens every connection, and the association state it completes. Ported
from Apache Pekko's HandshakeFailureSpec, HandshakeRetrySpec, HandshakeDenySpec,
InboundHandshakeSpec, OutboundHandshakeSpec, LateConnectSpec and HandshakeRestartReceiverSpec
(remote/src/test/scala/org/apache/pekko/remote/artery/), as behavior over real connections
rather than as stage tests.

DuplicateHandshakeSpec is not ported: it duplicates ``HandshakeReq`` across Aeron's inbound
lanes, and ohra has one ordered connection per direction."""

import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass

import pytest

from ohra import ActorSystem, Behavior, Behaviors, DeadLetter, EventStream, remotable
from ohra.ref import FunctionRef
from ohra.remote import Direction, RemoteSettings
from ohra.remote.control import HandshakeReq
from ohra.remote.throttler import Blackhole, Throttler, Unthrottled
from tests.util import FAST_REMOTE, eventually, free_port


@remotable
@dataclass(frozen=True)
class Handshaken:
    text: str


def collector(got: list[str]) -> Behavior[Handshaken]:
    @Behaviors.receive_message
    def on_message(msg: Handshaken) -> Behavior[Handshaken]:
        got.append(msg.text)
        return Behaviors.same

    return on_message


@asynccontextmanager
async def node(
    name: str,
    got: list[str] | None = None,
    port: int | None = None,
    settings: RemoteSettings = FAST_REMOTE,
) -> AsyncGenerator[ActorSystem[Handshaken]]:
    behavior = collector(got) if got is not None else Behaviors.ignore
    address = ("127.0.0.1", port or free_port())
    async with ActorSystem(behavior, name, address=address, remote=settings) as system:
        yield system


def dead_letters(system: ActorSystem[Handshaken]) -> list[DeadLetter]:
    dead: list[DeadLetter] = []
    system.event_stream.tell(EventStream.Subscribe(DeadLetter, FunctionRef("dl", dead.append)))
    return dead


async def test_the_handshake_completes_the_unique_remote_address():
    got: list[str] = []
    async with node("a") as a, node("b", got) as b:
        assert a.remoting and b.remoting and a.address and b.address
        a.resolve(b.path).tell(Handshaken("hi"))
        await eventually(lambda: got == ["hi"])
        state = a.remoting.association(b.address.address).state
        assert state.unique_remote_address == b.address and state.incarnation == 1
        back = b.remoting.association(a.address.address).state
        assert back.unique_remote_address == a.address and back.incarnation == 1


async def test_messages_wait_for_the_handshake():
    got: list[str] = []
    async with node("a") as a, node("b", got) as b:
        assert a.remoting and b.address
        a.remoting.throttler = throttler = Throttler()
        # b's HandshakeRsp never reaches a
        throttler.set_throttle("127.0.0.1", b.address.port, Direction.RECEIVE, Blackhole())
        a.resolve(b.path).tell(Handshaken("held"))
        await asyncio.sleep(0.2)
        assert got == []
        throttler.set_throttle("127.0.0.1", b.address.port, Direction.RECEIVE, Unthrottled())
        await eventually(lambda: got == ["held"])


async def test_held_messages_are_dead_letters_after_handshake_timeout():
    quick = RemoteSettings(handshake_timeout=0.3, handshake_retry_interval=0.05)
    async with node("a", settings=quick) as a:
        dead = dead_letters(a)
        ref = a.resolve(f"ohra://b@127.0.0.1:{free_port()}/user")
        ref.tell(Handshaken("one"))
        await asyncio.sleep(0.1)  # failed connects, retried: the message is held
        assert dead == []
        await eventually(lambda: len(dead) == 1, timeout=2)
        assert dead[0].recipient == ref and dead[0].message == Handshaken("one")
        ref.tell(Handshaken("two"))  # a new attempt
        await eventually(lambda: len(dead) == 2, timeout=2)


async def test_handshake_is_retried_during_handshake_timeout():
    got: list[str] = []
    port = free_port()
    async with node("a") as a:
        a.resolve(f"ohra://b@127.0.0.1:{port}/user").tell(Handshaken("late"))
        await asyncio.sleep(0.1)  # a few connect attempts fail first
        async with node("b", got, port):
            await eventually(lambda: got == ["late"])
            await asyncio.sleep(0.2)
            assert got == ["late"]


async def test_handshake_to_a_wrong_address_is_denied(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.WARNING, logger="ohra.remote")
    got: list[str] = []
    async with node("a") as a, node("b", got) as b:
        assert b.address
        dead = dead_letters(a)
        a.resolve(f"ohra://wrong@127.0.0.1:{b.address.port}/user").tell(Handshaken("lost"))
        await eventually(
            lambda: any(
                "Dropping Handshake Request from" in r.getMessage() for r in caplog.records
            )
        )
        await eventually(lambda: bool(dead), timeout=3)
        assert got == []


async def test_handshake_req_is_injected_while_sending(monkeypatch: pytest.MonkeyPatch):
    got: list[str] = []
    async with node("a") as a, node("b", got) as b:
        assert b.remoting
        reqs: list[HandshakeReq] = []
        on_req = b.remoting._on_handshake_req  # pyright: ignore[reportPrivateUsage]

        def counting(req: HandshakeReq) -> bool:
            reqs.append(req)
            return on_req(req)

        monkeypatch.setattr(b.remoting, "_on_handshake_req", counting)
        target = a.resolve(b.path)
        target.tell(Handshaken("first"))
        await eventually(lambda: got == ["first"])
        reqs.clear()
        for i in range(8):
            target.tell(Handshaken(str(i)))
            await asyncio.sleep(0.06)
        assert len(reqs) > 1


async def test_a_restarted_receiver_gets_a_new_incarnation():
    got1: list[str] = []
    got2: list[str] = []
    port = free_port()
    async with node("a") as a:
        assert a.remoting
        async with node("b", got1, port) as b:
            assert b.address
            old = b.address
            a.resolve(b.path).tell(Handshaken("one"))
            await eventually(lambda: got1 == ["one"])
        association = a.remoting.association(old.address)
        await eventually(lambda: not association.connected)
        async with node("b", got2, port) as b2:
            assert b2.address and b2.address.uid != old.uid
            a.resolve(b2.path).tell(Handshaken("two"))
            await eventually(lambda: got2 == ["two"])
            await eventually(lambda: association.state.unique_remote_address == b2.address)
            assert association.state.incarnation == 2


async def test_crossing_handshakes_complete_once():
    got_a: list[str] = []
    got_b: list[str] = []
    async with node("a", got_a) as a, node("b", got_b) as b:
        assert a.remoting and b.remoting and a.address and b.address
        a.resolve(b.path).tell(Handshaken("from a"))
        b.resolve(a.path).tell(Handshaken("from b"))
        await eventually(lambda: got_a == ["from b"] and got_b == ["from a"])
        await asyncio.sleep(0.1)
        assert got_a == ["from b"] and got_b == ["from a"]
        for here, there in ((a, b), (b, a)):
            assert here.remoting and there.address
            state = here.remoting.association(there.address.address).state
            assert state.unique_remote_address == there.address and state.incarnation == 1


async def test_terminate_during_a_pending_handshake_dead_letters_held_messages(
    caplog: pytest.LogCaptureFixture,
):
    caplog.set_level(logging.DEBUG, logger="ohra.dead_letters")
    async with node("a") as a:
        a.resolve(f"ohra://b@127.0.0.1:{free_port()}/user").tell(Handshaken("pending"))
        await asyncio.sleep(0.1)  # a few connect attempts
        assert not any("pending" in r.getMessage() for r in caplog.records)  # held
        a.terminate()
        await asyncio.wait_for(asyncio.shield(a.when_terminated()), 1)
    assert any("pending" in r.getMessage() for r in caplog.records)


async def test_disconnect_during_a_pending_handshake_returns_once_the_connection_is_gone():
    slow = RemoteSettings(handshake_timeout=5.0, handshake_retry_interval=0.05)
    async with node("a", settings=slow) as a, node("b") as b:
        assert a.remoting and b.address
        a.remoting.throttler = throttler = Throttler()
        throttler.set_throttle("127.0.0.1", b.address.port, Direction.RECEIVE, Blackhole())
        a.resolve(b.path).tell(Handshaken("held"))
        association = a.remoting.association(b.address.address)
        await eventually(lambda: association.connected)
        async with asyncio.timeout(1.0):  # not the rest of handshake_timeout
            await a.remoting.disconnect("127.0.0.1", b.address.port)


async def test_a_connect_that_hangs_ends_at_handshake_timeout(monkeypatch: pytest.MonkeyPatch):
    async def hang(*_args: object, **_kwargs: object) -> tuple[object, object]:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    quick = RemoteSettings(handshake_timeout=0.3, handshake_retry_interval=0.05)
    async with node("a", settings=quick) as a:
        dead = dead_letters(a)
        monkeypatch.setattr(asyncio, "open_connection", hang)  # a peer that drops SYNs
        a.resolve(f"ohra://b@127.0.0.1:{free_port()}/user").tell(Handshaken("lost"))
        await eventually(lambda: len(dead) == 1, timeout=2)


async def test_a_send_while_an_old_connection_closes_reconnects(monkeypatch: pytest.MonkeyPatch):
    from ohra.remote import remoting

    close_writer = remoting.close_writer

    async def slow_close(writer: asyncio.StreamWriter, timeout: float) -> None:
        await asyncio.sleep(0.05)
        await close_writer(writer, timeout)

    quick = RemoteSettings(handshake_timeout=0.3, handshake_retry_interval=0.05)
    got: list[str] = []
    async with node("a", settings=quick) as a, node("b", got, settings=quick) as b:
        assert a.remoting and a.address and b.remoting and b.address
        a.resolve(b.path).tell(Handshaken("first"))
        await eventually(lambda: got == ["first"])
        await asyncio.sleep(0.4)  # the connection outlives handshake_timeout
        association = a.remoting.association(b.address.address)
        monkeypatch.setattr(remoting, "close_writer", slow_close)
        # b closes a's connection; it returns once a has closed its end too
        disconnect = asyncio.create_task(b.remoting.disconnect("127.0.0.1", a.address.port))
        await eventually(lambda: not association.connected)
        a.resolve(b.path).tell(Handshaken("second"))  # while a closes its end
        await disconnect
        await eventually(lambda: got == ["first", "second"], timeout=2)
