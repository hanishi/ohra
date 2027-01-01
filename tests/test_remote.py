"""Remoting: actors on other ohra nodes, by path, over TCP."""

from __future__ import annotations

import asyncio
import gc
from dataclasses import dataclass

import pytest

from ohra import ActorContext, ActorRef, ActorSystem, Behavior, Behaviors, RemoteRef
from ohra.ref import FunctionRef, PromiseRef

from .util import eventually, free_port

# --- Task 2: addressing and resolve --------------------------------------------------------------


@dataclass(frozen=True)
class SpawnChild:
    name: str
    reply_to: ActorRef[ActorRef[str]]


@Behaviors.receive
def parent(ctx: ActorContext[SpawnChild], msg: SpawnChild) -> Behavior[SpawnChild]:
    msg.reply_to.tell(ctx.spawn(Behaviors.ignore, msg.name))
    return Behaviors.same


async def test_system_address_shapes_paths():
    port = free_port()
    async with ActorSystem(parent, "a", address=("127.0.0.1", port)) as system:
        assert system.path == f"ohra://a@127.0.0.1:{port}/user"
        child = await system.ask(lambda r: SpawnChild("child", r), timeout=1)
        assert child.path == f"ohra://a@127.0.0.1:{port}/user/child"
        assert (
            system.address is not None
            and system.address.name == "a"
            and system.address.port == port
        )


async def test_resolve_local_path_returns_the_local_ref():
    async with ActorSystem(parent, "a", address=("127.0.0.1", free_port())) as system:
        child = await system.ask(lambda r: SpawnChild("child", r), timeout=1)
        assert system.resolve(child.path) is child
        assert system.resolve(system.path) is system._root.ref  # pyright: ignore[reportPrivateUsage]


async def test_resolve_foreign_path_is_a_remote_ref():
    async with ActorSystem(Behaviors.ignore, "a", address=("127.0.0.1", free_port())) as system:
        ref = system.resolve("ohra://b@127.0.0.1:1/user/greeter")
        assert isinstance(ref, RemoteRef)
        assert ref.path == "ohra://b@127.0.0.1:1/user/greeter"
        assert ref == system.resolve("ohra://b@127.0.0.1:1/user/greeter")
        assert len({ref, system.resolve("ohra://b@127.0.0.1:1/user/greeter")}) == 1


async def test_temp_refs_are_weak():
    async with ActorSystem(Behaviors.ignore, "a", address=("127.0.0.1", free_port())) as system:
        assert system.remoting is not None and system.address is not None
        fut: asyncio.Future[str] = asyncio.get_running_loop().create_future()
        promise: ActorRef[str] | None = PromiseRef(fut, "local-only")
        path = system.remoting.ref_path(promise)
        assert path.startswith(f"{system.address.root}/temp/")
        assert system.resolve(path) is promise
        promise = None
        gc.collect()
        with pytest.raises(LookupError):
            system.resolve(path)


async def test_resolve_unknown_local_path_raises():
    async with ActorSystem(Behaviors.ignore, "a", address=("127.0.0.1", free_port())) as system:
        with pytest.raises(LookupError):
            system.resolve(f"{system.path}/nobody")


async def test_system_without_address_cannot_resolve_remote_paths():
    async with ActorSystem(parent, "a") as system:
        child = await system.ask(lambda r: SpawnChild("child", r), timeout=1)
        assert system.resolve(child.path) is child  # local resolution works without remoting
        with pytest.raises(LookupError):
            system.resolve("ohra://b@127.0.0.1:1/user/greeter")


# --- Task 3: transport ---------------------------------------------------------------------------

import logging  # noqa: E402
import socket  # noqa: E402
import struct  # noqa: E402

from ohra import (  # noqa: E402
    Entity,
    EntityContext,
    EntityTypeKey,
    Failure,
    Sharding,
    ShardingEnvelope,
    Success,
    Try,
    ask,
    remotable,
)


@remotable
@dataclass(frozen=True)
class Greet:
    name: str
    reply_to: ActorRef[Greeted]


@remotable
@dataclass(frozen=True)
class Greeted:
    text: str


@dataclass(frozen=True)
class NotRemotable:
    x: int


def greeter(log: list[str]) -> Behavior[Greet]:
    @Behaviors.receive_message
    def on_message(msg: Greet) -> Behavior[Greet]:
        log.append(msg.name)
        msg.reply_to.tell(Greeted(f"hello {msg.name}"))
        return Behaviors.same

    return on_message


def node(behavior: Behavior[Greet], name: str, port: int) -> ActorSystem[Greet]:
    return ActorSystem(behavior, name, address=("127.0.0.1", port))


async def test_tell_across_nodes():
    log: list[str] = []
    port_a = free_port()
    async with node(greeter(log), "a", port_a) as a, node(Behaviors.ignore, "b", free_port()) as b:
        remote = b.resolve(a.path)
        remote.tell(Greet("pekko", b.ignore_ref))
        await eventually(lambda: log == ["pekko"])


async def test_ask_across_nodes():
    log: list[str] = []
    async with (
        node(greeter(log), "a", free_port()) as a,
        node(Behaviors.ignore, "b", free_port()) as b,
    ):
        remote: ActorRef[Greet] = b.resolve(a.path)
        assert await ask(remote, lambda r: Greet("pekko", r), timeout=1) == Greeted("hello pekko")
        assert await ask(remote, lambda r: Greet("again", r), timeout=1) == Greeted("hello again")
    assert log == ["pekko", "again"]


@dataclass(frozen=True)
class Answer:
    result: Try[Greeted]


async def test_actor_asks_remote_with_ctx_ask():
    log: list[str] = []
    seen: list[str] = []

    def asker(target_path: str) -> Behavior[str | Answer]:
        @Behaviors.receive
        def on_message(
            ctx: ActorContext[str | Answer], msg: str | Answer
        ) -> Behavior[str | Answer]:
            match msg:
                case str(name):
                    ctx.ask(
                        ctx.system.resolve(target_path),
                        lambda r: Greet(name, r),
                        Answer,
                        timeout=1,
                    )
                case Answer(Success(Greeted(text))):
                    seen.append(text)
                case Answer(Failure(e)):
                    seen.append(f"failed {e!r}")
                case Answer():
                    seen.append("unexpected")
            return Behaviors.same

        return on_message

    async with node(greeter(log), "a", free_port()) as a:
        async with ActorSystem(asker(a.path), "b", address=("127.0.0.1", free_port())) as b:
            b.tell("pekko")
            await eventually(lambda: seen == ["hello pekko"])


@remotable
@dataclass(frozen=True)
class Add:
    n: int


@remotable
@dataclass(frozen=True)
class Total:
    reply_to: ActorRef[int]


type CounterCmd = Add | Total
Counter = EntityTypeKey[CounterCmd]("Counter")


def counter_entity(_entity: EntityContext[CounterCmd]) -> Behavior[CounterCmd]:
    def active(total: int) -> Behavior[CounterCmd]:
        @Behaviors.receive_message
        def on_message(msg: CounterCmd) -> Behavior[CounterCmd]:
            match msg:
                case Add(n):
                    return active(total + n)
                case Total(reply_to):
                    reply_to.tell(total)
                    return Behaviors.same

        return on_message

    return active(0)


async def test_entity_ref_crosses_nodes():
    region = Sharding.init(Entity(Counter, counter_entity))
    async with ActorSystem(region, "a", address=("127.0.0.1", free_port())) as a:
        async with node(Behaviors.ignore, "b", free_port()) as b:
            remote_region: ActorRef[ShardingEnvelope[CounterCmd]] = b.resolve(a.path)
            x = Sharding.entity_ref_for(remote_region, "x")
            x.tell(Add(2))
            x.tell(Add(3))
            assert await ask(x, Total, timeout=1) == 5


async def test_unknown_recipient_is_a_dead_letter(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.DEBUG, logger="ohra.dead_letters")
    log: list[str] = []
    async with (
        node(greeter(log), "a", free_port()) as a,
        node(Behaviors.ignore, "b", free_port()) as b,
    ):
        b.resolve(f"{a.path}/nobody").tell(Greet("lost", b.ignore_ref))
        await eventually(lambda: any("nobody" in r.getMessage() for r in caplog.records))
        b.resolve(a.path).tell(Greet("found", b.ignore_ref))  # the connection is still usable
        await eventually(lambda: log == ["found"])


async def test_a_dead_letter_for_an_unknown_recipient_carries_the_decoded_message():
    async with (
        node(Behaviors.ignore, "a", free_port()) as a,
        node(Behaviors.ignore, "b", free_port()) as b,
    ):
        dead: list[DeadLetter] = []
        a.event_stream.tell(EventStream.Subscribe(DeadLetter, FunctionRef("dl", dead.append)))
        b.resolve(f"{a.path}/nobody").tell(Greet("lost", b.ignore_ref))
        await eventually(lambda: bool(dead))
        assert dead[0].message == Greet("lost", a.resolve(b.ignore_ref.path))
        assert dead[0].recipient.path == f"{a.path}/nobody"


async def test_unregistered_message_raises_at_tell():
    async with (
        node(Behaviors.ignore, "a", free_port()) as a,
        node(Behaviors.ignore, "b", free_port()) as b,
    ):
        from ohra import SerializationError

        with pytest.raises(SerializationError):
            b.resolve(a.path).tell(NotRemotable(1))


async def test_unreachable_node_dead_letters_without_blocking(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.DEBUG, logger="ohra.dead_letters")
    closed = free_port()
    quick = RemoteSettings(handshake_timeout=0.5, handshake_retry_interval=0.05)
    async with ActorSystem(
        Behaviors.ignore, "b", address=("127.0.0.1", free_port()), remote=quick
    ) as b:
        ref = b.resolve(f"ohra://a@127.0.0.1:{closed}/user")
        ref.tell(Greet("nobody home", b.ignore_ref))  # returns at once
        await eventually(
            lambda: any("nobody home" in r.getMessage() for r in caplog.records), timeout=3
        )


async def test_peer_restart_is_detected(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.DEBUG, logger="ohra.remote")
    log1: list[str] = []
    log2: list[str] = []
    port_a = free_port()
    async with node(Behaviors.ignore, "b", free_port()) as b:
        async with node(greeter(log1), "a", port_a) as a:
            path = a.path
            b.resolve(path).tell(Greet("one", b.ignore_ref))
            await eventually(lambda: log1 == ["one"])
        remoting = b.remoting
        assert remoting is not None and a.address is not None
        association = remoting.association(a.address.address)
        # b has seen the old connection close, so "two" cannot go out on it
        await eventually(lambda: not association.connected)
        async with node(greeter(log2), "a", port_a):  # the same address, a new uid
            await eventually(lambda: _port_open(port_a))
            b.resolve(path).tell(Greet("two", b.ignore_ref))
            await eventually(lambda: log2 == ["two"], timeout=3)
            await eventually(lambda: association.state.incarnation == 2)
    assert any("Incarnation 2 of association to" in r.getMessage() for r in caplog.records)


def _port_open(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        return s.connect_ex(("127.0.0.1", port)) == 0


async def test_shutdown_closes_everything():
    port_a = free_port()
    log: list[str] = []
    async with node(greeter(log), "a", port_a) as a, node(Behaviors.ignore, "b", free_port()) as b:
        b.resolve(a.path).tell(Greet("x", b.ignore_ref))
        await eventually(lambda: log == ["x"])
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:  # the listener released its port
        # as a new listener would; TIME_WAIT pairs do not count
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("127.0.0.1", port_a))


# --- review fixes --------------------------------------------------------------------------------

import gc as _gc  # noqa: E402

from ohra import SerializationError  # noqa: E402


async def test_adapter_reply_refs_survive_garbage_collection():
    """Replies to inline ctx.message_adapter refs must arrive for every message, not just the
    first."""
    log: list[str] = []
    seen: list[str] = []

    def asker(target_path: str) -> Behavior[str | Greeted]:
        @Behaviors.receive
        def on_message(
            ctx: ActorContext[str | Greeted], msg: str | Greeted
        ) -> Behavior[str | Greeted]:
            match msg:
                case str(name):
                    ctx.system.resolve(target_path).tell(
                        Greet(name, ctx.message_adapter(lambda g: g))
                    )
                case Greeted(text):
                    seen.append(text)
            return Behaviors.same

        return on_message

    async with node(greeter(log), "a", free_port()) as a:
        async with ActorSystem(asker(a.path), "b", address=("127.0.0.1", free_port())) as b:
            b.tell("one")
            await eventually(lambda: seen == ["hello one"])
            _gc.collect()
            b.tell("two")
            _gc.collect()
            await eventually(lambda: seen == ["hello one", "hello two"])


@remotable
@dataclass(frozen=True)
class Ping:
    reply_to: ActorRef[Add]


@Behaviors.receive_message
def ponger(msg: Ping) -> Behavior[Ping]:
    msg.reply_to.tell(Add(1))
    return Behaviors.same


async def test_entity_ref_is_rebuilt_on_the_other_node():
    """An EntityRef crosses the wire as region path plus id; the other node sends straight to the
    region."""
    region = Sharding.init(Entity(Counter, counter_entity))
    async with ActorSystem(ponger, "a", address=("127.0.0.1", free_port())) as a:
        async with ActorSystem(region, "b", address=("127.0.0.1", free_port())) as b:
            remote_ponger: ActorRef[Ping] = b.resolve(a.path)
            for entity_id in ("x", "y", "x"):
                remote_ponger.tell(Ping(Sharding.entity_ref_for(b, entity_id)))
                _gc.collect()

            async def totals() -> tuple[int, int]:
                x = await ask(Sharding.entity_ref_for(b, "x"), Total, timeout=1)
                y = await ask(Sharding.entity_ref_for(b, "y"), Total, timeout=1)
                return x, y

            for _ in range(200):
                if await totals() == (2, 1):
                    break
                await asyncio.sleep(0.005)
            assert await totals() == (2, 1)


@remotable
@dataclass(frozen=True)
class Positive:
    n: int

    def __post_init__(self) -> None:
        if self.n <= 0:
            raise ValueError("not positive")


async def test_bad_inbound_message_does_not_close_the_connection(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.DEBUG, logger="ohra.dead_letters")
    log: list[str] = []
    async with (
        node(greeter(log), "a", free_port()) as a,
        node(Behaviors.ignore, "b", free_port()) as b,
    ):
        remote = b.resolve(a.path)
        object.__setattr__(bad := Positive(1), "n", -1)  # encodes fine, fails to decode on a
        remote.tell(bad)
        remote.tell(Greet("after", b.ignore_ref))
        await eventually(lambda: log == ["after"])
        assert any("Positive" in r.getMessage() for r in caplog.records)


async def test_deeply_nested_frame_closes_the_connection(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.WARNING, logger="ohra.remote")
    port = free_port()
    async with node(Behaviors.ignore, "a", port):
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(struct.pack(">I", 100_000) + b"[" * 100_000)
        await writer.drain()
        while await reader.read(65536):  # the hello, then EOF once the node closes it
            pass
        writer.close()
        await writer.wait_closed()
        assert any("closing connection" in r.getMessage() for r in caplog.records)


async def test_oversize_message_raises_at_tell():
    async with (
        node(Behaviors.ignore, "a", free_port()) as a,
        node(Behaviors.ignore, "b", free_port()) as b,
    ):
        with pytest.raises(SerializationError):
            b.resolve(a.path).tell(Greet("x" * (17 * 2**20), b.ignore_ref))


async def test_guardian_stopping_closes_remoting():
    port = free_port()

    @Behaviors.receive_message
    def quitter(_msg: str) -> Behavior[str]:
        return Behaviors.stopped()

    system = ActorSystem(quitter, "a", address=("127.0.0.1", port))
    async with system:
        assert _port_open(port)
        system.tell("quit")
        await system.when_terminated()
        assert not _port_open(port)


async def test_port_in_use_raises_and_leaks_nothing():
    port = free_port()
    async with node(Behaviors.ignore, "a", port):
        with pytest.raises(OSError):
            async with node(Behaviors.ignore, "b", port):
                pass


async def test_path_without_port_is_a_lookup_error():
    async with node(Behaviors.ignore, "a", free_port()) as a:
        with pytest.raises(LookupError):
            a.resolve("ohra://b@127.0.0.1/user")
        with pytest.raises(LookupError):
            a.resolve("ohra://b@127.0.0.1:notaport/user")


async def test_tell_after_close_is_a_dead_letter(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.DEBUG, logger="ohra.dead_letters")
    async with node(Behaviors.ignore, "a", free_port()) as a:
        remote = a.resolve("ohra://b@127.0.0.1:1/user")
    remote.tell(Greet("late", a.ignore_ref))  # the system is gone: nothing may start
    assert any("late" in r.getMessage() for r in caplog.records)


# --- a peer that stopped reading -----------------------------------------------------------------

from collections.abc import AsyncGenerator  # noqa: E402
from contextlib import asynccontextmanager  # noqa: E402

from typing import Any, cast  # noqa: E402

from ohra import DeadLetter, EventStream  # noqa: E402
from ohra.remote import RemoteSettings  # noqa: E402
from ohra.remote import Serialization, UniqueAddress  # noqa: E402
from ohra.remote.control import HandshakeReq, HandshakeRsp  # noqa: E402
from ohra.remote.remoting import MAX_FRAME, pack, read_frame  # noqa: E402

import base64  # noqa: E402
import os  # noqa: E402

# random bytes in base64: frames gzip, so a frame of this is still about 1 MiB on the wire
MIB_ON_THE_WIRE = base64.b64encode(os.urandom(2**20)).decode()


@asynccontextmanager
async def stalled_peer() -> AsyncGenerator[tuple[int, list[asyncio.StreamWriter]]]:
    """A listener that accepts and never reads, like a frozen process: what is sent to it stays
    in the sender's buffer. Yields its port and the accepted connections."""
    port = free_port()
    accepted: list[asyncio.StreamWriter] = []
    release = asyncio.Event()
    me = UniqueAddress("127.0.0.1", port, 1, "b")

    async def never_read(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        accepted.append(writer)
        # answer the sender's handshake, over a connection of its own, then read no more
        req = Serialization.decode(cast(Any, await read_frame(reader))["message"], str)
        assert isinstance(req, HandshakeReq)
        _, back = await asyncio.open_connection(req.from_.host, req.from_.port)
        accepted.append(back)
        for msg in (HandshakeReq(me, req.from_.address), HandshakeRsp(me)):
            back.write(pack({"kind": "ctl", "message": Serialization.encode(msg, str)}))
        await release.wait()

    server = await asyncio.start_server(never_read, "127.0.0.1", port)
    async with server:
        try:
            yield port, accepted
        finally:
            for w in accepted:
                w.transport.abort()
            release.set()


def writers(system: ActorSystem[Any]) -> list[asyncio.StreamWriter]:
    remoting = system.remoting
    assert remoting is not None
    associations = remoting._associations.values()  # pyright: ignore[reportPrivateUsage]
    return [w for a in associations if (w := a._writer) is not None]  # pyright: ignore[reportPrivateUsage]


def handshaken(system: ActorSystem[Any]) -> bool:
    """It has associations, each with its connection open and its peer's uid known."""
    remoting = system.remoting
    assert remoting is not None
    associations = remoting._associations.values()  # pyright: ignore[reportPrivateUsage]
    return bool(associations) and all(
        a.connected and a.state.unique_remote_address is not None for a in associations
    )


def unsent(system: ActorSystem[Any]) -> int:
    return sum(w.transport.get_write_buffer_size() for w in writers(system))


async def test_terminate_does_not_wait_for_a_peer_that_stopped_reading():
    async with stalled_peer() as (port, accepted):
        async with ActorSystem(
            Behaviors.ignore,
            "a",
            address=("127.0.0.1", free_port()),
            remote=RemoteSettings(shutdown_flush_timeout=0.05),
        ) as a:
            remote = a.resolve(f"ohra://b@127.0.0.1:{port}/user")
            for _ in range(8):  # more than the socket buffers take
                remote.tell(Greeted(MIB_ON_THE_WIRE))
            await eventually(lambda: unsent(a) > 0)
            a.terminate()
            try:
                await asyncio.wait_for(asyncio.shield(a.when_terminated()), 3)
            finally:
                for w in accepted:
                    w.transport.abort()  # a close stuck on the peer can finish now


async def test_tells_to_a_peer_that_stopped_reading_are_dead_letters_past_the_bound():
    dead: list[DeadLetter] = []

    @Behaviors.setup
    def recorder(ctx: ActorContext[DeadLetter]) -> Behavior[DeadLetter]:
        ctx.system.event_stream.tell(EventStream.Subscribe(DeadLetter, ctx.self))

        @Behaviors.receive_message
        def on_message(d: DeadLetter) -> Behavior[DeadLetter]:
            dead.append(d)
            return Behaviors.same

        return on_message

    async with (
        stalled_peer() as (port, _),
        ActorSystem(
            recorder,
            "a",
            address=("127.0.0.1", free_port()),
            remote=RemoteSettings(shutdown_flush_timeout=0.05),
        ) as a,
    ):
        remote = a.resolve(f"ohra://b@127.0.0.1:{port}/user")
        remote.tell(Greeted("first"))
        # the bound is for a connected peer: tells before the handshake is done are held instead
        await eventually(lambda: handshaken(a))
        for _ in range(MAX_FRAME // 2**20 + 8):
            remote.tell(Greeted(MIB_ON_THE_WIRE))
        await eventually(lambda: any(isinstance(d.message, Greeted) for d in dead))
        assert unsent(a) <= MAX_FRAME + 2**21  # the bound, plus the one frame that crossed it


async def _payload_ref_decodes_as_a_dead_letter_ref(path_on_b: str):
    """Pekko's resolveActorRef: a payload ref to a local path with no actor is an
    EmptyLocalActorRef, so the message that carries it is still delivered."""
    got: list[Greet] = []

    @Behaviors.receive_message
    def collect(msg: Greet) -> Behavior[Greet]:
        got.append(msg)
        return Behaviors.same

    async with node(Behaviors.ignore, "a", free_port()) as a, node(collect, "b", free_port()) as b:
        dead: list[DeadLetter] = []
        b.event_stream.tell(EventStream.Subscribe(DeadLetter, FunctionRef("dl", dead.append)))
        path = path_on_b.replace("BASE", b.address.root) if b.address else path_on_b
        a.resolve(b.path).tell(Greet("one", a.resolve(path)))
        a.resolve(b.path).tell(Greet("two", a.resolve(path)))
        await eventually(lambda: len(got) == 2)
        ref = got[0].reply_to
        assert ref.path == path
        assert ref == got[1].reply_to
        assert hash(ref) == hash(got[1].reply_to)
        ref.tell(Greet("late", b.ignore_ref))
        await eventually(lambda: bool(dead))
        assert dead[0].recipient == ref
        assert dead[0].message == Greet("late", b.ignore_ref)


async def test_a_payload_ref_to_a_stopped_local_actor_decodes_to_a_dead_letter_ref():
    await _payload_ref_decodes_as_a_dead_letter_ref("BASE/user/stopped")


async def test_a_payload_ref_to_an_expired_temp_path_decodes_to_a_dead_letter_ref():
    await _payload_ref_decodes_as_a_dead_letter_ref("BASE/temp/$999")


async def test_a_dead_letter_ref_keeps_its_path_when_sent_on():
    from ohra.remote.remoting import EmptyLocalActorRef
    from ohra.remote.serialization import Serialization

    async with node(Behaviors.ignore, "a", free_port()) as a:
        assert a.remoting is not None
        path = f"{a.address.root}/user/stopped"  # pyright: ignore[reportOptionalMemberAccess]
        ref = EmptyLocalActorRef(a, path)
        assert a.remoting.ref_path(ref) == path
        assert Serialization.encode(ref, a.remoting.ref_path, canonical=True) == (
            Serialization.encode(RemoteRef(path, a.remoting), a.remoting.ref_path, canonical=True)
        )


# --- actor uids on the wire (the uid cases of Pekko's RemoteActorRefProvider -------------------
# resolveActorRefWithLocalAddress and ActorCell.getChild(name, uid)) ------------------------------


def test_split_uid():
    from ohra.remote.remoting import split_uid

    assert split_uid("ohra://a@h:1/user/x#12") == ("ohra://a@h:1/user/x", 12)
    assert split_uid("ohra://a@h:1/user/x#-3") == ("ohra://a@h:1/user/x", -3)
    assert split_uid("ohra://a@h:1/user/x") == ("ohra://a@h:1/user/x", 0)
    assert split_uid("p#-2147483648") == ("p", -(2**31))
    assert split_uid("p#2147483647") == ("p", 2**31 - 1)
    # Pekko's uid is a 32-bit Int written in plain decimal digits
    for bad in ("y", "+5", " 5", "5 ", "1_0", "\u0663", "", "2147483648", "-2147483649", "1#2"):
        with pytest.raises(ValueError):
            split_uid(f"ohra://a@h:1/user/x#{bad}")


async def test_resolve_of_a_malformed_uid_is_a_lookup_error():
    async with node(Behaviors.ignore, "a", free_port()) as a:
        with pytest.raises(LookupError):
            a.resolve(f"{a.path}#abc")
        with pytest.raises(LookupError):
            a.resolve("ohra://b@127.0.0.1:1/user/x#abc")


@remotable
@dataclass(frozen=True)
class _SpawnX:
    name: str
    reply_to: ActorRef[ActorRef[Greet]]


@remotable
@dataclass(frozen=True)
class _StopX:
    name: str
    reply_to: ActorRef[str]


@dataclass(frozen=True)
class _Stopped:
    reply_to: ActorRef[str]


type _SpawnerMsg = _SpawnX | _StopX | _Stopped


def _spawner(got: list[Greet]) -> Behavior[_SpawnerMsg]:
    """b's guardian: spawns children that collect what they get, and stops them on request,
    replying once the child has stopped."""

    @Behaviors.receive_message
    def collect(msg: Greet) -> Behavior[Greet]:
        got.append(msg)
        return Behaviors.same

    @Behaviors.receive
    def receive(ctx: ActorContext[_SpawnerMsg], msg: _SpawnerMsg) -> Behavior[_SpawnerMsg]:
        match msg:
            case _SpawnX(name, reply_to):
                reply_to.tell(ctx.spawn(collect, name))
            case _StopX(name, reply_to):
                child = ctx.child(name)
                assert child is not None
                ctx.watch_with(child, _Stopped(reply_to))
                ctx.stop(child)
            case _Stopped(reply_to):
                reply_to.tell("stopped")
        return Behaviors.same

    return receive


async def test_a_ref_crosses_the_wire_with_its_uid():
    got: list[Greet] = []
    async with (
        node(Behaviors.ignore, "a", free_port()) as a,
        ActorSystem(_spawner(got), "b", address=("127.0.0.1", free_port())) as b,
    ):
        x: ActorRef[Greet] = await ask(b.resolve(b.path), lambda r: _SpawnX("x", r), timeout=1)
        remote: ActorRef[Greet] = await ask(
            a.resolve(b.path), lambda r: _SpawnX("y", r), timeout=1
        )
        assert isinstance(remote, RemoteRef)
        assert "#" not in remote.path
        assert remote.path.endswith("/user/y")
        assert remote.uid != 0
        assert remote.uid == b.resolve(remote.path).uid
        assert x.uid != remote.uid


async def test_stale_uid_message_is_a_dead_letter_after_recreation():
    from ohra.eventstream import DeadLetter, EventStream

    got: list[Greet] = []
    async with (
        node(Behaviors.ignore, "a", free_port()) as a,
        ActorSystem(_spawner(got), "b", address=("127.0.0.1", free_port())) as b,
    ):
        dead: list[DeadLetter] = []
        b.event_stream.tell(EventStream.Subscribe(DeadLetter, FunctionRef("dl", dead.append)))
        guardian = a.resolve(b.path)
        old: ActorRef[Greet] = await ask(guardian, lambda r: _SpawnX("x", r), timeout=1)
        assert await ask(guardian, lambda r: _StopX("x", r), timeout=1) == "stopped"
        new: ActorRef[Greet] = await ask(guardian, lambda r: _SpawnX("x", r), timeout=1)
        assert new.path == old.path and new != old
        old.tell(Greet("stale", a.ignore_ref))
        new.tell(Greet("fresh", a.ignore_ref))
        await eventually(lambda: [g.name for g in got] == ["fresh"])
        await eventually(
            lambda: any(isinstance(d.message, Greet) and d.message.name == "stale" for d in dead)
        )
        assert [g.name for g in got] == ["fresh"]


async def test_plain_path_ref_reaches_the_actor_and_is_unequal_to_the_decoded_one():
    got: list[Greet] = []
    async with (
        node(Behaviors.ignore, "a", free_port()) as a,
        ActorSystem(_spawner(got), "b", address=("127.0.0.1", free_port())) as b,
    ):
        decoded: ActorRef[Greet] = await ask(
            a.resolve(b.path), lambda r: _SpawnX("x", r), timeout=1
        )
        plain = a.resolve(decoded.path)
        assert plain.uid == 0
        assert plain != decoded
        plain.tell(Greet("plain", a.ignore_ref))
        await eventually(lambda: [g.name for g in got] == ["plain"])


async def test_a_payload_ref_with_a_stale_uid_decodes_to_a_dead_letter_ref():
    from ohra.remote.remoting import EmptyLocalActorRef

    async with ActorSystem(_spawner([]), "a", address=("127.0.0.1", free_port())) as a:
        assert a.remoting is not None
        x: ActorRef[Greet] = await ask(a, lambda r: _SpawnX("x", r), timeout=1)
        ref = a.remoting.resolve_payload(f"{x.path}#{x.uid + 1}")
        assert isinstance(ref, EmptyLocalActorRef)
        assert ref.path == x.path
        assert ref.uid == x.uid + 1
        assert a.remoting.resolve_payload(f"{x.path}#{x.uid}") is x
        assert a.remoting.resolve_payload(x.path) is x


async def test_a_dead_letter_for_an_unreachable_node_names_the_ref_with_its_uid():
    from ohra.eventstream import DeadLetter, EventStream

    closed = free_port()
    quick = RemoteSettings(handshake_timeout=0.3, handshake_retry_interval=0.05)
    async with ActorSystem(
        Behaviors.ignore, "b", address=("127.0.0.1", free_port()), remote=quick
    ) as b:
        assert b.remoting is not None
        dead: list[DeadLetter] = []
        b.event_stream.tell(EventStream.Subscribe(DeadLetter, FunctionRef("dl", dead.append)))
        ref = RemoteRef(f"ohra://a@127.0.0.1:{closed}/user/x", b.remoting, 7)
        ref.tell(Greet("nobody home", b.ignore_ref))
        await eventually(lambda: bool(dead), timeout=3)
        assert dead[0].recipient == ref
