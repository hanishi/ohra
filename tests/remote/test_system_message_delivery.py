"""Acked delivery of system messages between two real nodes: Apache Pekko's
SystemMessageDeliverySpec (remote/src/test/scala/org/apache/pekko/remote/artery/) and the
redelivery case of AttemptSysMsgRedeliverySpec (remote-tests/src/multi-jvm/), as behavior over
real connections rather than as stage tests. A test drops chosen ``sys`` frames by wrapping the
receiver's ``Remoting._handle``, and chosen acks by wrapping the sender's ``_handle_control``.

Not ported here: "be delivered with real actors", "be flushed on shutdown" and the "concurrent
idle stopping" cases need remote ``watch`` and come with it. ohra never stops idle connections,
so the idle-stopping cases without a cluster have no counterpart."""

import asyncio
import json
import logging
import random
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace

import pytest

from ohra import ActorSystem, Behavior, Behaviors, DeadLetter, EventStream, remotable
from ohra.ref import FunctionRef
from ohra.remote import (
    Direction,
    QuarantinedEvent,
    RemoteSettings,
    Serialization,
    SerializationError,
)
from ohra.remote.association import Association
from ohra.remote.remoting import MAX_FRAME
from ohra.remote.serialization import Json
from ohra.remote.system_message_delivery import Ack, AckedDeliveryMessage, Nack
from ohra.remote.throttler import Blackhole, Throttler, TokenBucket, Unthrottled
from tests.util import FAST_REMOTE, eventually, free_port

SETTINGS = replace(FAST_REMOTE, system_message_resend_interval=0.05)


@remotable
@dataclass(frozen=True)
class SysMsg(AckedDeliveryMessage):
    text: str


@remotable
@dataclass(frozen=True)
class Plain:
    text: str


def collector(got: list[str]) -> Behavior[SysMsg | Plain]:
    @Behaviors.receive_message
    def on_message(msg: SysMsg | Plain) -> Behavior[SysMsg | Plain]:
        got.append(msg.text)
        return Behaviors.same

    return on_message


@asynccontextmanager
async def node(
    name: str,
    got: list[str] | None = None,
    port: int | None = None,
    settings: RemoteSettings = SETTINGS,
) -> AsyncGenerator[ActorSystem[SysMsg | Plain]]:
    behavior = collector(got) if got is not None else Behaviors.ignore
    address = ("127.0.0.1", port or free_port())
    async with ActorSystem(behavior, name, address=address, remote=settings) as system:
        yield system


def intercept(system: ActorSystem[SysMsg | Plain], drop: Callable[[int], bool]) -> list[int]:
    """Drops the ``sys`` frames whose seq ``drop`` picks; returns every seq that arrives."""
    remoting = system.remoting
    assert remoting is not None
    handle = remoting._handle  # pyright: ignore[reportPrivateUsage]
    seen: list[int] = []

    def dropping(frame: Json) -> None:
        if isinstance(frame, dict) and frame.get("kind") == "sys":
            seq = frame.get("seq")
            assert isinstance(seq, int)
            seen.append(seq)
            if drop(seq):
                return
        handle(frame)

    remoting._handle = dropping  # pyright: ignore[reportPrivateUsage]
    return seen


def first_arrival_of(*seqs: int) -> Callable[[int], bool]:
    left = set(seqs)

    def drop(seq: int) -> bool:
        if seq in left:
            left.discard(seq)
            return True
        return False

    return drop


def drop_acks(system: ActorSystem[SysMsg | Plain], drop: Callable[[], bool]) -> None:
    remoting = system.remoting
    assert remoting is not None
    handle = remoting._handle_control  # pyright: ignore[reportPrivateUsage]

    def dropping(control: object) -> None:
        if isinstance(control, Ack | Nack) and drop():
            return
        handle(control)

    remoting._handle_control = dropping  # pyright: ignore[reportPrivateUsage]


def dead_letters(system: ActorSystem[SysMsg | Plain]) -> list[DeadLetter]:
    dead: list[DeadLetter] = []
    system.event_stream.tell(EventStream.Subscribe(DeadLetter, FunctionRef("dl", dead.append)))
    return dead


def association(a: ActorSystem[SysMsg | Plain], b: ActorSystem[SysMsg | Plain]) -> Association:
    assert a.remoting is not None and b.address is not None
    return a.remoting.association(b.address.address)


def texts(n: int, start: int = 1) -> list[str]:
    return [f"msg-{i}" for i in range(start, start + n)]


async def handshaken(a: ActorSystem[SysMsg | Plain], b: ActorSystem[SysMsg | Plain]) -> None:
    """A user message to nobody on b, so the handshake is complete before a test starts."""
    a.resolve(f"{b.path}/nobody").tell(Plain("hello"))
    await eventually(lambda: association(a, b).state.unique_remote_address is not None)


async def test_system_messages_are_delivered_in_order():
    got: list[str] = []
    async with node("a") as a, node("b", got) as b:
        ref = a.resolve(b.path)
        for text in texts(5):
            ref.tell(SysMsg(text))
        await eventually(lambda: got == texts(5))


async def test_resent_when_some_in_the_middle_are_lost():
    got: list[str] = []
    async with node("a") as a, node("b", got) as b:
        seen = intercept(b, first_arrival_of(3, 4))
        ref = a.resolve(b.path)
        for text in texts(5):
            ref.tell(SysMsg(text))
        await eventually(lambda: got == texts(5))
        await asyncio.sleep(0.15)  # a few resend ticks: nothing arrives twice
        assert got == texts(5) and seen.count(3) >= 2 and seen.count(4) >= 2


async def test_resent_when_first_is_lost():
    got: list[str] = []
    async with node("a") as a, node("b", got) as b:
        seen = intercept(b, first_arrival_of(1))
        ref = a.resolve(b.path)
        for text in texts(3):
            ref.tell(SysMsg(text))
        await eventually(lambda: got == texts(3))
        await asyncio.sleep(0.15)
        assert got == texts(3) and seen.count(1) >= 2


async def test_resent_when_last_is_lost():
    got: list[str] = []
    async with node("a") as a, node("b", got) as b:
        seen = intercept(b, first_arrival_of(3))
        ref = a.resolve(b.path)
        for text in texts(3):
            ref.tell(SysMsg(text))
        await eventually(lambda: got == texts(3))
        await asyncio.sleep(0.15)
        assert got == texts(3) and seen.count(3) >= 2


async def test_deliver_all_during_stress_and_random_dropping():
    got: list[str] = []
    rng = random.Random(1)
    async with node("a") as a, node("b", got) as b:
        seen = intercept(b, lambda _: rng.random() < 0.05)
        drop_acks(a, lambda: rng.random() < 0.05)
        ref = a.resolve(b.path)
        for text in texts(200):
            ref.tell(SysMsg(text))
        await eventually(lambda: got == texts(200), timeout=10.0)
        assert len(seen) > 200  # some were dropped and resent


async def test_deliver_all_during_throttling_and_random_dropping():
    got: list[str] = []
    rng = random.Random(1)
    async with node("a") as a, node("b", got) as b:
        assert a.remoting is not None and b.address is not None
        await handshaken(a, b)
        a.remoting.throttler = throttler = Throttler()
        # Pekko's 200 elements a second with a burst of 10, in bytes of ~200-byte frames
        throttler.set_throttle(
            "127.0.0.1", b.address.port, Direction.SEND, TokenBucket(2000, 40000.0, 0, 0)
        )
        seen = intercept(b, lambda _: rng.random() < 0.05)
        drop_acks(a, lambda: rng.random() < 0.05)
        ref = a.resolve(b.path)
        for text in texts(100):
            ref.tell(SysMsg(text))
        await eventually(lambda: got == texts(100), timeout=10.0)
        assert len(seen) > 100


async def test_acks_empty_the_unacknowledged_buffer():
    got: list[str] = []
    async with node("a") as a, node("b", got) as b:
        ref = a.resolve(b.path)
        for text in texts(3):
            ref.tell(SysMsg(text))
        await eventually(lambda: got == texts(3))
        delivery = association(a, b).system_delivery
        await eventually(lambda: not delivery.unacknowledged)


async def test_a_blackholed_link_redelivers_after_pass_through():
    got: list[str] = []
    async with node("a") as a, node("b", got) as b:
        assert a.remoting is not None and b.address is not None
        await handshaken(a, b)
        a.remoting.throttler = throttler = Throttler()
        throttler.set_throttle("127.0.0.1", b.address.port, Direction.BOTH, Blackhole())
        ref = a.resolve(b.path)
        for text in texts(3):
            ref.tell(SysMsg(text))
        await asyncio.sleep(0.2)
        assert got == []
        throttler.set_throttle("127.0.0.1", b.address.port, Direction.BOTH, Unthrottled())
        await eventually(lambda: got == texts(3))


async def test_a_dropped_connection_mid_stream_loses_nothing():
    got: list[str] = []
    async with node("a") as a, node("b", got) as b:
        assert a.remoting is not None and b.address is not None
        intercept(b, first_arrival_of(3))
        ref = a.resolve(b.path)
        for text in texts(3):
            ref.tell(SysMsg(text))
        await eventually(lambda: got == texts(2))
        await a.remoting.disconnect("127.0.0.1", b.address.port)
        for text in texts(2, start=4):
            ref.tell(SysMsg(text))
        await eventually(lambda: got == texts(5))
        assert not association(a, b).state.is_quarantined()


async def test_system_messages_keep_their_place_behind_held_user_messages():
    got: list[str] = []
    async with node("a") as a, node("b", got) as b:
        assert a.remoting is not None and b.address is not None
        a.remoting.throttler = throttler = Throttler()
        # b's HandshakeRsp never reaches a: everything waits for the handshake
        throttler.set_throttle("127.0.0.1", b.address.port, Direction.RECEIVE, Blackhole())
        ref = a.resolve(b.path)
        ref.tell(Plain("user-1"))
        ref.tell(SysMsg("sys-1"))
        ref.tell(Plain("user-2"))
        await asyncio.sleep(0.1)
        throttler.set_throttle("127.0.0.1", b.address.port, Direction.RECEIVE, Unthrottled())
        await eventually(lambda: sorted(got) == ["sys-1", "user-1", "user-2"])
        assert got.index("user-1") < got.index("sys-1")


async def test_an_ack_beyond_the_highest_sent_is_ignored(caplog: pytest.LogCaptureFixture):
    got: list[str] = []
    async with node("a") as a, node("b", got) as b:
        await handshaken(a, b)
        intercept(b, first_arrival_of(1))
        a.resolve(b.path).tell(SysMsg("msg-1"))
        delivery = association(a, b).system_delivery
        assert len(delivery.unacknowledged) == 1
        delivery.ack(99)
        assert len(delivery.unacknowledged) == 1
        with caplog.at_level(logging.WARNING, logger="ohra.remote"):
            delivery.nack(99)
        assert "negative acknowledgement" not in caplog.text
        await eventually(lambda: got == ["msg-1"])


async def test_an_unsendable_system_message_raises_and_numbers_nothing():
    got: list[str] = []
    async with node("a") as a, node("b", got) as b:
        await handshaken(a, b)
        seen = intercept(b, lambda _: False)
        ref = a.resolve(b.path)
        with pytest.raises(SerializationError):
            ref.tell(SysMsg("x" * (MAX_FRAME + 1)))
        ref.tell(SysMsg("msg-1"))
        await eventually(lambda: got == ["msg-1"])
        assert seen == [1]


def quarantined_events(system: ActorSystem[SysMsg | Plain]) -> list[QuarantinedEvent]:
    events: list[QuarantinedEvent] = []
    system.event_stream.tell(
        EventStream.Subscribe(QuarantinedEvent, FunctionRef("q", events.append))
    )
    return events


def blackhole_send(a: ActorSystem[SysMsg | Plain], b: ActorSystem[SysMsg | Plain]) -> None:
    assert a.remoting is not None and b.address is not None
    a.remoting.throttler = throttler = Throttler()
    throttler.set_throttle("127.0.0.1", b.address.port, Direction.SEND, Blackhole())


def dead_texts(dead: list[DeadLetter]) -> list[str]:
    return [d.message.text for d in dead if isinstance(d.message, SysMsg)]


async def test_buffer_overflow_quarantines():
    async with (
        node("a", settings=replace(SETTINGS, system_message_buffer_size=3)) as a,
        node("b", []) as b,
    ):
        peer = b.address
        assert peer is not None
        await handshaken(a, b)
        events, dead = quarantined_events(a), dead_letters(a)
        blackhole_send(a, b)
        ref = a.resolve(b.path)
        for text in texts(4):
            ref.tell(SysMsg(text))
        await eventually(lambda: QuarantinedEvent(peer) in events)
        await eventually(lambda: "msg-4" in dead_texts(dead))


async def test_give_up_quarantines_with_pending_as_dead_letters(caplog: pytest.LogCaptureFixture):
    quick = replace(SETTINGS, give_up_system_message_after=0.3)
    async with node("a", settings=quick) as a, node("b", []) as b:
        peer = b.address
        assert peer is not None
        await handshaken(a, b)
        events, dead = quarantined_events(a), dead_letters(a)
        blackhole_send(a, b)
        ref = a.resolve(b.path)
        with caplog.at_level(logging.WARNING, logger="ohra.remote"):
            for text in texts(2):
                ref.tell(SysMsg(text))
            await eventually(lambda: QuarantinedEvent(peer) in events)
        await eventually(lambda: sorted(dead_texts(dead)) == texts(2))
        assert "Gave up sending system message to" in caplog.text
        assert "SystemMessageDelivery stopped with [2] pending system messages." in caplog.text


async def test_give_up_counts_from_the_last_ack():
    got: list[str] = []
    quick = replace(SETTINGS, give_up_system_message_after=0.4)
    async with node("a", settings=quick) as a, node("b", got) as b:
        events = quarantined_events(a)
        # seq 1 is lost, so every later one is nacked: the queue stays non-empty for longer than
        # give_up_system_message_after, and only the nacks' acks keep delivery from giving up
        intercept(b, first_arrival_of(1))
        ref = a.resolve(b.path)
        for text in texts(30):
            ref.tell(SysMsg(text))
            await asyncio.sleep(0.02)
        await eventually(lambda: got == texts(30))
        assert events == [] and not association(a, b).state.is_quarantined()


async def test_quarantine_clears_the_delivery():
    async with node("a") as a, node("b", []) as b:
        assert a.remoting is not None and b.address is not None
        await handshaken(a, b)
        intercept(b, lambda _: True)
        dead = dead_letters(a)
        ref = a.resolve(b.path)
        for text in texts(2):
            ref.tell(SysMsg(text))
        a.remoting.quarantine(b.address.address, b.address.uid, "Test")
        await eventually(lambda: sorted(dead_texts(dead)) == texts(2))
        assert association(a, b).system_delivery.seq_no == 0


async def test_a_new_incarnation_clears_the_delivery():
    got: list[str] = []
    got2: list[str] = []
    port = free_port()
    async with node("a") as a:
        assert a.remoting is not None
        dead = dead_letters(a)
        async with node("b", got, port) as b:
            assert b.remoting is not None and b.address is not None
            ref = a.resolve(b.path)
            ref.tell(SysMsg("msg-1"))
            await eventually(lambda: got == ["msg-1"])
            intercept(b, lambda _: True)
            ref.tell(SysMsg("msg-2"))
            state_of = association(a, b)
            await eventually(
                lambda: [e.seq_no for e in state_of.system_delivery.unacknowledged] == [2]
            )
            # a crash: no termination hint, so a notices only the new incarnation
            await b.remoting.close(flush=False)
        async with node("b", got2, port) as b2:
            assert b2.address is not None
            seen = intercept(b2, lambda _: False)
            await eventually(lambda: state_of.state.incarnation == 2, timeout=3.0)
            await eventually(lambda: dead_texts(dead) == ["msg-2"])
            a.resolve(b2.path).tell(SysMsg("again"))
            await eventually(lambda: got2 == ["again"])
            assert seen[-1] == 1 and not state_of.state.is_quarantined()


async def test_system_messages_before_a_handshake_that_times_out_are_dead_letters(
    caplog: pytest.LogCaptureFixture,
):
    quick = replace(SETTINGS, handshake_timeout=0.3)
    async with node("a", settings=quick) as a:
        dead = dead_letters(a)
        with caplog.at_level(logging.WARNING, logger="ohra.remote"):
            a.resolve(f"ohra://b@127.0.0.1:{free_port()}/user").tell(SysMsg("msg-1"))
            await eventually(lambda: dead_texts(dead) == ["msg-1"])
            await eventually(lambda: "ignored because unknown UID" in caplog.text)
        assert "SendQueue stopped with [1] pending system messages." in caplog.text


async def test_close_dead_letters_unacknowledged_system_messages(
    caplog: pytest.LogCaptureFixture,
):
    async with node("b", []) as b:
        intercept(b, lambda _: True)
        with caplog.at_level(logging.DEBUG, logger="ohra.dead_letters"):
            async with node("a") as a:
                ref = a.resolve(b.path)
                for text in texts(2):
                    ref.tell(SysMsg(text))
                delivery = association(a, b).system_delivery
                await eventually(lambda: len(delivery.unacknowledged) == 2)
        dead = [r.getMessage() for r in caplog.records if r.name == "ohra.dead_letters"]
        assert [m for m in dead if "SysMsg(text='msg-1')" in m]
        assert [m for m in dead if "SysMsg(text='msg-2')" in m]
        assert delivery._tick is None  # pyright: ignore[reportPrivateUsage]


async def test_a_restarted_peer_does_not_take_the_old_incarnations_first_message():
    got2: list[str] = []
    port = free_port()
    async with node("a") as a:
        assert a.remoting is not None
        dead = dead_letters(a)
        async with node("b", [], port) as b:
            assert b.remoting is not None
            await handshaken(a, b)
            intercept(b, lambda _: True)
            a.resolve(b.path).tell(SysMsg("old-1"))
            state_of = association(a, b)
            await eventually(lambda: len(state_of.system_delivery.unacknowledged) == 1)
            await b.remoting.close(flush=False)
        async with node("b", got2, port) as b2:
            await eventually(lambda: state_of.state.incarnation == 2, timeout=3.0)
            await eventually(lambda: dead_texts(dead) == ["old-1"])
            a.resolve(b2.path).tell(SysMsg("again"))
            await eventually(lambda: got2 == ["again"])


async def test_system_messages_keep_their_order_when_an_inbound_handshake_comes_first():
    got: list[str] = []
    async with node("a") as a, node("b", got) as b:
        assert a.remoting is not None and b.address is not None
        a.remoting.throttler = throttler = Throttler()
        # a's own connection to b cannot handshake, but b's HandshakeReq to a teaches a its uid
        throttler.set_throttle("127.0.0.1", b.address.port, Direction.RECEIVE, Blackhole())
        ref = a.resolve(b.path)
        ref.tell(SysMsg("first"))
        a.remoting.complete_handshake(b.address)  # as b's HandshakeReq would
        ref.tell(SysMsg("second"))
        throttler.set_throttle("127.0.0.1", b.address.port, Direction.RECEIVE, Unthrottled())
        await eventually(lambda: len(got) == 2)
        assert got == ["first", "second"]


async def test_a_peer_unreachable_past_handshake_timeout_is_reconnected_by_the_resend_tick():
    got2: list[str] = []
    port = free_port()
    async with node("a", settings=replace(SETTINGS, handshake_timeout=0.3)) as a:
        assert a.remoting is not None
        dead = dead_letters(a)
        async with node("b", [], port) as b:
            assert b.remoting is not None and b.address is not None
            await handshaken(a, b)
            await b.remoting.close(flush=False)
        state_of = a.remoting.association(b.address.address)
        a.resolve(b.path).tell(SysMsg("pending"))
        await asyncio.sleep(1.0)  # several handshake timeouts while b is gone
        async with node("b", got2, port):
            await eventually(lambda: state_of.state.incarnation == 2, timeout=3.0)
            await eventually(lambda: dead_texts(dead) == ["pending"])


async def test_acks_from_a_quarantined_peer_are_dropped(caplog: pytest.LogCaptureFixture):
    async with node("a") as a, node("b", []) as b:
        assert a.remoting is not None and b.remoting is not None
        assert a.address is not None and b.address is not None
        await handshaken(a, b)
        b.resolve(f"{a.path}/nobody").tell(Plain("hello"))  # b's connection to a is up
        await eventually(lambda: association(b, a).state.unique_remote_address is not None)
        reached: list[object] = []
        handle = a.remoting._handle_control  # pyright: ignore[reportPrivateUsage]

        def recording(control: object) -> None:
            reached.append(control)
            handle(control)

        a.remoting._handle_control = recording  # pyright: ignore[reportPrivateUsage]
        a.remoting.quarantine(b.address.address, b.address.uid, "Test")
        with caplog.at_level(logging.DEBUG, logger="ohra.remote"):
            b.remoting.send_control(a.address.address, Ack(1, b.address))
            b.remoting.send_control(a.address.address, Nack(1, b.address))
            await eventually(lambda: "Dropping message [Nack]" in caplog.text)
        assert "Dropping message [Ack]" in caplog.text
        assert not [c for c in reached if isinstance(c, Ack | Nack)]


async def test_a_system_frame_whose_ack_reply_to_is_the_receiver_is_dropped():
    got: list[str] = []
    async with node("b", got) as b:
        assert b.remoting is not None and b.address is not None
        frame = json.loads(
            b.remoting.system_frame(b.path, json.dumps(Serialization.encode(SysMsg("x"), str)), 1)[
                4:
            ]
        )
        frame["ack_reply_to"] = Serialization.encode(b.address, str)
        b.remoting._handle(frame)  # pyright: ignore[reportPrivateUsage]
        await asyncio.sleep(0.05)
        assert got == []


async def test_an_ack_takes_acked_messages_out_of_the_resend_queue():
    async with node("a") as a, node("b", []) as b:
        await handshaken(a, b)
        intercept(b, lambda _: True)
        ref = a.resolve(b.path)
        for text in texts(2):
            ref.tell(SysMsg(text))
        delivery = association(a, b).system_delivery
        # nothing else shows the resend queue: as after a tick while the connection is down
        delivery.resending.extend(delivery.unacknowledged)
        delivery.ack(1)
        assert [e.seq_no for e in delivery.resending] == [2]
