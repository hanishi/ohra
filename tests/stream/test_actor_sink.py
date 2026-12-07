"""ActorSink.actor_ref and actor_ref_with_backpressure, after Apache Pekko's ActorSourceSinkSpec
("ActorSink should")."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator
from dataclasses import dataclass

import pytest

from ohra import ActorRef, ActorSystem, Behaviors, remotable
from ohra.stream import DONE, AbruptStageTerminationError, ActorSink, Keep, Source
from ohra.testkit import ActorTestKit, TestProbe
from tests.util import FAST_REMOTE, eventually, free_port, remote_target


async def test_actor_sink_sends_elements_then_complete():
    async with ActorTestKit() as kit:
        probe: TestProbe[object] = kit.create_test_probe()
        sink = ActorSink.actor_ref(probe.ref, "done", lambda e: f"FAILED: {e}")
        Source.from_iterable([1, 2]).run_with(sink, kit.system)
        await probe.expect_message(1)
        await probe.expect_message(2)
        await probe.expect_message("done")


async def test_actor_sink_sends_failure_message():
    async with ActorTestKit() as kit:
        probe: TestProbe[object] = kit.create_test_probe()
        sink = ActorSink.actor_ref(probe.ref, "done", lambda e: f"FAILED: {e}")
        Source.failed(RuntimeError("boom")).run_with(sink, kit.system)
        await probe.expect_message("FAILED: boom")


async def test_actor_sink_sends_failure_message_when_the_stream_is_aborted():
    suspended = asyncio.Event()

    async def never() -> AsyncGenerator[int, None]:
        suspended.set()
        await asyncio.Event().wait()  # never set: suspended mid-pull
        yield 0

    failures: list[BaseException] = []
    async with ActorTestKit() as kit:
        probe: TestProbe[object] = kit.create_test_probe()
        sink = ActorSink.actor_ref(probe.ref, "done", failures.append)
        Source.from_async_iterable(never).run_with(sink, kit.system)
        await suspended.wait()
        kit.system.terminate()
        await kit.system.when_terminated()
    assert len(failures) == 1
    assert isinstance(failures[0], AbruptStageTerminationError)


async def test_actor_sink_cancels_upstream_when_its_target_stops():
    suspended = asyncio.Event()
    log: list[str] = []

    async def never() -> AsyncGenerator[int, None]:
        try:
            suspended.set()
            await asyncio.Event().wait()  # never set: suspended mid-pull
            yield 0
        finally:
            log.append("closed")

    async with ActorTestKit() as kit:
        probe: TestProbe[object] = kit.create_test_probe()
        sink = ActorSink.actor_ref(probe.ref, "done", lambda e: e)
        done = (
            Source.from_async_iterable(never)
            .watch_termination(Keep.right)
            .to(sink)
            .run(kit.system)
        )
        await suspended.wait()
        probe.stop()
        assert await asyncio.wait_for(done, 1) is DONE
        assert log == ["closed"]


@remotable
@dataclass(frozen=True)
class SinkDone:
    pass


async def test_actor_sink_to_a_remote_ref_completes_when_it_stops():
    suspended = asyncio.Event()

    async def never() -> AsyncGenerator[int, None]:
        suspended.set()
        await asyncio.Event().wait()  # never set: suspended mid-pull
        yield 0

    async with remote_target(Behaviors.ignore) as (a, target, stop):
        sink = ActorSink.actor_ref(target, SinkDone(), lambda e: e)
        done = Source.from_async_iterable(never).watch_termination(Keep.right).to(sink).run(a)
        await suspended.wait()
        stop()
        assert await asyncio.wait_for(done, 3) is DONE


async def test_actor_sink_to_a_remote_ref_without_remote_watch_logs_no_warning(
    caplog: pytest.LogCaptureFixture,
):
    caplog.set_level(logging.WARNING)
    async with (
        ActorSystem(
            Behaviors.ignore, "a", address=("127.0.0.1", free_port()), remote=FAST_REMOTE
        ) as a,
        ActorSystem(
            Behaviors.ignore, "b", address=("127.0.0.1", free_port()), remote=FAST_REMOTE
        ) as b,
    ):
        sink = ActorSink.actor_ref(a.resolve(b.path), SinkDone(), lambda e: e)
        assert await Source.single(1).watch_termination(Keep.right).to(sink).run(a) is DONE
    assert "Dropped remote Watch" not in caplog.text


async def test_unwatching_a_remote_ref_with_its_terminated_queued_leaves_no_dead_letter(
    caplog: pytest.LogCaptureFixture,
):
    from ohra.cell import _DeathNotify  # pyright: ignore[reportPrivateUsage]
    from ohra.stream.ops import watch_ref

    async with remote_target(Behaviors.ignore) as (a, target, _):
        root = a._system_root  # pyright: ignore[reportPrivateUsage]
        before = set(root.children.values())
        unwatch = watch_ref(target, lambda: None)
        (child,) = set(root.children.values()) - before
        await eventually(lambda: target in child.watching)
        with caplog.at_level("DEBUG", logger="ohra.dead_letters"):
            child.send_sys(_DeathNotify(target, None, None))  # its Terminated, not yet handled
            unwatch()
            await child.done
        assert not [r for r in caplog.records if r.name == "ohra.dead_letters"]


@dataclass(frozen=True)
class Init:
    ack_to: ActorRef[str]


@dataclass(frozen=True)
class Msg:
    ack_to: ActorRef[str]
    msg: int


@dataclass(frozen=True)
class Failed:
    error: BaseException


type AckProto = Init | Msg | Failed | str


async def test_actor_sink_with_backpressure_waits_for_ack():
    async with ActorTestKit() as kit:
        probe: TestProbe[AckProto] = kit.create_test_probe()
        sink = ActorSink.actor_ref_with_backpressure(
            probe.ref, Msg, Init, "ack", "complete", Failed
        )
        Source.from_iterable([1]).run_with(sink, kit.system)
        init = await probe.expect_message_type(Init)
        await probe.expect_no_message(0.05)  # no element before the first ack
        init.ack_to.tell("ack")
        msg = await probe.expect_message_type(Msg)
        assert msg.msg == 1
        msg.ack_to.tell("ack")
        await probe.expect_message("complete")


async def test_actor_sink_with_backpressure_ignores_other_messages_to_its_ref():
    async with ActorTestKit() as kit:
        probe: TestProbe[AckProto] = kit.create_test_probe()
        sink = ActorSink.actor_ref_with_backpressure(
            probe.ref, Msg, Init, "ack", "complete", Failed
        )
        Source.from_iterable([1, 2]).run_with(sink, kit.system)
        init = await probe.expect_message_type(Init)
        init.ack_to.tell("not an ack")
        await probe.expect_no_message(0.05)
        init.ack_to.tell("ack")
        assert (await probe.expect_message_type(Msg)).msg == 1
        init.ack_to.tell("ack")
        assert (await probe.expect_message_type(Msg)).msg == 2
        init.ack_to.tell("ack")
        await probe.expect_message("complete")


async def test_actor_sink_with_backpressure_sends_failure_message():
    async with ActorTestKit() as kit:
        probe: TestProbe[AckProto] = kit.create_test_probe()
        sink = ActorSink.actor_ref_with_backpressure(
            probe.ref, Msg, Init, "ack", "complete", Failed
        )
        Source.failed(RuntimeError("boom")).run_with(sink, kit.system)
        await probe.expect_message_type(Init)
        failed = await probe.expect_message_type(Failed)
        assert str(failed.error) == "boom"
