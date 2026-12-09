"""ActorSource.actor_ref, after Apache Pekko's ActorSourceSinkSpec, the overflow, completion and
termination cases of ActorRefSourceSpec, and StageActorRefSpec's watch cases: the materialized ref
is the stage actor, a function ref of the stream supervisor that stops when the stage does."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from typing import Any

import pytest

from ohra import ActorContext, ActorRef, ActorSystem, Behavior, Behaviors, Signal, Terminated
from ohra.eventstream import EventStream
from ohra.receptionist import Find, Listing, Register, Registered, ServiceKey
from ohra.ref import FunctionRef
from ohra.remote.remoting import with_uid
from ohra.stream import (
    ActorSink,
    ActorSource,
    BufferOverflowError,
    Keep,
    OverflowStrategy,
    Sink,
    SinkQueue,
    Source,
)
from ohra.testkit import ActorTestKit, TestProbe

from ..util import FAST_REMOTE, eventually, free_port


def source(
    buffer_size: int = 10, overflow_strategy: OverflowStrategy = OverflowStrategy.drop_head
) -> Source[object, ActorRef[object]]:
    return ActorSource.actor_ref(
        completion_matcher=lambda m: m == "complete",
        failure_matcher=lambda m: RuntimeError("boom!") if m == "fail" else None,
        buffer_size=buffer_size,
        overflow_strategy=overflow_strategy,
    )


def run(
    kit: ActorTestKit,
    buffer_size: int = 10,
    overflow_strategy: OverflowStrategy = OverflowStrategy.drop_head,
) -> tuple[ActorRef[object], SinkQueue[object]]:
    return source(buffer_size, overflow_strategy).to_mat(Sink.queue(), Keep.both).run(kit.system)


def waiting(ref: ActorRef[object]) -> bool:
    """The source is suspended in its own wait: downstream pulls and the buffer is empty."""
    return ref._fn.__self__._waiter is not None  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType]


@dataclass(frozen=True)
class WatchIt:
    ref: ActorRef[Any]


@dataclass(frozen=True)
class UnwatchIt:
    ref: ActorRef[Any]


def watcher(seen: ActorRef[object]) -> Behavior[WatchIt | UnwatchIt]:
    """Watches (unwatches) what it is told to, says "watching" ("unwatched") once the watch
    (unwatch) is sent, and passes each Terminated's ref on to ``seen``."""

    def on_message(
        ctx: ActorContext[WatchIt | UnwatchIt], msg: WatchIt | UnwatchIt
    ) -> Behavior[WatchIt | UnwatchIt]:
        match msg:
            case WatchIt(ref):
                ctx.watch(ref)
                seen.tell("watching")
            case UnwatchIt(ref):
                ctx.unwatch(ref)
                seen.tell("unwatched")
        return Behaviors.same

    def on_signal(
        ctx: ActorContext[WatchIt | UnwatchIt], sig: Signal
    ) -> Behavior[WatchIt | UnwatchIt]:
        if isinstance(sig, Terminated):
            seen.tell(sig.ref)
        return Behaviors.same

    return Behaviors.receive(on_message).receive_signal(on_signal)


async def watched(kit: ActorTestKit, ref: ActorRef[object]) -> TestProbe[object]:
    """A probe that gets ``ref`` once ``ref`` has terminated, watched from before this returns."""
    probe: TestProbe[object] = kit.create_test_probe()
    kit.spawn(watcher(probe.ref)).tell(WatchIt(ref))
    await probe.expect_message("watching")
    return probe


async def test_send_messages_and_complete():
    async with ActorTestKit() as kit:
        ref, q = run(kit)
        ref.tell("one")
        ref.tell("two")
        ref.tell("complete")
        assert [m async for m in q] == ["one", "two"]


async def test_send_messages_and_complete_into_a_seq():
    async with ActorTestKit() as kit:
        ref, out = source().to_mat(Sink.seq(), Keep.both).run(kit.system)
        ref.tell("one")
        ref.tell("two")
        ref.tell("complete")
        assert await out == ["one", "two"]


async def test_fail_the_stream():
    async with ActorTestKit() as kit:
        ref, q = run(kit)
        ref.tell("fail")
        with pytest.raises(RuntimeError, match="boom!"):
            await q.pull()


async def test_failure_overtakes_draining_after_completion():
    async with ActorTestKit() as kit:
        ref, q = run(kit)
        ref.tell("a")
        ref.tell("complete")
        ref.tell("fail")
        with pytest.raises(RuntimeError, match="boom!"):
            await q.pull()


async def test_drop_head_keeps_the_newest():
    async with ActorTestKit() as kit:
        ref, q = run(kit, 2, OverflowStrategy.drop_head)
        for m in (1, 2, 3, "complete"):
            ref.tell(m)
        assert [m async for m in q] == [2, 3]


async def test_drop_tail_replaces_the_newest_buffered():
    async with ActorTestKit() as kit:
        ref, q = run(kit, 2, OverflowStrategy.drop_tail)
        for m in (1, 2, 3, "complete"):
            ref.tell(m)
        assert [m async for m in q] == [1, 3]


async def test_drop_buffer_keeps_only_the_new_one():
    async with ActorTestKit() as kit:
        ref, q = run(kit, 2, OverflowStrategy.drop_buffer)
        for m in (1, 2, 3, "complete"):
            ref.tell(m)
        assert [m async for m in q] == [3]


async def test_fail_fails_the_stream_with_buffer_overflow():
    async with ActorTestKit() as kit:
        ref, q = run(kit, 1, OverflowStrategy.fail)
        ref.tell(1)
        ref.tell(2)
        with pytest.raises(BufferOverflowError, match="max capacity was: 1"):
            await q.pull()


async def test_fail_logs_the_overflow_at_error(caplog: pytest.LogCaptureFixture):
    async with ActorTestKit() as kit:
        ref, q = run(kit, 1, OverflowStrategy.fail)
        with caplog.at_level("ERROR", logger="ohra.stream.actor_source"):
            ref.tell(1)
            ref.tell(2)
            with pytest.raises(BufferOverflowError):
                await q.pull()
        assert any(
            r.levelname == "ERROR"
            and "Failing because buffer is full and overflowStrategy is: [Fail]" in r.getMessage()
            for r in caplog.records
        )


async def test_overflow_fails_downstream_at_once_without_a_pull():
    async with ActorTestKit() as kit:
        (ref, terminated), q = (
            source(1, OverflowStrategy.fail)
            .watch_termination(Keep.both)
            .to_mat(Sink.queue(), Keep.both)
            .run(kit.system)
        )
        ref.tell(1)
        ref.tell(2)  # nothing pulls: the queue's consumer is busy elsewhere
        with pytest.raises(BufferOverflowError):
            await asyncio.wait_for(terminated, 1)
        with pytest.raises(BufferOverflowError):
            await q.pull()


def test_backpressure_is_rejected():
    with pytest.raises(ValueError, match="Backpressure overflowStrategy not supported"):
        source(1, OverflowStrategy.backpressure)


def test_a_negative_buffer_size_is_rejected():
    with pytest.raises(ValueError, match="bufferSize must be greater than or equal to 0"):
        source(-1)


async def test_buffer_size_zero_drops_unless_downstream_pulls():
    async with ActorTestKit() as kit:
        ref, q = run(kit, 0)
        ref.tell(1)
        pending = asyncio.ensure_future(q.pull())
        await eventually(lambda: waiting(ref))
        ref.tell(2)
        assert await pending == 2
        ref.tell("complete")
        assert await q.pull() is None


async def test_elements_after_completion_are_dropped():
    async with ActorTestKit() as kit:
        ref, q = run(kit)
        ref.tell("a")
        ref.tell("complete")
        ref.tell("b")
        assert [m async for m in q] == ["a"]


async def test_tells_after_a_cancel_while_waiting_are_dead_letters(
    caplog: pytest.LogCaptureFixture,
):
    async with ActorTestKit() as kit:
        ref, q = run(kit)
        pending = asyncio.ensure_future(q.pull())
        await eventually(lambda: waiting(ref))
        q.cancel()
        assert await pending is None
        with caplog.at_level("DEBUG", logger="ohra.dead_letters"):
            ref.tell(1)
        assert "dead letter" in caplog.text


async def test_terminate_when_the_stream_is_cancelled():
    async with ActorTestKit() as kit:
        ref, q = run(kit, 0, OverflowStrategy.fail)
        probe = await watched(kit, ref)
        q.cancel()
        await probe.expect_message(ref)


async def test_not_fail_when_0_buffer_space_and_demand_is_signalled():
    async with ActorTestKit() as kit:
        ref, q = run(kit, 0, OverflowStrategy.drop_head)
        probe = await watched(kit, ref)
        pending = asyncio.ensure_future(q.pull())
        await eventually(lambda: waiting(ref))
        q.cancel()
        assert await pending is None
        await probe.expect_message(ref)


async def test_be_watchable():
    # StageActorRefSpec: the stage actor is Terminated when its stage completes
    async with ActorTestKit() as kit:
        ref, q = run(kit)
        probe = await watched(kit, ref)
        ref.tell(1)
        ref.tell("complete")
        assert [m async for m in q] == [1]
        await probe.expect_message(ref)
        await probe.expect_no_message(0.1)  # exactly one


async def test_terminated_when_the_stream_fails():
    async with ActorTestKit() as kit:
        ref, q = run(kit)
        probe = await watched(kit, ref)
        ref.tell("fail")
        with pytest.raises(RuntimeError, match="boom!"):
            await q.pull()
        await probe.expect_message(ref)


async def test_reply_terminated_when_terminated_stage_is_watched():
    async with ActorTestKit() as kit:
        ref, q = run(kit)
        ref.tell("complete")
        assert [m async for m in q] == []
        probe: TestProbe[object] = kit.create_test_probe()
        await probe.expect_terminated(ref)


async def test_the_ref_is_a_function_ref_of_the_stream_supervisor():
    async with ActorTestKit() as kit:
        ref, _ = run(kit)
        assert "/system/Materializers/StreamSupervisor/$$" in ref.path
        assert ref.path.endswith("-actorRefSource")  # Pekko's stage name


async def test_queue_cancel_cancels_actor_source(caplog: pytest.LogCaptureFixture):
    async with ActorTestKit() as kit:
        ref, q = run(kit)
        ref.tell(1)  # buffered, then discarded by the cancel
        q.cancel()
        assert await q.pull() is None
        with caplog.at_level("DEBUG", logger="ohra.dead_letters"):
            ref.tell(3)
        assert "dead letter" in caplog.text


async def test_cancelled_before_the_first_pull_detaches_the_source(
    caplog: pytest.LogCaptureFixture,
):
    async with ActorTestKit() as kit:
        ref, done = source().watch_termination(Keep.both).to(Sink.cancelled()).run(kit.system)
        await done
        with caplog.at_level("DEBUG", logger="ohra.dead_letters"):
            ref.tell(1)
        assert "dead letter" in caplog.text


async def test_terminate_detaches_the_source(caplog: pytest.LogCaptureFixture):
    async with ActorTestKit() as kit:
        ref, _ = run(kit)
        kit.system.terminate()
        await kit.system.when_terminated()
        with caplog.at_level("DEBUG", logger="ohra.dead_letters"):
            ref.tell(1)
        assert "dead letter" in caplog.text


async def test_each_run_materializes_a_new_ref():
    async with ActorTestKit() as kit:
        blueprint = source().to_mat(Sink.queue(), Keep.both)
        ref1, q1 = blueprint.run(kit.system)
        ref2, q2 = blueprint.run(kit.system)
        assert ref1 != ref2
        assert ref1.path != ref2.path
        ref1.tell("one")
        ref2.tell("two")
        ref1.tell("complete")
        ref2.tell("complete")
        assert [m async for m in q1] == ["one"]
        assert [m async for m in q2] == ["two"]


async def test_elements_stay_buffered_between_pulls():
    async with ActorTestKit() as kit:
        ref, q = run(kit)
        for m in (1, 2, "complete"):
            ref.tell(m)
        assert await q.pull() == 1
        assert [m async for m in q] == [2]


async def test_a_second_concurrent_pull_is_refused():
    async with ActorTestKit() as kit:
        ref, q = run(kit)
        first = asyncio.ensure_future(q.pull())
        await eventually(lambda: waiting(ref))
        with pytest.raises(RuntimeError, match="concurrent pulls"):
            await q.pull()
        ref.tell(1)
        assert await first == 1
        q.cancel()


async def test_a_matcher_that_raises_fails_the_source_not_the_sender():
    async with ActorTestKit() as kit:
        ref, q = (
            ActorSource.actor_ref(
                completion_matcher=lambda m: m == 1 // 0,
                failure_matcher=lambda _: None,
                buffer_size=10,
                overflow_strategy=OverflowStrategy.fail,
            )
            .to_mat(Sink.queue(), Keep.both)
            .run(kit.system)
        )
        ref.tell(1)
        with pytest.raises(ZeroDivisionError):
            await q.pull()


async def test_a_failed_source_raises_its_failure_on_every_later_pull():
    # rule 1.7, no signal after a terminal one: a pull after the failure does not complete.
    # No stage pulls after a failure, so this reaches the source's iterator directly.
    from ohra.stream.dsl import _Ctx  # pyright: ignore[reportPrivateUsage]

    async with ActorTestKit() as kit:
        source: Source[object, ActorRef[object]] = ActorSource.actor_ref(
            completion_matcher=lambda _: False,
            failure_matcher=lambda m: m if isinstance(m, ValueError) else None,
            buffer_size=4,
            overflow_strategy=OverflowStrategy.fail,
        )
        it, ref = source._build(_Ctx(kit.system))  # pyright: ignore[reportPrivateUsage]
        ref.tell(ValueError("boom"))
        for _ in range(2):
            with pytest.raises(ValueError, match="boom"):
                await anext(it)
        await it.aclose()  # pyright: ignore[reportAttributeAccessIssue]


async def test_a_completion_on_an_empty_buffer_terminates_without_a_pull():
    # Pekko's ActorRefSource completes the stage at once when the buffer is empty
    async with ActorTestKit() as kit:
        ref, _ = run(kit)
        probe = await watched(kit, ref)
        ref.tell("complete")
        await probe.expect_message(ref)


async def test_the_last_buffered_element_taken_after_a_completion_terminates_the_stage():
    async with ActorTestKit() as kit:
        ref, q = run(kit)
        probe = await watched(kit, ref)
        ref.tell(1)
        ref.tell("complete")
        assert await q.pull() == 1  # and no pull after it
        await probe.expect_message(ref)


async def test_tells_after_the_end_are_published_as_dead_letters():
    # Pekko's FunctionRef.stop swaps the handler for dead letters, freeing the stream's graph
    async with ActorTestKit() as kit:
        ref, q = run(kit)
        dead = kit.create_dead_letter_probe()
        q.cancel()
        assert await q.pull() is None  # the cancel has reached the source
        ref.tell("late")
        letter = await dead.receive_message()
        assert letter.message == "late" and letter.recipient == ref


async def test_building_a_source_after_shutdown_fails_as_the_materializer_does():
    from ohra.stream.dsl import _Ctx  # pyright: ignore[reportPrivateUsage]

    async with ActorTestKit() as kit:
        kit.system.terminate()
        await kit.system.when_terminated()
        with pytest.raises(RuntimeError, match="stream materializer has been shut down"):
            source()._build(_Ctx(kit.system))  # pyright: ignore[reportPrivateUsage]


async def test_terminated_when_the_buffer_overflows_under_fail():
    async with ActorTestKit() as kit:
        ref, _ = run(kit, 1, OverflowStrategy.fail)
        probe = await watched(kit, ref)
        ref.tell(1)
        ref.tell(2)
        await probe.expect_message(ref)


async def test_terminated_when_a_matcher_raises():
    async with ActorTestKit() as kit:
        ref, _ = (
            ActorSource.actor_ref(
                completion_matcher=lambda _: 1 / 0 == 0,
                failure_matcher=lambda _: None,
                buffer_size=4,
                overflow_strategy=OverflowStrategy.fail,
            )
            .to_mat(Sink.queue(), Keep.both)
            .run(kit.system)
        )
        probe = await watched(kit, ref)
        ref.tell(1)
        await probe.expect_message(ref)


async def test_terminated_when_the_streams_system_terminates():
    async with ActorTestKit() as streams, ActorTestKit() as watchers:
        ref, _ = run(streams)
        probe = await watched(watchers, ref)
        streams.system.terminate()
        await probe.expect_message(ref)


async def test_a_watch_sent_with_the_cancel_is_answered():
    async with ActorTestKit() as kit:
        ref, q = run(kit)
        probe: TestProbe[object] = kit.create_test_probe()
        kit.spawn(watcher(probe.ref)).tell(WatchIt(ref))
        q.cancel()
        await probe.expect_message("watching")
        await probe.expect_message(ref)


REMOTE_WATCH = replace(
    FAST_REMOTE,
    system_message_resend_interval=0.05,
    use_unsafe_remote_features_outside_cluster=True,
)


def supervisor_of(system: ActorSystem[Any]) -> Any:
    root = system._system_root  # pyright: ignore[reportPrivateUsage]
    return root.children["Materializers"].children["StreamSupervisor"]


async def test_a_watcher_on_another_node_gets_terminated():
    async with (
        ActorSystem(
            Behaviors.ignore, "a", address=("127.0.0.1", free_port()), remote=REMOTE_WATCH
        ) as a,
        ActorSystem(
            Behaviors.ignore, "b", address=("127.0.0.1", free_port()), remote=REMOTE_WATCH
        ) as b,
    ):
        ref, q = source().to_mat(Sink.queue(), Keep.both).run(b)
        assert isinstance(ref, FunctionRef)
        remote = a.resolve(with_uid(ref.path, ref.uid))
        got: list[object] = []
        a._root.spawn_child(watcher(collector(got, a)), None, None).ref.tell(WatchIt(remote))  # pyright: ignore[reportPrivateUsage]
        await eventually(lambda: got == ["watching"])
        await eventually(lambda: bool(supervisor_of(b).watched_by))  # the Watch arrived
        q.cancel()
        await eventually(lambda: got == ["watching", remote], timeout=3)


async def test_a_watch_from_another_node_after_the_end_is_answered():
    async with (
        ActorSystem(
            Behaviors.ignore, "a", address=("127.0.0.1", free_port()), remote=REMOTE_WATCH
        ) as a,
        ActorSystem(
            Behaviors.ignore, "b", address=("127.0.0.1", free_port()), remote=REMOTE_WATCH
        ) as b,
    ):
        ref, q = source().to_mat(Sink.queue(), Keep.both).run(b)
        assert isinstance(ref, FunctionRef)
        q.cancel()
        assert await q.pull() is None
        await eventually(lambda: not supervisor_of(b).function_refs)  # removed
        remote = a.resolve(with_uid(ref.path, ref.uid))
        got: list[object] = []
        a._root.spawn_child(watcher(collector(got, a)), None, None).ref.tell(WatchIt(remote))  # pyright: ignore[reportPrivateUsage]
        await eventually(lambda: got == ["watching", remote], timeout=3)


def collector(got: list[object], system: ActorSystem[Any]) -> ActorRef[object]:
    def append(msg: object) -> Behavior[object]:
        got.append(msg)
        return Behaviors.same

    return system._root.spawn_child(Behaviors.receive_message(append), None, None).ref  # pyright: ignore[reportPrivateUsage]


async def test_an_event_stream_subscription_ends_with_the_stream():
    async with ActorTestKit() as kit:
        ref, q = run(kit)
        live: TestProbe[object] = kit.create_test_probe()
        kit.system.event_stream.tell(EventStream.Subscribe(str, ref))
        kit.system.event_stream.tell(EventStream.Subscribe(str, live.ref))
        kit.system.event_stream.tell(EventStream.Publish("before"))
        await live.expect_message("before")  # the stream subscribed, and watched, the ref
        probe = await watched(kit, ref)
        dead = kit.create_dead_letter_probe()
        q.cancel()
        await probe.expect_message(ref)
        kit.system.event_stream.tell(EventStream.Publish("after"))
        await live.expect_message("after")
        kit.system.dead_letter("marker", live.ref)
        assert (await dead.receive_message()).message == "marker"  # not "after" to the ref


async def test_a_receptionist_registration_ends_with_the_stream():
    async with ActorTestKit() as kit:
        key = ServiceKey[object]("sources")
        ref, q = run(kit)
        registered: TestProbe[Registered[object]] = kit.create_test_probe()
        receptionist = kit.system.receptionist
        assert receptionist is not None
        receptionist.ref.tell(Register(key, ref, registered.ref))
        await registered.receive_message()
        probe = await watched(kit, ref)
        q.cancel()
        await probe.expect_message(ref)
        listing: TestProbe[Listing[object]] = kit.create_test_probe()
        receptionist.ref.tell(Find(key, listing.ref))
        assert (await listing.receive_message()).service_instances == frozenset()


async def test_an_actor_sink_to_a_source_ref_completes_when_that_stream_ends():
    async with ActorTestKit() as kit:
        ref, q = run(kit)
        done = (
            Source.tick(60, 60, 0)  # emits nothing before the target's stream ends
            .watch_termination(Keep.right)
            .to(ActorSink.actor_ref(ref, "complete", lambda _: "fail"))
            .run(kit.system)
        )
        q.cancel()
        await asyncio.wait_for(done, timeout=3)


async def test_a_ref_never_run_is_a_dead_letter_once_its_system_terminates(
    caplog: pytest.LogCaptureFixture,
):
    # Pekko's stopFunctionRefs: a stopping actor stops each function ref it still has
    from ohra.stream.dsl import _Ctx  # pyright: ignore[reportPrivateUsage]

    async with ActorTestKit() as kit:
        _, ref = source()._build(_Ctx(kit.system))  # pyright: ignore[reportPrivateUsage]
        kit.system.terminate()
        await kit.system.when_terminated()
        with caplog.at_level("DEBUG", logger="ohra.dead_letters"):
            ref.tell("late")
        assert "dead letter to" in caplog.text


async def test_be_un_watchable():
    # StageActorRefSpec "be un-watchable"
    async with ActorTestKit() as kit:
        ref, q = run(kit)
        probe: TestProbe[object] = kit.create_test_probe()
        w = kit.spawn(watcher(probe.ref))
        w.tell(WatchIt(ref))
        w.tell(UnwatchIt(ref))
        await probe.expect_message("watching")
        await probe.expect_message("unwatched")
        ref.tell("complete")
        assert [m async for m in q] == []
        await probe.expect_no_message(0.1)


@pytest.mark.parametrize("end", ["complete", "fail"])
async def test_a_tell_in_the_same_step_as_the_end_is_a_dead_letter(end: str):
    async with ActorTestKit() as kit:
        ref, _ = run(kit)
        dead = kit.create_dead_letter_probe()
        ref.tell(end)
        ref.tell("late")
        letter = await dead.receive_message()
        assert letter.message == "late" and letter.recipient == ref


async def test_watch_ref_of_a_stage_actor_whose_system_stopped_fires_on_the_next_step():
    from ohra.stream.ops import watch_ref

    async with ActorTestKit() as kit:
        ref, _ = run(kit)
    fired = asyncio.Event()
    watch_ref(ref, fired.set)
    await asyncio.wait_for(fired.wait(), timeout=1)
