"""Children, stop, DeathWatch."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, cast

import pytest

from ohra import (
    ActorContext,
    ActorRef,
    ActorSystem,
    Behavior,
    Behaviors,
    ChildFailed,
    DeadLetter,
    EventStream,
    MailboxOverflowError,
    MailboxSelector,
    PostStop,
    Signal,
    SpawnProtocol,
    StashBuffer,
    SupervisorStrategy,
    Terminated,
)
from ohra.testkit import ActorTestKit, TestProbe

from .util import eventually


def recorder(name: str, events: list[str], children: tuple[str, ...] = ()) -> Behavior[str]:
    @Behaviors.setup
    def setup(ctx: ActorContext[str]) -> Behavior[str]:
        for c in children:
            ctx.spawn(recorder(f"{name}/{c}", events), c)

        def on_signal(_ctx: ActorContext[str], sig: Signal) -> Behavior[str]:
            if sig is PostStop:
                events.append(f"stopped {name}")
            return Behaviors.same

        return Behaviors.receive(lambda _c, m: Behaviors.same).receive_signal(on_signal)

    return setup


async def test_stopping_parent_stops_descendants_first():
    events: list[str] = []

    @Behaviors.setup
    def guardian(ctx: ActorContext[str]) -> Behavior[str]:
        ctx.spawn(recorder("a", events, ("x", "y")), "a")
        return Behaviors.ignore

    system = ActorSystem(guardian, "t")
    system.terminate()
    await system.when_terminated()
    assert events[-1] == "stopped a"
    assert set(events[:-1]) == {"stopped a/x", "stopped a/y"}


@dataclass(frozen=True)
class Spawn:
    pass


@dataclass(frozen=True)
class StopChild:
    pass


@dataclass(frozen=True)
class Events:
    reply_to: ActorRef[list[str]]


type ParentCmd = Spawn | StopChild | Events


async def test_watch_delivers_terminated_and_ctx_stop_drops_pending():
    events: list[str] = []

    @Behaviors.setup
    def parent(ctx: ActorContext[ParentCmd]) -> Behavior[ParentCmd]:
        child: list[ActorRef[str]] = []

        @Behaviors.receive_message
        def on_message(msg: ParentCmd) -> Behavior[ParentCmd]:
            match msg:
                case Spawn():
                    c = ctx.spawn(
                        Behaviors.receive_message(lambda m: events.append(m) or Behaviors.same),
                        "child",
                    )
                    ctx.watch(c)
                    child.append(c)
                case StopChild():
                    ctx.stop(child[0])
                    child[0].tell("never delivered")
                case Events(reply_to):
                    reply_to.tell(list(events))
            return Behaviors.same

        def on_signal(_ctx: ActorContext[ParentCmd], sig: Signal) -> Behavior[ParentCmd]:
            if isinstance(sig, Terminated):
                events.append(f"terminated {sig.ref.path.rsplit('/', 1)[-1]}")
            return Behaviors.same

        return on_message.receive_signal(on_signal)

    async with ActorSystem(parent, "t") as system:
        system.tell(Spawn())
        system.tell(StopChild())
        await eventually(lambda: "terminated child" in events)
        assert await system.ask(Events, timeout=1) == ["terminated child"]


async def test_child_failure_gives_child_failed_and_unhandled_terminated_is_a_death_pact():
    seen: list[Signal] = []

    @Behaviors.receive_message
    def boom(_m: str) -> Behavior[str]:
        raise ValueError("boom")

    @Behaviors.setup
    def handles_it(ctx: ActorContext[str]) -> Behavior[str]:
        c = ctx.spawn(boom, "c")
        ctx.watch(c)
        c.tell("go")

        def on_signal(_ctx: ActorContext[str], sig: Signal) -> Behavior[str]:
            seen.append(sig)
            return Behaviors.same

        return Behaviors.receive(lambda _c, _m: Behaviors.same).receive_signal(on_signal)

    async with ActorSystem(handles_it, "t"):
        await eventually(lambda: any(isinstance(s, ChildFailed) for s in seen))
    failed = [s for s in seen if isinstance(s, ChildFailed)]
    assert isinstance(failed[0].cause, ValueError)

    @Behaviors.setup
    def ignores_it(ctx: ActorContext[str]) -> Behavior[str]:
        c = ctx.spawn(boom, "c")
        ctx.watch(c)
        c.tell("go")
        return Behaviors.ignore  # no signal handler -> DeathPactError -> guardian stops

    system = ActorSystem(ignores_it, "t2")
    await asyncio.wait_for(system.when_terminated(), 1)


async def test_watch_with_and_watching_an_already_dead_actor():
    got: list[str] = []

    @Behaviors.setup
    def guardian(ctx: ActorContext[str]) -> Behavior[str]:
        c = ctx.spawn(Behaviors.stopped(), "dies-immediately")

        @Behaviors.receive_message
        def on_message(m: str) -> Behavior[str]:
            got.append(m)
            if m == "first-gone":
                ctx.watch_with(c, "watched-dead")  # already terminated: still notified
            return Behaviors.same

        ctx.watch_with(c, "first-gone")
        return on_message

    async with ActorSystem(guardian, "t"):
        await eventually(lambda: len(got) == 2)
    assert got == ["first-gone", "watched-dead"]


async def test_spawn_protocol_spawns_on_request_with_unique_names():
    events: list[str] = []
    async with ActorSystem(SpawnProtocol.apply(), "t") as system:
        a = await system.ask(
            lambda r: SpawnProtocol.Spawn(recorder("a", events), "worker", r), timeout=1
        )
        b = await system.ask(
            lambda r: SpawnProtocol.Spawn(recorder("b", events), "worker", r), timeout=1
        )
        c = await system.ask(
            lambda r: SpawnProtocol.Spawn(recorder("c", events), "", r), timeout=1
        )
        assert [r.path for r in (a, b, c)] == [
            "ohra://t/user/worker",
            "ohra://t/user/worker-1",
            "ohra://t/user/$0",
        ]
    assert sorted(events) == ["stopped a", "stopped b", "stopped c"]


async def test_stopping_an_already_stopped_child_does_nothing():
    """Pekko's ActorContextSpec, "not have problems stopping already stopped child"."""
    async with ActorTestKit() as testkit:
        acks: TestProbe[str] = testkit.create_test_probe()

        @Behaviors.setup
        def parent(ctx: ActorContext[str]) -> Behavior[str]:
            child = ctx.spawn(Behaviors.ignore, "child")
            ctx.watch(child)

            @Behaviors.receive_message
            def on_message(_msg: str) -> Behavior[str]:
                ctx.stop(child)
                acks.ref.tell("stopped")
                return Behaviors.same

            def on_signal(_ctx: ActorContext[str], sig: Signal) -> Behavior[str]:
                if isinstance(sig, Terminated):
                    acks.ref.tell("terminated")
                return Behaviors.same

            return on_message.receive_signal(on_signal)

        ref = testkit.spawn(parent)
        ref.tell("stop")
        await acks.expect_message("stopped")
        await acks.expect_message("terminated")
        ref.tell("stop again")
        await acks.expect_message("stopped")


async def test_stopping_an_actor_that_is_not_a_child_raises():
    async with ActorTestKit() as testkit:
        outcomes: TestProbe[str] = testkit.create_test_probe()
        stranger = testkit.spawn(Behaviors.ignore)

        @Behaviors.receive
        def on_message(ctx: ActorContext[ActorRef[Any]], ref: ActorRef[Any]) -> Behavior[Any]:
            try:
                ctx.stop(ref)
            except ValueError:
                outcomes.ref.tell("ValueError")
            return Behaviors.same

        ref: ActorRef[ActorRef[Any]] = testkit.spawn(on_message)
        ref.tell(stranger)
        await outcomes.expect_message("ValueError")
        ref.tell(ref)
        await outcomes.expect_message("ValueError")


async def test_watch_with_the_same_message_twice_is_one_watch():
    """Pekko's WatchSpec, "allow idempotent invocations of watchWith with matching msgs"."""
    async with ActorTestKit() as testkit:
        got: TestProbe[str] = testkit.create_test_probe()

        @Behaviors.setup
        def watcher(ctx: ActorContext[str]) -> Behavior[str]:
            child = ctx.spawn(Behaviors.ignore, "child")
            ctx.watch_with(child, "gone")
            ctx.watch_with(child, "gone")
            ctx.stop(child)

            @Behaviors.receive_message
            def on_message(msg: str) -> Behavior[str]:
                got.ref.tell(msg)
                return Behaviors.same

            return on_message

        testkit.spawn(watcher)
        await got.expect_message("gone")
        await got.expect_no_message(0.05)


@pytest.mark.parametrize(
    ("first", "second"),
    [("gone", "other"), (None, "gone"), ("gone", None)],
    ids=["watch_with-then-watch_with", "watch-then-watch_with", "watch_with-then-watch"],
)
async def test_watching_again_with_another_message_fails_the_watcher(
    first: str | None, second: str | None
):
    """Pekko's WatchSpec, "fail when watchWitch is used after watchWith with different
    termination message", and the two cases with a plain watch: unwatch first to change it."""

    def watch(ctx: ActorContext[str], ref: ActorRef[Any], msg: str | None) -> None:
        if msg is None:
            ctx.watch(ref)
        else:
            ctx.watch_with(ref, msg)

    async with ActorTestKit() as testkit:
        target = testkit.spawn(Behaviors.ignore)

        @Behaviors.receive
        def on_message(ctx: ActorContext[str], _msg: str) -> Behavior[str]:
            watch(ctx, target, first)
            watch(ctx, target, second)
            return Behaviors.same

        ref = testkit.spawn(on_message)
        probe: TestProbe[str] = testkit.create_test_probe()
        ref.tell("watch twice")
        await probe.expect_terminated(ref)


async def test_unwatch_then_watch_with_another_message():
    """Pekko's WatchSpec, "allow watch message definition after watch using unwatch"."""
    async with ActorTestKit() as testkit:
        got: TestProbe[str] = testkit.create_test_probe()

        @Behaviors.setup
        def watcher(ctx: ActorContext[str]) -> Behavior[str]:
            child = ctx.spawn(Behaviors.ignore, "child")
            ctx.watch_with(child, "first")
            ctx.unwatch(child)
            ctx.watch_with(child, "second")
            ctx.stop(child)

            @Behaviors.receive_message
            def on_message(msg: str) -> Behavior[str]:
                got.ref.tell(msg)
                return Behaviors.same

            return on_message

        testkit.spawn(watcher)
        await got.expect_message("second")


# --- a watched actor's Terminated is queued behind the messages already in the mailbox, as
# Pekko's DeathWatch.watchedActorTerminated does with self.tell(Terminated(...))


@dataclass(frozen=True)
class Hold:
    """Holds the watcher in its handler until ``released`` is set, so messages pile up."""

    released: asyncio.Event


@dataclass(frozen=True)
class Gone:
    ref: ActorRef[Any]


@dataclass(frozen=True)
class Ping:
    reply_to: ActorRef[str]


@dataclass(frozen=True)
class UnwatchIt:
    pass


@dataclass(frozen=True)
class StopIt:
    pass


type WatcherCmd = Hold | Gone | Ping | UnwatchIt | StopIt | str


def holding_watcher(
    x: ActorRef[Any],
    report: ActorRef[object],
    *,
    watch_with: bool = False,
    handles_terminated: bool = True,
) -> Behavior[WatcherCmd]:
    """Watches ``x`` and reports what it gets to ``report``: messages as they are, and
    ``"terminated"`` for a ``Terminated`` signal."""

    @Behaviors.setup
    def setup(ctx: ActorContext[WatcherCmd]) -> Behavior[WatcherCmd]:
        if watch_with:
            ctx.watch_with(x, Gone(x))
        else:
            ctx.watch(x)

        async def on_message(
            ctx: ActorContext[WatcherCmd], msg: WatcherCmd
        ) -> Behavior[WatcherCmd]:
            match msg:
                case Hold(released):
                    report.tell("held")
                    await released.wait()
                case Ping(reply_to):
                    reply_to.tell("pong")
                case UnwatchIt():
                    ctx.unwatch(x)
                case StopIt():
                    return Behaviors.stopped()
                case _:
                    report.tell(msg)
            return Behaviors.same

        def on_signal(_ctx: ActorContext[WatcherCmd], sig: Signal) -> Behavior[WatcherCmd]:
            if isinstance(sig, Terminated):
                report.tell("terminated")
                return Behaviors.same
            return Behaviors.unhandled

        receive = Behaviors.receive(on_message)
        return receive.receive_signal(on_signal) if handles_terminated else receive

    return setup


async def hold(watcher: ActorRef[WatcherCmd], probe: TestProbe[object]) -> asyncio.Event:
    """Holds ``watcher`` in its handler; set the event to release it."""
    released = asyncio.Event()
    watcher.tell(Hold(released))
    await probe.expect_message("held")
    return released


async def test_terminated_comes_after_the_messages_already_queued():
    async with ActorTestKit() as testkit:
        probe: TestProbe[object] = testkit.create_test_probe()
        x = testkit.spawn(Behaviors.ignore)
        watcher = testkit.spawn(holding_watcher(x, probe.ref))
        released = await hold(watcher, probe)
        watcher.tell("m1")
        watcher.tell("m2")
        await testkit.stop(x)  # its watchers have been sent the death notice
        released.set()
        assert await probe.receive_messages(3) == ["m1", "m2", "terminated"]


async def test_a_watch_with_message_comes_after_the_messages_already_queued():
    async with ActorTestKit() as testkit:
        probe: TestProbe[object] = testkit.create_test_probe()
        x = testkit.spawn(Behaviors.ignore)
        watcher = testkit.spawn(holding_watcher(x, probe.ref, watch_with=True))
        released = await hold(watcher, probe)
        watcher.tell("m1")
        watcher.tell("m2")
        await testkit.stop(x)  # its watchers have been sent the death notice
        released.set()
        assert await probe.receive_messages(3) == ["m1", "m2", Gone(x)]


async def test_terminated_is_discarded_when_unwatched_between_the_notice_and_its_processing():
    """Pekko's DeathWatchSpec, "discard Terminated when unwatched between sysmsg and
    processing": the watcher does not handle Terminated, so delivering it would stop the
    watcher with a death pact."""
    async with ActorTestKit() as testkit:
        probe: TestProbe[object] = testkit.create_test_probe()
        pongs: TestProbe[str] = testkit.create_test_probe()
        x = testkit.spawn(Behaviors.ignore)
        watcher = testkit.spawn(holding_watcher(x, probe.ref, handles_terminated=False))
        released = await hold(watcher, probe)
        await testkit.stop(x)  # its watchers have been sent the death notice
        watcher.tell(UnwatchIt())
        released.set()
        watcher.tell(Ping(pongs.ref))
        await pongs.expect_message("pong")
        watcher.tell(Ping(pongs.ref))
        await pongs.expect_message("pong")


async def spawn_bounded(
    testkit: ActorTestKit, x: ActorRef[Any], probe: TestProbe[object], mailbox: MailboxSelector
) -> ActorRef[WatcherCmd]:
    """A ``holding_watcher`` of ``x`` with ``mailbox``, spawned as a child, as the test kit
    spawns with the default mailbox."""

    @Behaviors.setup
    def parent(ctx: ActorContext[str]) -> Behavior[str]:
        probe.ref.tell(ctx.spawn(holding_watcher(x, probe.ref), "watcher", mailbox))
        return Behaviors.ignore

    testkit.spawn(parent)
    return cast(ActorRef[WatcherCmd], await probe.receive_message())


async def test_terminated_is_delivered_through_a_full_bounded_mailbox():
    async with ActorTestKit() as testkit:
        probe: TestProbe[object] = testkit.create_test_probe()
        x = testkit.spawn(Behaviors.ignore)
        watcher = await spawn_bounded(testkit, x, probe, MailboxSelector.bounded(1))
        released = await hold(watcher, probe)
        watcher.tell("m1")  # the mailbox is full now
        await testkit.stop(x)  # its watchers have been sent the death notice
        released.set()
        assert await probe.receive_messages(2) == ["m1", "terminated"]


async def test_a_queued_terminated_is_never_evicted_by_drop_old():
    async with ActorTestKit() as testkit:
        dead: TestProbe[DeadLetter] = testkit.create_test_probe()
        testkit.system.event_stream.tell(EventStream.Subscribe(DeadLetter, dead.ref))
        probe: TestProbe[object] = testkit.create_test_probe()
        x = testkit.spawn(Behaviors.ignore)
        mailbox = MailboxSelector.bounded(1, overflow="drop_old")
        watcher = await spawn_bounded(testkit, x, probe, mailbox)
        first = await hold(watcher, probe)
        await testkit.stop(x)
        second = asyncio.Event()
        watcher.tell(Hold(second))
        first.set()  # the death is queued behind the second Hold
        await probe.expect_message("held")
        watcher.tell("a")
        watcher.tell("b")  # the mailbox is full: the oldest message goes, not the queued death
        second.set()
        assert await probe.receive_messages(2) == ["terminated", "b"]
        assert (await dead.receive_message()).message == "a"
        await dead.expect_no_message(0.1)


async def test_a_queued_terminated_never_fails_a_full_mailbox():
    async with ActorTestKit() as testkit:
        probe: TestProbe[object] = testkit.create_test_probe()
        x = testkit.spawn(Behaviors.ignore)
        mailbox = MailboxSelector.bounded(1, overflow="fail")
        watcher = await spawn_bounded(testkit, x, probe, mailbox)
        released = await hold(watcher, probe)
        watcher.tell("m1")  # the mailbox is full now
        with pytest.raises(MailboxOverflowError):
            watcher.tell("m2")
        await testkit.stop(x)
        released.set()
        assert await probe.receive_messages(2) == ["m1", "terminated"]


@dataclass(frozen=True)
class StartStashing:
    pass


type VerifierCmd = StartStashing | Gone


async def test_a_stashed_watch_with_message_is_unstashed():
    """Pekko's DeathWatchSpec, "stash watchWith termination message correctly": the watch_with
    message is what the watcher stashes, and unstashing delivers it."""
    async with ActorTestKit() as testkit:
        probe: TestProbe[object] = testkit.create_test_probe()
        x = testkit.spawn(Behaviors.ignore)

        @Behaviors.setup
        def verifier(ctx: ActorContext[VerifierCmd]) -> Behavior[VerifierCmd]:
            ctx.watch_with(x, Gone(x))

            def stashing(stash: StashBuffer[VerifierCmd]) -> Behavior[VerifierCmd]:
                @Behaviors.receive_message
                def on_message(msg: VerifierCmd) -> Behavior[VerifierCmd]:
                    stash.stash(msg)
                    return stash.unstash_all(reporting)  # after one message, as Pekko's

                return on_message

            @Behaviors.receive_message
            def reporting(msg: VerifierCmd) -> Behavior[VerifierCmd]:
                probe.ref.tell(msg)
                return Behaviors.same

            @Behaviors.receive_message
            def idle(msg: VerifierCmd) -> Behavior[VerifierCmd]:
                probe.ref.tell("stashing")
                return Behaviors.with_stash(1, stashing)

            return idle

        ref = testkit.spawn(verifier)
        ref.tell(StartStashing())
        await probe.expect_message("stashing")
        await testkit.stop(x)
        await probe.expect_message(Gone(x))


async def test_a_watcher_stopping_with_a_queued_terminated_dead_letters_nothing_for_it():
    async with ActorTestKit() as testkit:
        dead: TestProbe[DeadLetter] = testkit.create_test_probe()
        testkit.system.event_stream.tell(EventStream.Subscribe(DeadLetter, dead.ref))
        probe: TestProbe[object] = testkit.create_test_probe()
        x = testkit.spawn(Behaviors.ignore)
        watcher = testkit.spawn(holding_watcher(x, probe.ref))
        released = await hold(watcher, probe)
        await testkit.stop(x)  # its watchers have been sent the death notice
        watcher.tell(StopIt())
        released.set()
        await probe.expect_terminated(watcher)
        await dead.expect_no_message(0.1)


def restarting_parent(report: ActorRef[object]) -> Behavior[WatcherCmd]:
    """Spawns and watches a child that stops on any message, reports the child, and fails on
    ``"boom"``; restarted on failure."""

    @Behaviors.setup
    def setup(ctx: ActorContext[WatcherCmd]) -> Behavior[WatcherCmd]:
        child = ctx.spawn_anonymous(Behaviors.receive_message(lambda _m: Behaviors.stopped()))
        ctx.watch(child)
        report.tell(child)

        async def on_message(
            _ctx: ActorContext[WatcherCmd], msg: WatcherCmd
        ) -> Behavior[WatcherCmd]:
            match msg:
                case Hold(released):
                    report.tell("held")
                    await released.wait()
                case "boom":
                    raise ValueError("boom")
                case _:
                    pass
            return Behaviors.same

        def on_signal(_ctx: ActorContext[WatcherCmd], sig: Signal) -> Behavior[WatcherCmd]:
            if isinstance(sig, Terminated):
                report.tell(("terminated", sig.ref))
            return Behaviors.same

        return Behaviors.receive(on_message).receive_signal(on_signal)

    return Behaviors.supervise(setup).on_failure(SupervisorStrategy.restart())


async def test_a_queued_terminated_reaches_the_restarted_behavior():
    """A restart keeps what is queued: the death of a child of the failed incarnation, queued
    before the failure, is delivered to the new one, as in Pekko, whose typed restart leaves
    the classic Terminated in the mailbox and in terminatedQueued."""
    async with ActorTestKit() as testkit:
        probe: TestProbe[object] = testkit.create_test_probe()
        parent = testkit.spawn(restarting_parent(probe.ref))
        old_child = cast(ActorRef[str], await probe.receive_message())
        released = await hold(parent, probe)
        parent.tell("boom")
        old_child.tell("stop")
        await probe.expect_terminated(old_child)  # the parent has been sent the death notice
        released.set()
        new_child = await probe.receive_message()  # the restart's setup, before the death
        assert isinstance(new_child, ActorRef) and new_child != old_child
        await probe.expect_message(("terminated", old_child))


async def _rewatching_run(command: str) -> list[object]:
    """The watcher is held, ``x`` stops, then ``command`` is handled ahead of the queued death;
    returns what the watcher reports between the two fence messages."""
    async with ActorTestKit() as testkit:
        probe: TestProbe[object] = testkit.create_test_probe()
        x = testkit.spawn(Behaviors.ignore)

        @Behaviors.setup
        def setup(ctx: ActorContext[Any]) -> Behavior[Any]:
            ctx.watch_with(x, "first")

            async def on_message(ctx: ActorContext[Any], msg: Any) -> Behavior[Any]:
                match msg:
                    case Hold(released):
                        probe.ref.tell("held")
                        await released.wait()
                    case "rewatch":
                        ctx.watch_with(x, "second")
                    case "unwatch-rewatch":
                        ctx.unwatch(x)
                        ctx.watch_with(x, "third")
                    case _:
                        probe.ref.tell(msg)
                return Behaviors.same

            return Behaviors.receive(on_message)

        watcher = testkit.spawn(setup)
        released = await hold(watcher, probe)
        await testkit.stop(x)
        watcher.tell(command)
        watcher.tell("fence")  # the queued death lands behind it
        released.set()
        await probe.expect_message("fence")
        watcher.tell("fence2")  # behind every death the command could have queued
        return [await probe.receive_message() for _ in range(2)]


async def test_watching_a_dead_actor_again_keeps_the_first_queued_death():
    """Pekko's DeathWatch.terminatedQueuedFor: a death is recorded only if not already
    recorded, so a second watch_with before the first death is handled adds no delivery."""
    assert await _rewatching_run("rewatch") == ["first", "fence2"]


async def test_unwatch_then_watch_with_delivers_only_the_new_message():
    assert await _rewatching_run("unwatch-rewatch") == ["third", "fence2"]
