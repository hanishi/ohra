"""Timers and stash."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

from ohra import (
    ActorContext,
    ActorRef,
    ActorSystem,
    Behavior,
    Behaviors,
    PostStop,
    Signal,
    StashBuffer,
    StashOverflowError,
    SupervisorStrategy,
    TimerScheduler,
)
from ohra.testkit import ActorTestKit, ManualTime, TestProbe

from .util import eventually

# --- timers ----------------------------------------------------------------------


@dataclass(frozen=True)
class Tick:
    name: str


@dataclass(frozen=True)
class Start:
    name: str
    delay: float
    repeat: bool = False


@dataclass(frozen=True)
class Cancel:
    name: str


@dataclass(frozen=True)
class Busy:
    """Start a timer, let it fire into the mailbox while we are busy, then cancel it."""


@dataclass(frozen=True)
class Fail:
    pass


@dataclass(frozen=True)
class IsActive:
    name: str
    reply_to: ActorRef[bool]


type TimerCmd = Tick | Start | Cancel | Busy | Fail | IsActive


def ticker(ticks: list[str], setup_timers: tuple[str, ...] = ()) -> Behavior[TimerCmd]:
    @Behaviors.with_timers
    def with_timers(timers: TimerScheduler[TimerCmd]) -> Behavior[TimerCmd]:
        for name in setup_timers:
            timers.start_timer_with_fixed_delay(name, Tick(name), 0.005)

        @Behaviors.receive_message
        async def on_message(msg: TimerCmd) -> Behavior[TimerCmd]:
            match msg:
                case Tick(name):
                    ticks.append(name)
                case Start(name, delay, repeat):
                    if repeat:
                        timers.start_timer_with_fixed_delay(name, Tick(name), delay)
                    else:
                        timers.start_single_timer(name, Tick(name), delay)
                case Cancel(name):
                    timers.cancel(name)
                case Busy():
                    timers.start_single_timer("busy", Tick("busy"), 0)
                    await asyncio.sleep(0.02)  # the timer fires and Tick("busy") is queued
                    timers.cancel("busy")
                case Fail():
                    raise ValueError("boom")
                case IsActive(name, reply_to):
                    reply_to.tell(timers.is_timer_active(name))
            return Behaviors.same

        return on_message

    return with_timers


async def test_single_timer_fires_once():
    ticks: list[str] = []
    async with ActorSystem(ticker(ticks), "t") as system:
        system.tell(Start("a", 0.01))
        assert await system.ask(lambda r: IsActive("a", r), timeout=1) is True
        await eventually(lambda: ticks == ["a"])
        await asyncio.sleep(0.03)
        assert ticks == ["a"]
        assert await system.ask(lambda r: IsActive("a", r), timeout=1) is False


async def test_fixed_delay_timer_repeats_until_cancelled():
    ticks: list[str] = []
    async with ActorSystem(ticker(ticks), "t") as system:
        system.tell(Start("a", 0.005, repeat=True))
        await eventually(lambda: len(ticks) >= 3)
        system.tell(Cancel("a"))
        assert await system.ask(lambda r: IsActive("a", r), timeout=1) is False
        n = len(ticks)
        await asyncio.sleep(0.03)
        assert len(ticks) == n


async def test_restarting_a_key_cancels_the_previous_timer():
    ticks: list[str] = []
    async with ActorSystem(ticker(ticks), "t") as system:
        system.tell(Start("a", 0.01))
        system.tell(Start("a", 0.03))  # same key: the 10ms timer must not fire
        await asyncio.sleep(0.06)
        assert ticks == ["a"]


async def test_message_from_cancelled_timer_already_in_mailbox_is_dropped():
    ticks: list[str] = []
    async with ActorSystem(ticker(ticks), "t") as system:
        system.tell(Busy())
        system.tell(Start("after", 0))
        await eventually(lambda: ticks == ["after"])
        await asyncio.sleep(0.01)
        assert ticks == ["after"]


async def test_restart_cancels_timers_and_setup_recreates_its_own():
    ticks: list[str] = []
    b = Behaviors.supervise(ticker(ticks, setup_timers=("heartbeat",))).on_failure(
        SupervisorStrategy.restart()
    )
    async with ActorSystem(b, "t") as system:
        system.tell(Start("extra", 0.005, repeat=True))
        await eventually(lambda: "extra" in ticks and "heartbeat" in ticks)
        system.tell(Fail())
        assert await system.ask(lambda r: IsActive("extra", r), timeout=1) is False
        assert await system.ask(lambda r: IsActive("heartbeat", r), timeout=1) is True
        extra, hb = ticks.count("extra"), ticks.count("heartbeat")
        await eventually(lambda: ticks.count("heartbeat") > hb + 2)
        assert ticks.count("extra") == extra


async def test_timers_stop_with_the_actor():
    ticks: list[str] = []
    async with ActorSystem(ticker(ticks), "t") as system:
        system.tell(Start("a", 0.005, repeat=True))
        await eventually(lambda: len(ticks) >= 1)
    n = len(ticks)
    await asyncio.sleep(0.02)
    assert len(ticks) == n


async def test_timers_are_also_available_on_the_context():
    """ctx.timers is the same scheduler with_timers hands out, so a flat setup is enough."""
    ticks: list[str] = []

    @Behaviors.setup
    def flat(ctx: ActorContext[Tick]) -> Behavior[Tick]:
        ctx.timers.start_single_timer("k", Tick("from ctx"), 0.005)

        @Behaviors.receive_message
        def on_tick(msg: Tick) -> Behavior[Tick]:
            ticks.append(msg.name)
            return Behaviors.same

        return on_tick

    async with ActorSystem(flat, "t"):
        await eventually(lambda: ticks == ["from ctx"])


# --- stash --------------------------------------------------------------------------


@dataclass(frozen=True)
class Authed:
    pass


@dataclass(frozen=True)
class Add:
    n: int


@dataclass(frozen=True)
class Get:
    reply_to: ActorRef[list[int]]


type StashCmd = Authed | Add | Get


def gate(capacity: int, seen: list[int]) -> Behavior[StashCmd]:
    def with_stash(buffer: StashBuffer[StashCmd]) -> Behavior[StashCmd]:
        @Behaviors.receive_message
        def waiting(msg: StashCmd) -> Behavior[StashCmd]:
            match msg:
                case Authed():
                    return buffer.unstash_all(active)
                case _:
                    buffer.stash(msg)
                    return Behaviors.same

        @Behaviors.receive_message
        async def active(msg: StashCmd) -> Behavior[StashCmd]:
            match msg:
                case Add(n):
                    await asyncio.sleep(0)  # an await inside the replay must not reorder anything
                    seen.append(n)
                case Get(reply_to):
                    reply_to.tell(list(seen))
                case Authed():
                    pass
            return Behaviors.same

        return waiting

    return Behaviors.with_stash(capacity, with_stash)


async def test_stashed_messages_replay_in_order_before_new_ones():
    seen: list[int] = []
    async with ActorSystem(gate(1000, seen), "t") as system:
        for i in range(1000):
            system.tell(Add(i))
        system.tell(Authed())
        system.tell(Add(-1))  # arrives after Authed but must run after the replay
        assert await system.ask(Get, timeout=2) == [*range(1000), -1]


async def test_a_replayed_message_that_unstashes_again_delivers_each_message_once():
    """Pekko's unstash takes from the live buffer: a nested unstashAll drains what is left,
    and the outer replay then stops."""
    seen: list[int] = []

    def with_stash(buffer: StashBuffer[StashCmd]) -> Behavior[StashCmd]:
        @Behaviors.receive_message
        def waiting(msg: StashCmd) -> Behavior[StashCmd]:
            match msg:
                case Authed():
                    return buffer.unstash_all(active)
                case _:
                    buffer.stash(msg)
                    return Behaviors.same

        @Behaviors.receive_message
        def active(msg: StashCmd) -> Behavior[StashCmd]:
            match msg:
                case Add(n):
                    seen.append(n)
                case Get(reply_to):
                    reply_to.tell(list(seen))
                case Authed():
                    return buffer.unstash_all(Behaviors.same)  # empties the buffer mid-replay
            return Behaviors.same

        buffer.stash(Add(0))
        buffer.stash(Authed())
        return waiting

    async with ActorSystem(Behaviors.with_stash(10, with_stash), "t") as system:
        for i in range(1, 4):
            system.tell(Add(i))
        system.tell(Authed())
        system.tell(Add(4))
        assert await system.ask(Get, timeout=1) == [0, 1, 2, 3, 4]


async def test_stash_overflow_fails_the_actor():
    seen: list[int] = []
    system = ActorSystem(gate(2, seen), "t")
    for i in range(3):
        system.tell(Add(i))
    await asyncio.wait_for(system.when_terminated(), 1)
    assert seen == []


async def test_stash_buffer_size_and_is_full():
    buffer: StashBuffer[int] = StashBuffer(2)
    assert buffer.is_empty and not buffer.is_full
    buffer.stash(1)
    buffer.stash(2)
    assert buffer.size == 2 and buffer.is_full
    try:
        buffer.stash(3)
    except StashOverflowError:
        pass
    else:
        raise AssertionError("expected StashOverflowError")


async def test_unstash_inside_setup_is_allowed():
    """Pekko lets a factory return buffer.unstashAll(...) directly."""
    seen: list[int] = []

    def with_stash(buffer: StashBuffer[StashCmd]) -> Behavior[StashCmd]:
        buffer.stash(Add(7))

        @Behaviors.receive_message
        def on_message(msg: StashCmd) -> Behavior[StashCmd]:
            match msg:
                case Add(n):
                    seen.append(n)
                case Get(reply_to):
                    reply_to.tell(list(seen))
                case Authed():
                    pass
            return Behaviors.same

        return buffer.unstash_all(on_message)

    async with ActorSystem(Behaviors.with_stash(10, with_stash), "t") as system:
        assert await system.ask(Get, timeout=1) == [7]


async def test_a_timer_started_in_post_stop_never_fires():
    # the actor's timers are cancelled before PostStop: one started there would outlive it
    def on_signal(ctx: ActorContext[str], sig: Signal) -> Behavior[str]:
        if sig is PostStop:
            ctx.timers.start_timer_with_fixed_delay("tick", "tick", 1.0)
        return Behaviors.same

    async with ActorTestKit(manual_time=True) as testkit:
        manual_time = ManualTime(testkit.system)
        dead = testkit.create_dead_letter_probe()
        behavior = Behaviors.receive_message(lambda _m: Behaviors.same).receive_signal(on_signal)
        ref = testkit.spawn(behavior)
        await testkit.stop(ref)
        await manual_time.expect_no_message_for(3.0, dead)


# --- unstash(behavior, n, wrap) and clear ----------------------------------------------


@dataclass(frozen=True)
class Msg:
    s: str


@dataclass(frozen=True)
class Unstashed:
    cmd: Any


class Stash:
    pass


class UnstashSome:
    pass


@dataclass(frozen=True)
class GetProcessed:
    reply_to: ActorRef[list[str]]


@dataclass(frozen=True)
class GetStashSize:
    reply_to: ActorRef[int]


type FewCmd = Msg | Unstashed | Stash | UnstashSome | GetProcessed | GetStashSize


def unstash_a_few() -> Behavior[FewCmd]:
    """StashSpec's immutableStash: Unstash takes two at a time, wrapped in Unstashed."""

    def with_stash(ctx: ActorContext[FewCmd], buffer: StashBuffer[FewCmd]) -> Behavior[FewCmd]:
        def active(processed: tuple[str, ...]) -> Behavior[FewCmd]:
            @Behaviors.receive_message
            def on_message(cmd: FewCmd) -> Behavior[FewCmd]:
                match cmd:
                    case Msg(s):
                        return active((*processed, s))
                    case GetProcessed(reply_to):
                        reply_to.tell(list(processed))
                        return Behaviors.same
                    case Stash():
                        return stashing(processed)
                    case GetStashSize(reply_to):
                        reply_to.tell(0)
                        return Behaviors.same
                    case _:
                        return Behaviors.unhandled

            return on_message

        def stashing(processed: tuple[str, ...]) -> Behavior[FewCmd]:
            @Behaviors.receive_message
            def on_message(cmd: FewCmd) -> Behavior[FewCmd]:
                match cmd:
                    case Msg() | GetProcessed():
                        buffer.stash(cmd)
                        return Behaviors.same
                    case GetStashSize(reply_to):
                        reply_to.tell(buffer.size)
                        return Behaviors.same
                    case UnstashSome():
                        return unstash_next(processed)
                    case _:
                        return Behaviors.unhandled

            return on_message

        def unstash_next(processed: tuple[str, ...]) -> Behavior[FewCmd]:
            if buffer.is_empty:
                return active(processed)
            ctx.self.tell(UnstashSome())  # continue unstashing until the buffer is empty
            return buffer.unstash(unstashing(processed), 2, Unstashed)

        def unstashing(processed: tuple[str, ...]) -> Behavior[FewCmd]:
            @Behaviors.receive_message
            def on_message(cmd: FewCmd) -> Behavior[FewCmd]:
                match cmd:
                    case Unstashed(Msg(s)):
                        return unstashing((*processed, s))
                    case Unstashed(GetProcessed(reply_to)):
                        reply_to.tell(list(processed))
                        return Behaviors.same
                    case Msg() | GetProcessed():
                        buffer.stash(cmd)
                        return Behaviors.same
                    case UnstashSome():
                        return unstash_next(processed)
                    case _:
                        return Behaviors.unhandled

            return on_message

        return active(())

    return Behaviors.setup(lambda ctx: Behaviors.with_stash(10, lambda b: with_stash(ctx, b)))


async def test_unstash_a_few_at_a_time():
    """StashSpec "support unstash a few at a time"."""
    async with ActorSystem(unstash_a_few(), "t") as system:
        system.tell(Msg("a"))
        system.tell(Msg("b"))
        system.tell(Msg("c"))
        system.tell(Stash())
        system.tell(Msg("d"))
        system.tell(Msg("e"))
        system.tell(Msg("f"))
        assert await system.ask(GetStashSize, timeout=1) == 3
        system.tell(UnstashSome())
        system.tell(Msg("g"))  # might arrive in the middle of the unstashing
        # a GetProcessed is stashed until all is unstashed
        assert await system.ask(GetProcessed, timeout=1) == ["a", "b", "c", "d", "e", "f", "g"]


async def test_unstash_one_with_behaviors_same_when_switching():
    """StashSpec "work with Behaviors.same when switching Behavior while unstashing one"."""

    def first(probe: ActorRef[str]) -> Behavior[str]:
        def with_stash(buffer: StashBuffer[str]) -> Behavior[str]:
            @Behaviors.receive_message
            def expecting_a(msg: str) -> Behavior[str]:
                if msg != "a":
                    probe.tell(f"unexpected [{msg}] when expecting [a]")
                    return Behaviors.stopped()
                probe.tell(msg)
                return buffer.unstash(expecting_b, 1, lambda m: m)

            @Behaviors.receive_message
            def expecting_b(msg: str) -> Behavior[str]:
                if msg not in ("b1", "b2"):
                    probe.tell(f"unexpected [{msg}] when expecting [b]")
                    return Behaviors.stopped()
                probe.tell(msg)
                return buffer.unstash(Behaviors.same, 1, lambda m: m)

            buffer.stash("a")
            buffer.stash("b1")
            buffer.stash("b2")
            return buffer.unstash(expecting_a, 1, lambda m: m)

        @Behaviors.receive_message
        def on_message(msg: str) -> Behavior[str]:
            if msg != "unstash":
                probe.tell(f"unexpected [{msg}] in first Behavior")
                return Behaviors.stopped()
            return Behaviors.with_stash(10, with_stash)

        return on_message

    async with ActorTestKit() as kit:
        probe: TestProbe[str] = kit.create_test_probe()
        kit.spawn(first(probe.ref)).tell("unstash")
        await probe.expect_message("a")
        await probe.expect_message("b1")
        await probe.expect_message("b2")
        await probe.expect_no_message(0.05)


def sink(probe: ActorRef[Any], buffer: StashBuffer[Any]) -> Behavior[Any]:
    """Tells each message to ``probe``, except "size", which tells the stash's size."""

    def on_message(msg: Any) -> Behavior[Any]:
        probe.tell(buffer.size if msg == "size" else msg)
        return Behaviors.same

    return Behaviors.receive_message(on_message)


async def test_unstash_wraps_each_message():
    async with ActorTestKit() as kit:
        probe: TestProbe[Any] = kit.create_test_probe()

        def setup(buffer: StashBuffer[int]) -> Behavior[int]:
            buffer.stash(1)
            buffer.stash(2)
            return buffer.unstash(sink(probe.ref, buffer), 2, lambda m: m * 10)

        kit.spawn(Behaviors.with_stash(5, setup))
        await probe.expect_message(10)
        await probe.expect_message(20)


async def test_unstash_replays_only_the_first_n_and_leaves_the_rest():
    async with ActorTestKit() as kit:
        probe: TestProbe[Any] = kit.create_test_probe()

        def setup(buffer: StashBuffer[str]) -> Behavior[str]:
            for m in "abc":
                buffer.stash(m)
            return buffer.unstash(sink(probe.ref, buffer), 2, lambda m: m)

        kit.spawn(Behaviors.with_stash(5, setup)).tell("size")
        await probe.expect_message("a")
        await probe.expect_message("b")
        await probe.expect_message(1)  # "c" is still stashed
        await probe.expect_no_message(0.05)


async def test_unstash_zero_processes_nothing_and_leaves_the_buffer():
    async with ActorTestKit() as kit:
        probe: TestProbe[Any] = kit.create_test_probe()

        def setup(buffer: StashBuffer[str]) -> Behavior[str]:
            buffer.stash("a")
            buffer.stash("b")
            return buffer.unstash(sink(probe.ref, buffer), 0, lambda m: m)

        kit.spawn(Behaviors.with_stash(5, setup)).tell("size")
        await probe.expect_message(2)
        await probe.expect_no_message(0.05)


async def test_unstash_more_than_stashed_processes_all():
    async with ActorTestKit() as kit:
        probe: TestProbe[Any] = kit.create_test_probe()

        def setup(buffer: StashBuffer[str]) -> Behavior[str]:
            buffer.stash("a")
            buffer.stash("b")
            return buffer.unstash(sink(probe.ref, buffer), 5, lambda m: m)

        kit.spawn(Behaviors.with_stash(5, setup)).tell("size")
        await probe.expect_message("a")
        await probe.expect_message("b")
        await probe.expect_message(0)


async def test_messages_stashed_while_unstashing_wait_for_the_next_unstash():
    async with ActorTestKit() as kit:
        probe: TestProbe[Any] = kit.create_test_probe()

        def setup(buffer: StashBuffer[str]) -> Behavior[str]:
            @Behaviors.receive_message
            def again(msg: str) -> Behavior[str]:
                if msg == "size":
                    probe.ref.tell(buffer.size)
                else:
                    probe.ref.tell(msg)
                    buffer.stash(msg)
                return Behaviors.same

            buffer.stash("a")
            buffer.stash("b")
            return buffer.unstash(again, 2, lambda m: m)

        kit.spawn(Behaviors.with_stash(5, setup)).tell("size")
        await probe.expect_message("a")
        await probe.expect_message("b")
        await probe.expect_message(2)  # each stashed again, none replayed twice
        await probe.expect_no_message(0.05)


async def test_a_stop_during_unstash_dead_letters_only_the_rest_of_the_window_wrapped():
    """Pekko's unstashRestToDeadLetters: what is left of the first n, passed through wrap;
    the messages beyond n stay stashed."""
    async with ActorTestKit() as kit:
        dead = kit.create_dead_letter_probe()
        probe: TestProbe[Any] = kit.create_test_probe()

        def setup(buffer: StashBuffer[str]) -> Behavior[str]:
            for m in "abc":
                buffer.stash(m)
            probe.ref.tell(buffer.size)
            return buffer.unstash(
                Behaviors.receive_message(lambda _m: Behaviors.stopped()), 2, str.upper
            )

        ref = kit.spawn(Behaviors.with_stash(5, setup))
        await probe.expect_message(3)
        letter = await dead.receive_message()
        assert letter.message == "B"  # "a" was the one that stopped it; "c" is beyond n
        await dead.expect_no_message(0.05)
        await probe.expect_terminated(ref)


async def test_a_long_chain_of_nested_unstash_replays_each_message_in_order():
    """Each replayed message unstashes the next, as the consumer controller's discards do: the
    chain runs iteratively, so its length is not bounded by the recursion limit."""
    n = 2000
    async with ActorTestKit() as kit:
        probe: TestProbe[int] = kit.create_test_probe()

        def setup(buffer: StashBuffer[int]) -> Behavior[int]:
            @Behaviors.receive_message
            def chain(msg: int) -> Behavior[int]:
                probe.ref.tell(msg)
                return buffer.unstash(Behaviors.same, 1, lambda m: m)

            for i in range(n):
                buffer.stash(i)
            return buffer.unstash(chain, 1, lambda m: m)

        kit.spawn(Behaviors.with_stash(n, setup))
        assert await probe.receive_messages(n) == list(range(n))


async def test_a_stop_in_a_nested_unstash_dead_letters_the_rest_of_each_window():
    """Pekko's unstashRestToDeadLetters, once per window in progress: the rest of the inner
    window through its wrap, then the rest of the outer one through its own; the messages
    beyond both stay stashed."""
    async with ActorTestKit() as kit:
        dead = kit.create_dead_letter_probe()
        probe: TestProbe[Any] = kit.create_test_probe()

        def setup(buffer: StashBuffer[str]) -> Behavior[str]:
            stop = Behaviors.receive_message(lambda _m: Behaviors.stopped())
            # "A" opens an inner window of 2, whose first message, "b!", stops the actor
            first = Behaviors.receive_message(
                lambda _m: buffer.unstash(stop, 2, lambda m: m + "!")
            )
            for m in "abcdef":
                buffer.stash(m)
            probe.ref.tell(buffer.size)
            return buffer.unstash(first, 3, str.upper)

        ref = kit.spawn(Behaviors.with_stash(10, setup))
        await probe.expect_message(6)
        letters = [(await dead.receive_message()).message for _ in range(3)]
        assert letters == ["c!", "D", "E"]  # "a" unstashed "b", which stopped it; "f" is beyond
        await dead.expect_no_message(0.05)
        await probe.expect_terminated(ref)


async def test_a_resumed_failure_in_a_nested_unstash_still_replays_the_rest_of_the_inner_window():
    """A deviation (appendix B): a message of an inner window fails under a supervisor handed
    to the outer unstash, which resumes, and ohra replays the rest of the inner window. Pekko's
    UnstashException abandons the inner window and the outer one goes on with its own count,
    here used up, so "a", "b" and "z" would all stay stashed."""
    async with ActorTestKit() as kit:
        probe: TestProbe[Any] = kit.create_test_probe()

        def setup(buffer: StashBuffer[str]) -> Behavior[str]:
            @Behaviors.receive_message
            def inner(msg: str) -> Behavior[str]:
                if msg == "boom":
                    raise RuntimeError("boom")
                probe.ref.tell(buffer.size if msg == "end" else msg)
                return Behaviors.same

            # "open" opens an inner window of 3, whose first message, "boom", fails
            first = Behaviors.receive_message(lambda _m: buffer.unstash(inner, 3, lambda m: m))
            for m in ("open", "boom", "a", "b", "z"):
                buffer.stash(m)
            supervised = Behaviors.supervise(first).on_failure(SupervisorStrategy.resume())
            return buffer.unstash(supervised, 1, lambda m: m)

        ref = kit.spawn(Behaviors.with_stash(10, setup))
        await probe.expect_message("a")
        await probe.expect_message("b")
        ref.tell("end")
        await probe.expect_message(1)  # "z", beyond both windows, is still stashed


async def test_foreach_visits_each_message_in_order_and_leaves_them_stashed():
    buffer: StashBuffer[int] = StashBuffer(5)
    for i in range(3):
        buffer.stash(i)
    seen: list[int] = []
    buffer.foreach(seen.append)
    assert seen == [0, 1, 2] and buffer.size == 3


async def test_clear_empties_the_buffer():
    buffer: StashBuffer[int] = StashBuffer(5)
    for i in range(3):
        buffer.stash(i)
    buffer.clear()
    assert buffer.size == 0 and buffer.is_empty
