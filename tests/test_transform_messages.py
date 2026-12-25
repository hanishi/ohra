"""Behaviors.transform_messages.

Ported from Apache Pekko's TransformMessagesSpec (actor-typed-tests). Narrowed:

- The partial function is a matcher that returns None for a message it does not match, and the
  ``ClassTag`` is ``message_class``.
- "not allow mixing different transformMessages in the same behavior stack": Pekko's
  ``ActorInitializationException`` is seen in the log with ``caplog``, in place of
  ``LoggingTestKit``, and its ``IllegalStateException`` is ``RuntimeError``.
- The timer tests run on ``ManualTime``.

The tests after the spec's are ohra's: messages that an inner behavior unstashes, or that a
persisted actor held during a write, go to it without being matched again, and the same
matcher returned recursively around a supervisor does not build up either.
"""

from __future__ import annotations

import asyncio
import logging
from typing import cast

import pytest

from ohra import (
    ActorRef,
    Behavior,
    Behaviors,
    InMemoryStore,
    StashBuffer,
    SupervisorStrategy,
    TimerScheduler,
)
from ohra.testkit import ActorTestKit, ManualTime, TestProbe

from .test_intercept import Add, adder
from .util import eventually


def int_to_string(probe: ActorRef[str]) -> Behavior[int]:
    @Behaviors.receive_message
    def on_message(message: str) -> Behavior[str]:
        probe.tell(message)
        return Behaviors.same

    def matcher(n: int) -> str | None:
        return str(n) if n != 13 else None

    return Behaviors.transform_messages(on_message, matcher)


async def test_transform_from_an_outer_type_to_an_inner_type():
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        ref = testkit.spawn(int_to_string(probe.ref))
        ref.tell(42)
        await probe.expect_message("42")


async def test_filter_messages():
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        ref = testkit.spawn(int_to_string(probe.ref))
        ref.tell(42)
        ref.tell(13)
        ref.tell(43)
        await probe.expect_message("42")
        await probe.expect_message("43")


async def test_a_message_the_matcher_does_not_match_is_published_as_unhandled():
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        unhandled = testkit.create_unhandled_message_probe()
        ref = testkit.spawn(int_to_string(probe.ref))
        ref.tell(13)
        assert (await unhandled.receive_message()).message == 13


async def test_not_build_up_when_the_same_transform_messages_is_used_many_times_initially():
    transform_count = 0

    # sadly the only "same" we can know is if it is the same matcher
    def transform_pf(s: str) -> str | None:
        nonlocal transform_count
        transform_count += 1
        return s

    def transform(behavior: Behavior[str]) -> Behavior[str]:
        return Behaviors.transform_messages(behavior, transform_pf)

    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()

        @Behaviors.receive_message
        def on_message(message: str) -> Behavior[str]:
            probe.ref.tell(message)
            return Behaviors.same

        ref = testkit.spawn(transform(transform(on_message)))
        ref.tell("42")
        await probe.expect_message("42")
        assert transform_count == 1


async def test_not_build_up_when_the_same_transform_messages_is_used_many_times_recursively():
    transform_count = 0

    def transform_pf(s: str) -> str | None:
        nonlocal transform_count
        transform_count += 1
        return s

    def transform(behavior: Behavior[str]) -> Behavior[str]:
        return Behaviors.transform_messages(behavior, transform_pf)

    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()

        def next_() -> Behavior[str]:
            @Behaviors.receive_message
            def on_message(message: str) -> Behavior[str]:
                probe.ref.tell(message)
                return next_()

            return transform(on_message)

        ref = testkit.spawn(next_())
        ref.tell("42")
        await probe.expect_message("42")
        assert transform_count == 1
        ref.tell("43")
        await probe.expect_message("43")
        assert transform_count == 2


async def test_not_allow_mixing_different_transform_messages_in_the_same_behavior_stack(
    caplog: pytest.LogCaptureFixture,
):
    def transform(behavior: Behavior[str]) -> Behavior[str]:
        def lower(s: str) -> str | None:
            return s.lower()

        return Behaviors.transform_messages(behavior, lower)

    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        with caplog.at_level(logging.ERROR):
            ref = testkit.spawn(
                transform(transform(Behaviors.receive_message(lambda _: Behaviors.same)))
            )
            await probe.expect_terminated(ref)
    assert "transformMessages can only be used one time in the same behavior stack." in caplog.text


def upper(msg: str) -> str | None:
    return msg.upper()


async def test_be_possible_to_combine_with_inner_timers():
    async with ActorTestKit(manual_time=True) as testkit:
        manual = ManualTime(testkit.system)
        probe: TestProbe[str] = testkit.create_test_probe()

        @Behaviors.with_timers
        def behv(timers: TimerScheduler[str]) -> Behavior[str]:
            timers.start_single_timer("a", "a", 0.01)

            @Behaviors.receive_message
            def on_message(msg: str) -> Behavior[str]:
                probe.ref.tell(msg)
                return Behaviors.same

            return on_message

        ref = testkit.spawn(Behaviors.transform_messages(behv, upper))
        await manual.time_passes(0.01)
        await probe.expect_message("A")
        ref.tell("b")
        await probe.expect_message("B")


async def test_be_possible_to_combine_with_outer_timers():
    async with ActorTestKit(manual_time=True) as testkit:
        manual = ManualTime(testkit.system)
        probe: TestProbe[str] = testkit.create_test_probe()

        @Behaviors.with_timers
        def behv(timers: TimerScheduler[str]) -> Behavior[str]:
            timers.start_single_timer("a", "a", 0.01)

            @Behaviors.receive_message
            def on_message(msg: str) -> Behavior[str]:
                probe.ref.tell(msg)
                return Behaviors.same

            return Behaviors.transform_messages(on_message, upper)

        ref = testkit.spawn(behv)
        await manual.time_passes(0.01)
        await probe.expect_message("A")
        ref.tell("b")
        await probe.expect_message("B")


# --- ohra's ----------------------------------------------------------------------------------


async def test_messages_an_inner_behavior_unstashes_are_not_matched_again():
    asked: list[str] = []

    def counted_upper(msg: str) -> str | None:
        asked.append(msg)
        return msg.upper()

    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()

        @Behaviors.receive_message
        def opened(msg: str) -> Behavior[str]:
            probe.ref.tell(msg)
            return Behaviors.same

        def waiting(buffer: StashBuffer[str]) -> Behavior[str]:
            @Behaviors.receive_message
            def on_message(msg: str) -> Behavior[str]:
                if msg == "OPEN":
                    return buffer.unstash_all(opened)
                buffer.stash(msg)
                return Behaviors.same

            return on_message

        stashing = Behaviors.with_stash(10, waiting)
        ref = testkit.spawn(Behaviors.transform_messages(stashing, counted_upper))
        for msg in ("a", "b", "open", "c"):
            ref.tell(msg)
        for msg in ("A", "B", "C"):
            await probe.expect_message(msg)
    assert asked == ["a", "b", "open", "c"]


class GatedSave(InMemoryStore[int]):
    """Every save waits for ``gate``; ``saving`` is set once the first has begun."""

    def __init__(self) -> None:
        super().__init__()
        self.gate = asyncio.Event()
        self.saving = False

    async def save(self, persistence_id: str, state: int, revision: int) -> None:
        self.saving = True
        await self.gate.wait()
        await super().save(persistence_id, state, revision)


async def test_commands_a_persisted_actor_held_during_a_write_are_not_matched_again():
    store = GatedSave()
    asked: list[int] = []
    async with ActorTestKit() as testkit:
        probe: TestProbe[int] = testkit.create_test_probe()

        def to_add(n: int) -> Add | None:
            asked.append(n)
            return Add(n, probe.ref)

        ref = testkit.spawn(Behaviors.transform_messages(adder(store, None), to_add))
        ref.tell(1)
        await eventually(lambda: store.saving)
        ref.tell(2)  # held as Add(2) behind the write
        store.gate.set()
        await probe.expect_message(1)
        await probe.expect_message(3)
    assert asked == [1, 2]
    assert store.states["c"] == (3, 2)


async def test_not_build_up_when_the_same_transform_messages_recurses_around_supervise():
    transform_count = 0

    def transform_pf(s: str) -> str | None:
        nonlocal transform_count
        transform_count += 1
        return s

    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()

        def next_() -> Behavior[str]:
            @Behaviors.receive_message
            def on_message(message: str) -> Behavior[str]:
                probe.ref.tell(message)
                return next_()

            supervised = Behaviors.supervise(on_message).on_failure(SupervisorStrategy.restart())
            return Behaviors.transform_messages(supervised, transform_pf)

        ref = testkit.spawn(next_())
        for n, msg in enumerate(("42", "43", "44"), 1):
            ref.tell(msg)
            await probe.expect_message(msg)
            assert transform_count == n


async def test_a_replay_through_a_recursive_transform_messages_skips_the_inner_type():
    # the first replayed message returns the stack wrapped again, and the replay goes on with
    # that, as Pekko's: message_class, its ClassTag, keeps the matcher off the inner type
    matched: list[str] = []

    def parse(text: str) -> int | None:
        matched.append(text)
        return int(text)

    async with ActorTestKit() as testkit:
        probe: TestProbe[int] = testkit.create_test_probe()

        def counter(total: int) -> Behavior[str]:
            @Behaviors.receive_message
            def on_message(n: int) -> Behavior[int]:
                probe.ref.tell(total + n)
                return cast(Behavior[int], counter(total + n))

            return Behaviors.transform_messages(on_message, parse, message_class=str)

        def stashing(stash: StashBuffer[int]) -> Behavior[int]:
            @Behaviors.receive_message
            def on_message(n: int) -> Behavior[int]:
                if n:
                    stash.stash(n)
                    return Behaviors.same
                return stash.unstash_all(cast(Behavior[int], counter(0)))

            return on_message

        inner = Behaviors.with_stash(10, stashing)
        ref = testkit.spawn(Behaviors.transform_messages(inner, parse, message_class=str))
        for text in ("1", "2", "3", "0"):
            ref.tell(text)
        assert await probe.receive_messages(3) == [1, 3, 6]
        ref.tell("4")
        await probe.expect_message(10)
    assert matched == ["1", "2", "3", "0", "4"]
