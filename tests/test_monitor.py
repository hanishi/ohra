"""Behaviors.monitor.

Ported from Apache Pekko's MonitorSpec (actor-typed-tests). The tests after the spec's are
ohra's: a monitor sees each message once, as the outermost behavior sees it, under supervise
too, and a monitor on another node that cannot take a message does not fail the actor, as a
Pekko tell never throws.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

import pytest

from ohra import (
    ActorContext,
    ActorSystem,
    Behavior,
    Behaviors,
    SupervisorStrategy,
    remotable,
)
from ohra.testkit import ActorTestKit, TestProbe

from .util import eventually, free_port


async def test_monitor_messages():
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        beh = Behaviors.monitor(probe.ref, Behaviors.receive_message(lambda _: Behaviors.same))
        ref = testkit.spawn(beh)
        ref.tell("message")
        await probe.expect_message("message")


async def test_monitor_messages_once_per_ref_initially():
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()

        def monitor(beh: Behavior[str]) -> Behavior[str]:
            return Behaviors.monitor(probe.ref, beh)

        ref = testkit.spawn(monitor(monitor(Behaviors.receive_message(lambda _: Behaviors.same))))
        ref.tell("message 1")
        await probe.expect_message("message 1")
        ref.tell("message 2")
        await probe.expect_message("message 2")
        await probe.expect_no_message(0.05)


async def test_monitor_messages_once_per_ref_recursively():
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()

        def monitor(beh: Behavior[str]) -> Behavior[str]:
            return Behaviors.monitor(probe.ref, beh)

        def next_() -> Behavior[str]:
            return monitor(Behaviors.receive_message(lambda _: next_()))

        ref = testkit.spawn(next_())
        for m in ("message 1", "message 2", "message 3"):
            ref.tell(m)
            await probe.expect_message(m)
        await probe.expect_no_message(0.05)


# --- ohra's ----------------------------------------------------------------------------------


async def test_monitor_only_messages_of_the_message_class():
    async with ActorTestKit() as testkit:
        monitor: TestProbe[object] = testkit.create_test_probe()
        inner: TestProbe[object] = testkit.create_test_probe()
        beh = Behaviors.monitor(monitor.ref, Behaviors.monitor(inner.ref, Behaviors.ignore), str)
        ref = testkit.spawn(beh)
        ref.tell(1)
        ref.tell("a")
        await inner.expect_message(1)
        await inner.expect_message("a")
        await monitor.expect_message("a")
        await monitor.expect_no_message(0.05)


@pytest.mark.parametrize("outer", [True, False], ids=["monitor-outside", "monitor-inside"])
async def test_a_message_that_fails_the_inner_is_monitored_once(outer: bool):
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()

        @Behaviors.receive_message
        def failing(msg: str) -> Behavior[str]:
            if msg == "boom":
                raise ValueError(msg)
            return Behaviors.same

        restart = SupervisorStrategy.restart()
        if outer:
            beh = Behaviors.monitor(probe.ref, Behaviors.supervise(failing).on_failure(restart))
        else:
            beh = Behaviors.supervise(Behaviors.monitor(probe.ref, failing)).on_failure(restart)
        ref = testkit.spawn(beh)
        ref.tell("boom")
        ref.tell("after")
        await probe.expect_message("boom")
        await probe.expect_message("after")
        await probe.expect_no_message(0.05)


@remotable
@dataclass(frozen=True)
class MonitoredNote:
    text: str


@dataclass(frozen=True)
class UnsentLocal:
    """Not ``@remotable``: it cannot cross to the monitor's node."""

    text: str


type Monitored = MonitoredNote | UnsentLocal


async def test_a_message_a_remote_monitor_cannot_take_is_logged_and_dropped(
    caplog: pytest.LogCaptureFixture,
):
    monitored: list[object] = []
    handled: list[object] = []

    @Behaviors.receive_message
    def record(msg: object) -> Behavior[object]:
        monitored.append(msg)
        return Behaviors.same

    @Behaviors.receive_message
    def handle(msg: Monitored) -> Behavior[Monitored]:
        handled.append(msg)
        return Behaviors.same

    async with ActorSystem(record, "b", address=("127.0.0.1", free_port())) as b:

        @Behaviors.setup
        def guardian(ctx: ActorContext[Monitored]) -> Behavior[Monitored]:
            return Behaviors.monitor(ctx.system.resolve(b.path), handle)

        async with ActorSystem(guardian, "a", address=("127.0.0.1", free_port())) as a:
            with caplog.at_level(logging.ERROR):
                a.tell(UnsentLocal("x"))
                a.tell(MonitoredNote("y"))
                await eventually(lambda: handled == [UnsentLocal("x"), MonitoredNote("y")])
                await eventually(lambda: monitored == [MonitoredNote("y")])
    assert "Failed to serialize message [UnsentLocal]." in caplog.text
