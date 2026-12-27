"""Behaviors.log_messages.

Ported from Apache Pekko's LogMessagesSpec (actor-typed-tests). Narrowed:

- ``caplog`` stands in for ``LoggingTestKit``, and a ``logging`` level int for slf4j's
  ``Level``. The default logger is ``ohra.interceptors``, the module, where Pekko's is named
  after the interceptor class.
- "not log messages when not enabled": a monitor inside ``log_messages`` shows that the message
  has passed it, in place of ``LoggingTestKit``'s wait for no occurrence.
- "log messages of different type": ``cast`` stands in for ``unsafeUpcast``.

The tests after the spec's are ohra's: a disabled ``log_messages``, or a logger not enabled for
the level, never formats the message; equal options log once per stack, initially and
recursively; and a message that fails the inner behavior is logged once, under supervise too.
"""

from __future__ import annotations

import logging
from typing import Any, cast

import pytest

from ohra import ActorRef, Behavior, Behaviors, LogOptions, MdcFilter, SupervisorStrategy
from ohra.testkit import ActorTestKit, TestProbe

from .util import eventually

DEFAULT_LOGGER = "ohra.interceptors"


def logged(
    caplog: pytest.LogCaptureFixture, level: int, logger: str = DEFAULT_LOGGER
) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.name == logger and r.levelno == level]


async def test_log_messages_and_signals(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.DEBUG, logger=DEFAULT_LOGGER)
    async with ActorTestKit() as testkit:
        behavior: Behavior[str] = Behaviors.log_messages(Behaviors.ignore)
        ref = testkit.spawn(behavior)
        ref.tell("Hello")
        received = f"actor [{ref.path}] received message: Hello"
        await eventually(lambda: received in logged(caplog, logging.DEBUG))
        await testkit.stop(ref)
        assert f"actor [{ref.path}] received signal: PostStop" in logged(caplog, logging.DEBUG)


async def test_log_messages_with_provided_log_level(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.DEBUG, logger=DEFAULT_LOGGER)
    async with ActorTestKit() as testkit:
        opts = LogOptions().with_level(logging.INFO)
        behavior: Behavior[str] = Behaviors.log_messages(Behaviors.ignore, opts)
        ref = testkit.spawn(behavior)
        ref.tell("Hello")
        received = f"actor [{ref.path}] received message: Hello"
        await eventually(lambda: received in logged(caplog, logging.INFO))
        await testkit.stop(ref)
        assert f"actor [{ref.path}] received signal: PostStop" in logged(caplog, logging.INFO)
        assert logged(caplog, logging.DEBUG) == []


async def test_log_messages_with_provided_logger(caplog: pytest.LogCaptureFixture):
    async with ActorTestKit() as testkit:
        logger = testkit.system.log
        caplog.set_level(logging.DEBUG, logger=logger.name)
        opts = LogOptions().with_logger(logger)
        behavior: Behavior[str] = Behaviors.log_messages(Behaviors.ignore, opts)
        ref = testkit.spawn(behavior)
        ref.tell("Hello")
        received = f"actor [{ref.path}] received message: Hello"
        await eventually(lambda: received in logged(caplog, logging.DEBUG, logger.name))
        await testkit.stop(ref)
        signal = f"actor [{ref.path}] received signal: PostStop"
        assert signal in logged(caplog, logging.DEBUG, logger.name)


async def test_not_log_messages_when_not_enabled(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.DEBUG, logger=DEFAULT_LOGGER)
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        opts = LogOptions().with_enabled(False)
        behavior = Behaviors.log_messages(Behaviors.monitor(probe.ref, Behaviors.ignore), opts)
        ref = testkit.spawn(behavior)
        ref.tell("Hello")
        await probe.expect_message("Hello")
        await testkit.stop(ref)
        assert logged(caplog, logging.DEBUG) == []


async def test_log_messages_of_different_type(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.DEBUG, logger=DEFAULT_LOGGER)
    async with ActorTestKit() as testkit:
        behavior: Behavior[str] = Behaviors.log_messages(Behaviors.ignore)
        ref = testkit.spawn(behavior)
        cast(ActorRef[Any], ref).tell(13)
        received = f"actor [{ref.path}] received message: 13"
        await eventually(lambda: received in logged(caplog, logging.DEBUG))


async def test_log_messages_with_decorated_mdc_values_in_different_actors(
    caplog: pytest.LogCaptureFixture,
):
    # the spec's "with decorated MDC values" and "with different ... in different actors"
    caplog.set_level(logging.DEBUG, logger=DEFAULT_LOGGER)
    mdc_filter = MdcFilter()
    caplog.handler.addFilter(mdc_filter)

    def mdc_of(text: str) -> list[dict[str, str]]:
        return [cast(Any, r).mdc for r in caplog.records if r.getMessage() == text]

    async with ActorTestKit() as testkit:
        inner: Behavior[str] = Behaviors.log_messages(Behaviors.ignore)
        refs = {v: testkit.spawn(Behaviors.with_mdc({"mdc": v})(inner)) for v in ("true", "false")}
        for ref in refs.values():
            ref.tell("Hello")
        for value, ref in refs.items():
            received = f"actor [{ref.path}] received message: Hello"
            await eventually(lambda: bool(mdc_of(received)))
            await testkit.stop(ref)
            assert mdc_of(received) == [{"mdc": value}]
            assert mdc_of(f"actor [{ref.path}] received signal: PostStop") == [{"mdc": value}]
    caplog.handler.removeFilter(mdc_filter)


# --- ohra's ----------------------------------------------------------------------------------


class Loud:
    """Counts each time it is formatted."""

    formatted = 0

    def __repr__(self) -> str:
        Loud.formatted += 1
        return "Loud"

    __str__ = __repr__


@pytest.mark.parametrize(
    "opts",
    [
        LogOptions().with_enabled(False),
        LogOptions().with_logger(logging.getLogger("ohra.test.quiet")),
    ],
    ids=["disabled", "logger-not-enabled-for-the-level"],
)
async def test_a_message_that_is_not_logged_is_never_formatted(
    opts: LogOptions, caplog: pytest.LogCaptureFixture
):
    caplog.set_level(logging.WARNING, logger="ohra.test.quiet")
    caplog.set_level(logging.DEBUG, logger=DEFAULT_LOGGER)
    Loud.formatted = 0
    async with ActorTestKit() as testkit:
        probe: TestProbe[object] = testkit.create_test_probe()
        inner: Behavior[object] = Behaviors.monitor(probe.ref, Behaviors.ignore)
        ref = testkit.spawn(Behaviors.log_messages(inner, opts))
        loud = Loud()
        ref.tell(loud)
        await probe.expect_message(loud)
        await testkit.stop(ref)
    assert Loud.formatted == 0


async def test_log_messages_once_per_stack_initially(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.DEBUG, logger=DEFAULT_LOGGER)
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        inner = Behaviors.monitor(probe.ref, Behaviors.ignore)
        ref = testkit.spawn(Behaviors.log_messages(Behaviors.log_messages(inner)))
        ref.tell("Hello")
        await probe.expect_message("Hello")
        assert logged(caplog, logging.DEBUG) == [f"actor [{ref.path}] received message: Hello"]


async def test_log_messages_with_different_options_both_log(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.DEBUG, logger=DEFAULT_LOGGER)
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        inner = Behaviors.monitor(probe.ref, Behaviors.ignore)
        info = LogOptions().with_level(logging.INFO)
        ref = testkit.spawn(Behaviors.log_messages(Behaviors.log_messages(inner), info))
        ref.tell("Hello")
        await probe.expect_message("Hello")
        received = [f"actor [{ref.path}] received message: Hello"]
        assert logged(caplog, logging.INFO) == received
        assert logged(caplog, logging.DEBUG) == received


async def test_log_messages_once_per_stack_recursively(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.DEBUG, logger=DEFAULT_LOGGER)
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()

        def next_() -> Behavior[str]:
            @Behaviors.receive_message
            def on_message(msg: str) -> Behavior[str]:
                probe.ref.tell(msg)
                return next_()

            return Behaviors.log_messages(on_message)

        ref = testkit.spawn(next_())
        for m in ("message 1", "message 2", "message 3"):
            ref.tell(m)
            await probe.expect_message(m)
        assert logged(caplog, logging.DEBUG) == [
            f"actor [{ref.path}] received message: {m}"
            for m in ("message 1", "message 2", "message 3")
        ]


@pytest.mark.parametrize("outer", [True, False], ids=["log-outside", "log-inside"])
async def test_a_message_that_fails_the_inner_is_logged_once(
    outer: bool, caplog: pytest.LogCaptureFixture
):
    caplog.set_level(logging.DEBUG, logger=DEFAULT_LOGGER)
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()

        @Behaviors.receive_message
        def failing(msg: str) -> Behavior[str]:
            if msg == "boom":
                raise ValueError(msg)
            probe.ref.tell(msg)
            return Behaviors.same

        restart = SupervisorStrategy.restart()
        if outer:
            beh = Behaviors.log_messages(Behaviors.supervise(failing).on_failure(restart))
        else:
            beh = Behaviors.supervise(Behaviors.log_messages(failing)).on_failure(restart)
        ref = testkit.spawn(beh)
        ref.tell("boom")
        ref.tell("after")
        await probe.expect_message("after")
        received = [m for m in logged(caplog, logging.DEBUG) if "received message" in m]
        assert received == [
            f"actor [{ref.path}] received message: boom",
            f"actor [{ref.path}] received message: after",
        ]
