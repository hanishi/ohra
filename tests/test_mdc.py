"""Behaviors.with_mdc and MdcFilter.

Ported from the "Logging with MDC for a typed actor" tests of Apache Pekko's ActorLoggingSpec
(actor-typed-tests). Narrowed:

- ``caplog``, with an ``MdcFilter`` on its handler, stands in for ``LoggingTestKit``.
- "provide a withMdc decorator" ends before the handler changes the MDC, as ohra has no
  ``MDC.put``.
- "always include some MDC values in the log" is about ``ActorMdc``'s automatic values, which
  ohra does not have.

The tests after the spec's are ohra's: where the MDC must not leak and where started work keeps
it, what a supervisor's restart and a persisted actor's own traffic do to it, and what
``MdcFilter`` writes on a record.
"""

from __future__ import annotations

import asyncio
import logging
import queue
from collections.abc import Callable, Generator, Mapping
from dataclasses import dataclass
from logging.handlers import QueueHandler
from typing import Any, cast

import pytest

from ohra import (
    ActorContext,
    ActorRef,
    ActorSystem,
    Behavior,
    Behaviors,
    InMemoryStore,
    MdcFilter,
    StashBuffer,
    SupervisorStrategy,
)
from ohra.result import Try
from ohra.testkit import ActorTestKit, TestProbe

from .util import FAST_REMOTE, eventually, free_port

type Logged = Callable[[str], list[dict[str, str]]]


@pytest.fixture
def logged(caplog: pytest.LogCaptureFixture) -> Generator[Logged]:
    """The MDC of each record logged so far with the given text."""
    mdc_filter = MdcFilter()
    caplog.set_level(logging.DEBUG, logger="ohra")
    caplog.handler.addFilter(mdc_filter)

    def mdcs(text: str) -> list[dict[str, str]]:
        return [cast(Any, r).mdc for r in caplog.records if text in r.getMessage()]

    yield mdcs
    caplog.handler.removeFilter(mdc_filter)


@dataclass(frozen=True)
class Message:
    transaction_id: int
    message: str


def tx_id(msg: Message) -> dict[str, str]:
    values = {"txId": str(msg.transaction_id)}
    return {**values, "first": "true"} if msg.transaction_id == 1 else values


@Behaviors.receive
def log_text(ctx: ActorContext[str], text: str) -> Behavior[str]:
    ctx.log.info(text)
    return Behaviors.same


async def test_provide_the_mdc_values_in_the_log(logged: Logged):
    @Behaviors.setup
    def setup(ctx: ActorContext[Message]) -> Behavior[Message]:
        ctx.log.info("Starting")

        @Behaviors.receive_message
        def on_message(_msg: Message) -> Behavior[Message]:
            ctx.log.info("Got message!")
            return Behaviors.same

        return on_message

    async with ActorTestKit() as testkit:
        ref = testkit.spawn(Behaviors.with_mdc({"static": "1"}, tx_id)(setup))
        # mdc on setup has no message values
        await eventually(lambda: logged("Starting") == [{"static": "1"}])
        ref.tell(Message(1, "first"))
        ref.tell(Message(2, "second"))  # mdc does not leak between messages
        await eventually(
            lambda: (
                logged("Got message!")
                == [{"static": "1", "txId": "1", "first": "true"}, {"static": "1", "txId": "2"}]
            )
        )


async def test_use_the_outermost_initial_mdc(logged: Logged):
    # when we declare it, we expect the outermost to win
    inner = Behaviors.with_mdc({"innermost": "true"})(log_text)
    async with ActorTestKit() as testkit:
        ref = testkit.spawn(Behaviors.with_mdc({"outermost": "true"})(inner))
        ref.tell("message")
        await eventually(lambda: logged("message") == [{"outermost": "true"}])


async def test_use_the_outermost_past_another_interceptor(logged: Logged):
    inner = Behaviors.with_mdc({"innermost": "true"})(log_text)
    between = Behaviors.log_messages(inner)
    async with ActorTestKit() as testkit:
        testkit.spawn(Behaviors.with_mdc({"outermost": "true"})(between)).tell("hello")
        # log_messages' record and the handler's
        await eventually(lambda: logged("hello") == [{"outermost": "true"}] * 2)


async def test_keep_being_applied_when_behavior_changes_to_other_behavior(logged: Logged):
    def behavior() -> Behavior[str]:
        @Behaviors.receive
        def on_message(ctx: ActorContext[str], text: str) -> Behavior[str]:
            if text == "new-behavior":
                return behavior()
            ctx.log.info(text)
            return Behaviors.same

        return on_message

    async with ActorTestKit() as testkit:
        ref = testkit.spawn(Behaviors.with_mdc({"hasMdc": "true"})(behavior()))
        for text in ("message", "new-behavior", "message"):
            ref.tell(text)
        await eventually(lambda: logged("message") == [{"hasMdc": "true"}] * 2)


async def test_replace_when_behavior_changes_to_other_behavior_wrapped_in_with_mdc(
    logged: Logged,
):
    # when it changes while running, we expect the latest one to apply
    def behavior(version: int) -> Behavior[str]:
        @Behaviors.receive
        def on_message(ctx: ActorContext[str], text: str) -> Behavior[str]:
            if text == "new-mdc":
                return behavior(version + 1)
            ctx.log.info(text)
            return Behaviors.same

        return Behaviors.with_mdc({"mdc-version": str(version)})(on_message)

    async with ActorTestKit() as testkit:
        ref = testkit.spawn(behavior(1))
        for text in ("message", "new-mdc", "message"):
            ref.tell(text)
        await eventually(lambda: logged("message") == [{"mdc-version": "1"}, {"mdc-version": "2"}])


async def test_provide_a_with_mdc_decorator(logged: Logged):
    @Behaviors.with_mdc({"mdc": "outer"})
    @Behaviors.receive
    def behavior(ctx: ActorContext[Message], _msg: Message) -> Behavior[Message]:
        ctx.log.info("first")
        return Behaviors.same

    async with ActorTestKit() as testkit:
        testkit.spawn(behavior).tell(Message(1, "first"))
        await eventually(lambda: logged("first") == [{"mdc": "outer"}])


# --- ohra's: where the MDC goes and where it does not --------------------------------------------


def text_id(text: str) -> dict[str, str]:
    return {"text": text}


async def test_a_message_value_overrides_a_static_one(logged: Logged):
    async with ActorTestKit() as testkit:
        ref = testkit.spawn(Behaviors.with_mdc({"text": "none", "a": "b"}, text_id)(log_text))
        ref.tell("hello")
        await eventually(lambda: logged("hello") == [{"text": "hello", "a": "b"}])


async def test_a_failed_message_leaves_no_mdc_behind(logged: Logged):
    @Behaviors.receive
    def failing(ctx: ActorContext[str], text: str) -> Behavior[str]:
        ctx.log.info(text)
        raise ValueError(text)

    async with ActorTestKit() as testkit:
        supervised = Behaviors.supervise(Behaviors.with_mdc(mdc_for_message=text_id)(failing))
        ref = testkit.spawn(supervised.on_failure(SupervisorStrategy.restart()))
        ref.tell("one")
        await eventually(lambda: logged("restarting after") == [{}])  # logged outside with_mdc
        assert logged("one")[0] == {"text": "one"}


async def test_a_failing_mdc_for_message_fails_the_actor(logged: Logged):
    def failing(text: str) -> dict[str, str]:
        raise ValueError(text)

    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        ref = testkit.spawn(Behaviors.with_mdc(mdc_for_message=failing)(log_text))
        ref.tell("boom")
        await probe.expect_terminated(ref)


async def test_a_child_does_not_inherit_the_mdc_it_was_spawned_under(logged: Logged):
    @Behaviors.receive
    def parent(ctx: ActorContext[str], text: str) -> Behavior[str]:
        ctx.spawn(log_text, text).tell(f"child of {text}")
        return Behaviors.same

    async with ActorTestKit() as testkit:
        ref = testkit.spawn(Behaviors.with_mdc({"a": "b"}, text_id)(parent))
        ref.tell("one")
        await eventually(lambda: logged("child of one") == [{}])


async def test_a_connection_does_not_inherit_the_mdc_of_the_tell_that_opened_it(logged: Logged):
    @Behaviors.receive
    def teller(ctx: ActorContext[str], text: str) -> Behavior[str]:
        ctx.system.resolve(f"ohra://b@127.0.0.1:{closed}/user/x").tell(text)
        return Behaviors.same

    closed = free_port()
    guardian = Behaviors.with_mdc({"a": "b"}, text_id)(teller)
    address = ("127.0.0.1", free_port())
    async with ActorSystem(guardian, "a", address=address, remote=FAST_REMOTE) as system:
        system.tell("one")
        await eventually(lambda: bool(logged("cannot connect")))
        assert logged("cannot connect")[0] == {}


async def test_two_actors_waiting_at_once_keep_their_own_mdc(logged: Logged):
    gate, waiting = asyncio.Event(), list[str]()

    @Behaviors.receive
    async def waits(ctx: ActorContext[str], text: str) -> Behavior[str]:
        waiting.append(text)
        await gate.wait()
        ctx.log.info(f"after {text}")
        return Behaviors.same

    async with ActorTestKit() as testkit:
        for text in ("one", "two"):
            testkit.spawn(Behaviors.with_mdc(mdc_for_message=text_id)(waits)).tell(text)
        await eventually(lambda: len(waiting) == 2)
        gate.set()
        await eventually(lambda: logged("after two") == [{"text": "two"}])
        assert logged("after one") == [{"text": "one"}]


async def test_work_started_in_a_handler_keeps_its_mdc(logged: Logged):
    log, gate = logging.getLogger("ohra.test.work"), asyncio.Event()

    async def work(text: str) -> str:
        await gate.wait()
        log.info(f"work for {text}")
        return "piped"

    @Behaviors.receive
    def on_message(ctx: ActorContext[str], text: str) -> Behavior[str]:
        if text == "one":

            def piped(result: Try[str]) -> str:
                return "piped"

            ctx.pipe_to_self(work(text), piped)
        else:
            gate.set()
        return Behaviors.same

    async with ActorTestKit() as testkit:
        ref = testkit.spawn(Behaviors.with_mdc(mdc_for_message=text_id)(on_message))
        ref.tell("one")
        ref.tell("two")
        await eventually(lambda: logged("work for one") == [{"text": "one"}])


async def test_the_outermost_wins_past_a_supervisor_until_it_restarts_the_inner_one(
    logged: Logged,
):
    # as Pekko's RestartSupervisor, which starts its initial behavior again, with_mdc included:
    # the outer one then finds it further in and gives way
    @Behaviors.receive
    def failing(ctx: ActorContext[str], text: str) -> Behavior[str]:
        if text == "boom":
            raise ValueError(text)
        ctx.log.info(text)
        return Behaviors.same

    supervised = Behaviors.supervise(Behaviors.with_mdc({"inner": "true"})(failing)).on_failure(
        SupervisorStrategy.restart()
    )
    # another interceptor in between stays
    between = Behaviors.log_messages(supervised)
    async with ActorTestKit() as testkit:
        ref = testkit.spawn(Behaviors.with_mdc({"outer": "true"})(between))
        for text in ("before", "boom", "later"):
            ref.tell(text)
        await eventually(lambda: len(logged("later")) == 2)
        messages = {t: logged(t) for t in ("before", "later")}
        assert messages["before"] == [{"outer": "true"}] * 2  # log_messages' and the handler's
        assert messages["later"] == [{}, {"inner": "true"}]


async def test_a_backoff_restart_and_what_it_stashed_have_the_static_values(logged: Logged):
    # as Pekko's: ScheduledRestart is a signal, which reaches around_signal
    starts = 0

    @Behaviors.setup
    def failing_first(ctx: ActorContext[str]) -> Behavior[str]:
        nonlocal starts
        starts += 1
        ctx.log.info(f"start {starts}")
        if starts == 1:
            raise ValueError("first")
        return log_text

    backoff = SupervisorStrategy.restart_with_backoff(0.05, 0.05, 0)
    supervised = Behaviors.supervise(failing_first).on_failure(backoff)
    async with ActorTestKit() as testkit:
        ref = testkit.spawn(Behaviors.with_mdc({"static": "1"}, text_id)(supervised))
        ref.tell("stashed")
        await eventually(lambda: logged("stashed") == [{"static": "1"}])
        assert logged("start 1") == logged("start 2") == [{"static": "1"}]
        ref.tell("later")
        await eventually(lambda: logged("later") == [{"static": "1", "text": "later"}])


@dataclass(frozen=True)
class Add:
    n: int
    reply_to: ActorRef[int]


async def test_what_runs_when_the_store_answers_has_no_mdc(logged: Logged):
    log, gate, saving = logging.getLogger("ohra.test.store"), asyncio.Event(), list[int]()

    class GatedStore(InMemoryStore[int]):
        async def save(self, persistence_id: str, state: int, revision: int) -> None:
            saving.append(state)
            await gate.wait()
            await super().save(persistence_id, state, revision)

    @Behaviors.persisted(GatedStore())
    def counter(total: int) -> Behavior[Add]:
        @Behaviors.receive_message
        def on_message(msg: Add) -> Behavior[Add]:
            log.info(f"add {msg.n}")
            new = counter(total + msg.n).then_run(lambda: log.info(f"added {msg.n}"))
            return new.then_reply(msg.reply_to, total + msg.n)

        return on_message

    @Behaviors.setup
    def recovered(_ctx: ActorContext[Add]) -> Behavior[Add]:
        return counter.recover("c", empty=0)

    def number(msg: Add) -> dict[str, str]:
        return {"n": str(msg.n)}

    async with ActorTestKit() as testkit:
        probe: TestProbe[int] = testkit.create_test_probe()
        gate.set()
        ref = testkit.spawn(Behaviors.with_mdc(mdc_for_message=number)(recovered))
        ref.tell(Add(1, probe.ref))
        await probe.expect_message(1)  # recovered
        gate.clear()
        ref.tell(Add(2, probe.ref))
        await eventually(lambda: 3 in saving)
        ref.tell(Add(3, probe.ref))  # held behind the write
        gate.set()
        assert await probe.receive_messages(2) == [3, 6]
        assert logged("add 2") == [{"n": "2"}]
        assert logged("added 2") == [{}]
        assert logged("add 3") == [{}]


async def test_a_replayed_message_logs_with_the_mdc_of_the_one_that_caused_the_replay(
    logged: Logged,
):
    def stashing(stash: StashBuffer[str]) -> Behavior[str]:
        @Behaviors.receive_message
        def on_message(text: str) -> Behavior[str]:
            if text == "open":
                return stash.unstash_all(log_text)
            stash.stash(text)
            return Behaviors.same

        return on_message

    async with ActorTestKit() as testkit:
        inner = Behaviors.with_stash(10, stashing)
        ref = testkit.spawn(Behaviors.with_mdc(mdc_for_message=text_id)(inner))
        for text in ("stashed", "open"):
            ref.tell(text)
        await eventually(lambda: logged("stashed") == [{"text": "open"}])


async def test_with_mdc_keeps_the_static_values_it_was_given(logged: Logged):
    values = {"a": "1"}
    behavior = Behaviors.with_mdc(values)(log_text)
    values["a"] = "2"
    async with ActorTestKit() as testkit:
        testkit.spawn(behavior).tell("hello")
        await eventually(lambda: logged("hello") == [{"a": "1"}])


# --- MdcFilter -----------------------------------------------------------------------------------


class Lines(logging.Handler):
    """Keeps each line, formatted, and the attributes the record had before that."""

    def __init__(self, fmt: str, defaults: Mapping[str, str] | None = None) -> None:
        super().__init__()
        self.lines: list[str] = []
        self.attributes: list[dict[str, object]] = []
        self.setFormatter(logging.Formatter(fmt, defaults=defaults))
        self.addFilter(MdcFilter())

    def emit(self, record: logging.LogRecord) -> None:
        self.attributes.append(dict(vars(record)))
        self.lines.append(self.format(record))


async def lines_of(handlers: list[Lines], mdc: Mapping[str, str]) -> None:
    """Has an actor under ``mdc`` log "hello" to ``handlers``."""
    logger = logging.getLogger("ohra.test.lines")
    logger.setLevel(logging.INFO)

    @Behaviors.receive_message
    def on_message(reply_to: ActorRef[str]) -> Behavior[ActorRef[str]]:
        logger.info("hello")
        reply_to.tell("done")
        return Behaviors.same

    for h in handlers:
        logger.addHandler(h)
    try:
        async with ActorTestKit() as testkit:
            probe: TestProbe[str] = testkit.create_test_probe()
            testkit.spawn(Behaviors.with_mdc(mdc)(on_message)).tell(probe.ref)
            await probe.expect_message("done")
            logger.info("outside")
    finally:
        for h in handlers:
            logger.removeHandler(h)


async def test_each_key_is_a_record_attribute_and_mdc_is_all_of_them():
    # two handlers, each with a filter of its own, share the record
    keys = Lines("%(txId)s %(message)s", {"txId": "-"})
    whole = Lines("%(mdc)s %(message)s")
    await lines_of([keys, whole], {"txId": "7"})
    assert keys.lines == ["7 hello", "- outside"]
    assert whole.lines == ["{'txId': '7'} hello", "{} outside"]


@pytest.mark.parametrize("key", ["message", "asctime", "name", "msg", "getMessage", "mdc"])
async def test_a_key_the_record_uses_stays_in_mdc_only(key: str):
    handler = Lines("%(name)s %(message)s %(mdc)s")
    await lines_of([handler], {key: "x"})
    assert handler.lines[0] == f"ohra.test.lines hello {{'{key}': 'x'}}"
    assert handler.attributes[0].get(key) != "x"


async def test_a_queue_handler_hands_the_mdc_on():
    records: queue.SimpleQueue[logging.LogRecord] = queue.SimpleQueue()
    handler = QueueHandler(records)
    handler.addFilter(MdcFilter())
    logger = logging.getLogger("ohra.test.queue")
    logger.setLevel(logging.INFO)

    @Behaviors.receive_message
    def on_message(reply_to: ActorRef[str]) -> Behavior[ActorRef[str]]:
        logger.info("hello")
        reply_to.tell("done")
        return Behaviors.same

    logger.addHandler(handler)
    try:
        async with ActorTestKit() as testkit:
            probe: TestProbe[str] = testkit.create_test_probe()
            testkit.spawn(Behaviors.with_mdc({"txId": "7"})(on_message)).tell(probe.ref)
            await probe.expect_message("done")
    finally:
        logger.removeHandler(handler)
    # the listener's side: a filter there too must not empty what the first one wrote
    target = Lines("%(mdc)s %(txId)s %(message)s")
    target.handle(records.get_nowait())
    assert target.lines == ["{'txId': '7'} 7 hello"]
