"""Behaviors.intercept, BehaviorInterceptor and BehaviorSignalInterceptor.

Ported from Apache Pekko's InterceptSpec (actor-typed-tests). Narrowed:

- A ``ClassTag`` is ``intercept_message_class``.
- "be useful for implementing signal based PoisonPill" and "be possible to combine with
  PoisonPillInterceptor": ohra has no ``PoisonPill`` signal and no ``PoisonPillInterceptor``. Its
  nearest equivalent is the parent's ``ctx.stop(child, after_pending=True)``, which the cell
  carries out past any interceptor, so the tests check that an actor under a signal interceptor
  handles its messages and then stops on it.
- "not allow intercept setup(same)": Pekko's ``ActorInitializationException`` is ohra's
  ``ValueError`` for ``Behaviors.same`` as an initial behavior, seen in the log with ``caplog``
  in place of ``LoggingTestKit``.
- "not grow stack when nesting same interceptor": the stack is Python's, from
  ``traceback.extract_stack``, which follows the awaits.

The tests after the spec's are ohra's: its internal traffic bypasses interceptors, unhandled
messages are published once, PostStop reaches ``around_signal`` once, and a supervisor's restart
makes a fresh interceptor. The last group checks that supervision and persistence look through
interceptors: a persisted actor's stash, a failing recovery, a backoff's stash and supervisor
deduplication work as they do without one.
"""

from __future__ import annotations

import asyncio
import logging
import traceback
from dataclasses import dataclass, replace
from collections.abc import Callable
from typing import Any, cast

import pytest

from ohra import (
    ActorContext,
    ActorRef,
    Behavior,
    BehaviorInterceptor,
    Behaviors,
    BehaviorSignalInterceptor,
    InMemoryStore,
    PostStop,
    PreRestart,
    PreStartTarget,
    ReceiveTarget,
    Signal,
    SignalTarget,
    SupervisorStrategy,
    Terminated,
    UnhandledMessage,
)
from ohra.testkit import ActorTestKit, ManualTime, TestProbe

from .util import eventually


@dataclass(frozen=True)
class Msg:
    hello: str
    reply_to: ActorRef[str]


@dataclass(frozen=True)
class MyPoisonPill:
    pass


class SameTypeInterceptor(BehaviorInterceptor[str, str]):
    async def around_receive(
        self, ctx: ActorContext[str], msg: str, target: ReceiveTarget[str]
    ) -> Behavior[str]:
        return await target(ctx, msg)

    def is_same(self, other: BehaviorInterceptor[Any, Any]) -> bool:
        return isinstance(other, SameTypeInterceptor)


# --- MultiProtocol: similar to how EventSourcedBehavior is implemented -------------------------


@dataclass(frozen=True)
class ExternalResponse:
    s: str


@dataclass(frozen=True)
class Command:
    s: str


@dataclass(frozen=True)
class WrappedCommand:
    c: Command


@dataclass(frozen=True)
class WrappedExternalResponse:
    r: ExternalResponse


type InternalProtocol = WrappedCommand | WrappedExternalResponse


class ProtocolTransformer(BehaviorInterceptor[Any, InternalProtocol]):
    async def around_receive(
        self, ctx: ActorContext[Any], msg: Any, target: ReceiveTarget[InternalProtocol]
    ) -> Behavior[InternalProtocol]:
        match msg:
            case Command():
                wrapped: InternalProtocol = WrappedCommand(msg)
            case ExternalResponse():
                wrapped = WrappedExternalResponse(msg)
            case unexpected:
                raise RuntimeError(f"Unexpected: {unexpected}")
        return await target(ctx, wrapped)


def multi_protocol(probe: ActorRef[str]) -> Behavior[Command]:
    @Behaviors.receive_message
    def on_message(msg: InternalProtocol) -> Behavior[InternalProtocol]:
        match msg:
            case WrappedCommand(cmd):
                probe.tell(cmd.s)
            case WrappedExternalResponse(rsp):
                probe.tell(rsp.s)
        return Behaviors.same

    return Behaviors.intercept(ProtocolTransformer)(on_message)


class SnitchingInterceptor(BehaviorInterceptor[str, str]):
    """Keeps the identity ``is_same``."""

    def __init__(self, probe: ActorRef[str]) -> None:
        self.probe = probe

    async def around_receive(
        self, ctx: ActorContext[str], msg: str, target: ReceiveTarget[str]
    ) -> Behavior[str]:
        self.probe.tell(f"before {msg}")
        b = await target(ctx, msg)
        self.probe.tell(f"after {msg}")
        return b


def same_on_every_message() -> Behavior[str]:
    @Behaviors.receive_message
    def on_message(_msg: str) -> Behavior[str]:
        return Behaviors.same

    return on_message


def parent_of[T](child: Behavior[T], refs: ActorRef[ActorRef[T]]) -> Behavior[str]:
    """Spawns ``child``, sends its ref to ``refs``, and stops it after its pending messages on
    any message."""

    @Behaviors.setup
    def setup(ctx: ActorContext[str]) -> Behavior[str]:
        kid = ctx.spawn(child, "child")
        refs.tell(kid)

        @Behaviors.receive_message
        def on_message(_msg: str) -> Behavior[str]:
            ctx.stop(kid, after_pending=True)
            return Behaviors.same

        return on_message

    return setup


def counting_hellos(count: int) -> Behavior[Msg]:
    @Behaviors.receive_message
    def on_message(msg: Msg) -> Behavior[Msg]:
        msg.reply_to.tell(f"{msg.hello}-{count}")
        return counting_hellos(count + 1)

    return on_message


class PassSignals(BehaviorSignalInterceptor[Msg]):
    async def around_signal(
        self, ctx: ActorContext[Msg], signal: Signal, target: SignalTarget[Msg]
    ) -> Behavior[Msg]:
        return await target(ctx, signal)


# --- Intercept ---------------------------------------------------------------------------------


async def test_intercept_messages():
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        interceptor = SnitchingInterceptor(probe.ref)

        @Behaviors.receive_message
        def actual(m: str) -> Behavior[str]:
            probe.ref.tell(f"actual behavior {m}")
            return Behaviors.same

        ref = testkit.spawn(Behaviors.intercept(lambda: interceptor)(actual))
        ref.tell("message")
        await probe.expect_message("before message")
        await probe.expect_message("actual behavior message")
        await probe.expect_message("after message")


async def test_intercept_messages_only_using_the_outermost_of_the_same_interceptor_initially():
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        interceptor = SnitchingInterceptor(probe.ref)

        def intercept(b: Behavior[str]) -> Behavior[str]:
            return Behaviors.intercept(lambda: interceptor)(b)

        ref = testkit.spawn(intercept(intercept(same_on_every_message())))
        ref.tell("message 1")
        ref.tell("message 2")
        # here we'd get duplicates if both intercepts stayed in effect
        await probe.expect_message("before message 1")
        await probe.expect_message("after message 1")
        await probe.expect_message("before message 2")


async def test_intercept_messages_only_using_the_latest_of_the_same_interceptor_recursively():
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        interceptor = SnitchingInterceptor(probe.ref)

        def next_(count: int) -> Behavior[str]:
            @Behaviors.receive_message
            def on_message(_msg: str) -> Behavior[str]:
                return next_(count + 1)

            return Behaviors.intercept(lambda: interceptor)(on_message)

        ref = testkit.spawn(next_(1))
        for n in (1, 2, 3):
            # duplicates would show up as the next message's "before" coming too late
            ref.tell(f"message {n}")
            await probe.expect_message(f"before message {n}")
            await probe.expect_message(f"after message {n}")


async def test_intercept_messages_keeping_all_different_interceptors_initially():
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()

        def intercept(b: Behavior[str]) -> Behavior[str]:
            # a new interceptor instance every call
            return Behaviors.intercept(lambda: SnitchingInterceptor(probe.ref))(b)

        ref = testkit.spawn(intercept(intercept(same_on_every_message())))
        ref.tell("message 1")
        await probe.expect_message("before message 1")
        await probe.expect_message("before message 1")
        await probe.expect_message("after message 1")
        await probe.expect_message("after message 1")


async def test_intercept_messages_keeping_all_different_interceptors_recursively():
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()

        def next_(count: int) -> Behavior[str]:
            @Behaviors.receive_message
            def on_message(_msg: str) -> Behavior[str]:
                return next_(count + 1)

            # a new instance every "recursion"
            return Behaviors.intercept(lambda: SnitchingInterceptor(probe.ref))(on_message)

        ref = testkit.spawn(next_(1))
        ref.tell("message 1")
        await probe.expect_message("before message 1")
        await probe.expect_message("after message 1")
        ref.tell("message 2")
        await probe.expect_message("before message 2")
        await probe.expect_message("before message 2")
        await probe.expect_message("after message 2")
        await probe.expect_message("after message 2")


async def test_allow_an_interceptor_to_replace_started_behavior():
    class Stopping(BehaviorInterceptor[str, str]):
        async def around_start(
            self, ctx: ActorContext[str], target: PreStartTarget[str]
        ) -> Behavior[str]:
            return Behaviors.stopped()

        async def around_receive(
            self, ctx: ActorContext[str], msg: str, target: ReceiveTarget[str]
        ) -> Behavior[str]:
            return await target(ctx, msg)

    inner_behavior_started = False

    @Behaviors.setup
    def inner(_ctx: ActorContext[str]) -> Behavior[str]:
        nonlocal inner_behavior_started
        inner_behavior_started = True
        return Behaviors.unhandled

    async with ActorTestKit() as testkit:
        ref = testkit.spawn(Behaviors.intercept(Stopping)(inner))
        probe: TestProbe[str] = testkit.create_test_probe()
        await probe.expect_terminated(ref)
        assert not inner_behavior_started


async def test_intercept_with_nested_setup():
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        interceptor = SnitchingInterceptor(probe.ref)

        @Behaviors.setup
        def inner(_ctx: ActorContext[str]) -> Behavior[str]:
            count = 0

            @Behaviors.receive_message
            def on_message(m: str) -> Behavior[str]:
                nonlocal count
                count += 1
                probe.ref.tell(f"actual behavior {m}-{count}")
                return Behaviors.same

            return on_message

        ref = testkit.spawn(Behaviors.intercept(lambda: interceptor)(inner))
        ref.tell("a")
        await probe.expect_message("before a")
        await probe.expect_message("actual behavior a-1")
        await probe.expect_message("after a")
        ref.tell("b")
        await probe.expect_message("before b")
        await probe.expect_message("actual behavior b-2")
        await probe.expect_message("after b")


async def test_intercept_with_recursively_setup():
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        interceptor = SnitchingInterceptor(probe.ref)

        def next_(count1: int) -> Behavior[str]:
            @Behaviors.setup
            def inner(_ctx: ActorContext[str]) -> Behavior[str]:
                count2 = 0

                @Behaviors.receive_message
                def on_message(m: str) -> Behavior[str]:
                    nonlocal count2
                    count2 += 1
                    probe.ref.tell(f"actual behavior {m}-{count1}-{count2}")
                    return next_(count1 + 1)

                return on_message

            return Behaviors.intercept(lambda: interceptor)(inner)

        ref = testkit.spawn(next_(1))
        for n, m in enumerate("abc", 1):
            ref.tell(m)
            await probe.expect_message(f"before {m}")
            await probe.expect_message(f"actual behavior {m}-{n}-1")
            await probe.expect_message(f"after {m}")


async def test_not_allow_intercept_setup_same(caplog: pytest.LogCaptureFixture):
    @Behaviors.setup
    def inner(_ctx: ActorContext[str]) -> Behavior[str]:
        return Behaviors.same

    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        interceptor = SnitchingInterceptor(probe.ref)
        with caplog.at_level(logging.ERROR):
            ref = testkit.spawn(Behaviors.intercept(lambda: interceptor)(inner))
            await probe.expect_terminated(ref)
        assert "is not allowed as an initial behavior" in caplog.text


async def test_be_useful_for_implementing_signal_based_poison_pill():
    async with ActorTestKit() as testkit:
        refs: TestProbe[ActorRef[Msg]] = testkit.create_test_probe()
        decorated = Behaviors.intercept(PassSignals)(counting_hellos(0))
        parent = testkit.spawn(parent_of(decorated, refs.ref))
        ref = await refs.receive_message()
        probe: TestProbe[str] = testkit.create_test_probe()
        ref.tell(Msg("hello", probe.ref))
        await probe.expect_message("hello-0")
        ref.tell(Msg("hello", probe.ref))
        parent.tell("stop it after pending")
        await probe.expect_message("hello-1")
        await probe.expect_terminated(ref)


async def test_be_useful_for_implementing_custom_message_based_poison_pill():
    class PoisonInterceptor(BehaviorInterceptor[Any, Msg]):
        async def around_receive(
            self, ctx: ActorContext[Any], msg: Any, target: ReceiveTarget[Msg]
        ) -> Behavior[Msg]:
            match msg:
                case MyPoisonPill():
                    return Behaviors.stopped()
                case Msg():
                    return await target(ctx, msg)
                case _:
                    return Behaviors.unhandled

    async with ActorTestKit() as testkit:
        decorated: Behavior[Msg] = Behaviors.intercept(PoisonInterceptor)(counting_hellos(0))
        ref = testkit.spawn(decorated)
        probe: TestProbe[str] = testkit.create_test_probe()
        ref.tell(Msg("hello", probe.ref))
        await probe.expect_message("hello-0")
        ref.tell(Msg("hello", probe.ref))
        await probe.expect_message("hello-1")
        cast(ActorRef[Any], ref).tell(MyPoisonPill())
        await probe.expect_terminated(ref)


class Message:
    pass


class A(Message):
    pass


class B(Message):
    pass


async def test_be_able_to_intercept_message_subclasses():
    async with ActorTestKit() as testkit:
        intercept_probe: TestProbe[Message] = testkit.create_test_probe()
        probe: TestProbe[Message] = testkit.create_test_probe()

        class Interceptor(BehaviorInterceptor[Message, Message]):
            intercept_message_class = Message

            async def around_receive(
                self, ctx: ActorContext[Message], msg: Message, target: ReceiveTarget[Message]
            ) -> Behavior[Message]:
                intercept_probe.ref.tell(msg)
                return await target(ctx, msg)

        @Behaviors.receive_message
        def inner(msg: Message) -> Behavior[Message]:
            probe.ref.tell(msg)
            return Behaviors.same

        ref = testkit.spawn(Behaviors.intercept(Interceptor)(inner))
        ref.tell(A())
        ref.tell(B())
        await intercept_probe.expect_message_type(A)
        await probe.expect_message_type(A)
        await intercept_probe.expect_message_type(B)
        await probe.expect_message_type(B)


@dataclass(frozen=True)
class Ping:
    s: str


@dataclass(frozen=True)
class Pong:
    s: str


@dataclass(frozen=True)
class Other:
    s: str


type PingPong = Ping | Pong


class UpperUnion(BehaviorInterceptor[Any, Any]):
    intercept_message_class = Ping | Pong

    async def around_receive(
        self, ctx: ActorContext[Any], msg: Any, target: ReceiveTarget[Any]
    ) -> Behavior[Any]:
        return await target(ctx, replace(msg, s=msg.s.upper()))


class UpperAlias(UpperUnion):
    intercept_message_class = PingPong


class UpperAliasInUnion(UpperUnion):
    intercept_message_class = PingPong | Pong


class UpperTuple(UpperUnion):
    intercept_message_class = (Ping, Pong)


@dataclass(frozen=True)
class UpperFrozen(UpperUnion):
    """Immutable, as Pekko's own interceptors are case classes: the runtime must not write the
    resolved class onto it."""

    intercept_message_class = PingPong


@pytest.mark.parametrize(
    "interceptor",
    [UpperUnion, UpperAlias, UpperAliasInUnion, UpperTuple, UpperFrozen],
    ids=["union", "alias", "alias-in-union", "tuple", "frozen-alias"],
)
async def test_intercept_a_union_an_alias_or_a_tuple_of_message_classes(
    interceptor: type[UpperUnion],
):
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()

        @Behaviors.receive_message
        def echo(msg: Ping | Pong | Other) -> Behavior[Any]:
            probe.ref.tell(msg.s)
            return Behaviors.same

        ref = testkit.spawn(Behaviors.intercept(interceptor)(echo))
        for msg in (Ping("a"), Pong("b"), Other("c")):
            ref.tell(msg)
        for s in ("A", "B", "c"):  # Other is not in the class: it bypasses the interceptor
            await probe.expect_message(s)


async def test_intercept_post_stop():
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()

        class PostStopInterceptor(BehaviorSignalInterceptor[str]):
            async def around_signal(
                self, ctx: ActorContext[str], signal: Signal, target: SignalTarget[str]
            ) -> Behavior[str]:
                if signal is PostStop:
                    probe.ref.tell("interceptor-post-stop")
                return await target(ctx, signal)

        @Behaviors.receive_message
        def inner(_msg: str) -> Behavior[str]:
            return Behaviors.stopped(lambda: probe.ref.tell("callback-post-stop"))

        ref = testkit.spawn(Behaviors.intercept(PostStopInterceptor)(inner))
        ref.tell("stop")
        # the previous behavior gets the signal when stopping
        await probe.expect_message("interceptor-post-stop")
        await probe.expect_message("callback-post-stop")


async def test_not_grow_stack_when_nesting_same_interceptor():
    def next_(n: int, p: ActorRef[int]) -> Behavior[str]:
        @Behaviors.receive_message
        def on_message(_msg: str) -> Behavior[str]:
            if n == 20:
                p.tell(
                    sum(
                        1
                        for f in traceback.extract_stack()
                        if f.name == "around_receive" and f.filename == __file__
                    )
                )
                return Behaviors.stopped()
            return next_(n + 1, p)

        return Behaviors.intercept(SameTypeInterceptor)(on_message)

    async with ActorTestKit() as testkit:
        probe: TestProbe[int] = testkit.create_test_probe()
        ref = testkit.spawn(next_(0, probe.ref))
        for n in range(1, 22):
            ref.tell(str(n))
        assert await probe.receive_message() == 1  # SameTypeInterceptor once on the stack


# --- Protocol transformer interceptor ----------------------------------------------------------


async def test_be_possible_to_combine_with_another_interceptor():
    class ToUpper(BehaviorInterceptor[Command, Command]):
        intercept_message_class = Command

        async def around_receive(
            self, ctx: ActorContext[Command], msg: Command, target: ReceiveTarget[Command]
        ) -> Behavior[Command]:
            return await target(ctx, Command(msg.s.upper()))

    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        ref = testkit.spawn(Behaviors.intercept(ToUpper)(multi_protocol(probe.ref)))
        ref.tell(Command("a"))
        await probe.expect_message("A")
        cast(ActorRef[Any], ref).tell(ExternalResponse("b"))
        await probe.expect_message("b")  # bypass ToUpper interceptor


async def test_be_possible_to_combine_with_transform_messages():
    def to_command(s: str) -> Command | None:
        return Command(s.upper())

    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        ref = testkit.spawn(
            Behaviors.transform_messages(multi_protocol(probe.ref), to_command, str)
        )
        ref.tell("a")
        await probe.expect_message("A")
        cast(ActorRef[Any], ref).tell(ExternalResponse("b"))
        await probe.expect_message("b")  # bypass transform_messages interceptor


async def test_be_possible_to_combine_with_mdc():
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()

        def mdc_for_message(msg: Command) -> dict[str, str]:
            probe.ref.tell(f"mdc:{msg.s.upper()}")
            return {"msg": msg.s.upper()}

        with_mdc = Behaviors.with_mdc({"x": "y"}, mdc_for_message, message_class=Command)
        ref = testkit.spawn(with_mdc(multi_protocol(probe.ref)))
        ref.tell(Command("a"))
        await probe.expect_message("mdc:A")
        await probe.expect_message("a")
        cast(ActorRef[Any], ref).tell(ExternalResponse("b"))
        await probe.expect_message("b")  # bypass mdc interceptor


async def test_be_possible_to_combine_with_poison_pill_interceptor():
    class PassCommandSignals(BehaviorSignalInterceptor[Command]):
        async def around_signal(
            self, ctx: ActorContext[Command], signal: Signal, target: SignalTarget[Command]
        ) -> Behavior[Command]:
            return await target(ctx, signal)

    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        refs: TestProbe[ActorRef[Command]] = testkit.create_test_probe()
        decorated = Behaviors.intercept(PassCommandSignals)(multi_protocol(probe.ref))
        parent = testkit.spawn(parent_of(decorated, refs.ref))
        ref = await refs.receive_message()
        ref.tell(Command("a"))
        await probe.expect_message("a")
        parent.tell("stop it after pending")
        await probe.expect_terminated(ref)


# --- ohra's -----------------------------------------------------------------------------------


@dataclass(frozen=True)
class Add:
    n: int
    reply_to: ActorRef[int]


async def test_an_interceptor_does_not_see_store_answers_or_poison_pills():
    seen: list[object] = []

    class Counting(BehaviorInterceptor[Add, Add]):
        async def around_receive(
            self, ctx: ActorContext[Add], msg: Add, target: ReceiveTarget[Add]
        ) -> Behavior[Add]:
            seen.append(msg)
            return await target(ctx, msg)

    @Behaviors.persisted(InMemoryStore[int]())
    def counter(total: int) -> Behavior[Add]:
        @Behaviors.receive_message
        def on_message(msg: Add) -> Behavior[Add]:
            return counter(total + msg.n).then_reply(msg.reply_to, total + msg.n)

        return on_message

    async with ActorTestKit() as testkit:
        probe: TestProbe[int] = testkit.create_test_probe()
        refs: TestProbe[ActorRef[Add]] = testkit.create_test_probe()
        decorated = Behaviors.intercept(Counting)(counter.recover("c", empty=0))
        parent = testkit.spawn(parent_of(decorated, refs.ref))
        ref = await refs.receive_message()
        sent = [Add(1, probe.ref), Add(2, probe.ref)]  # the second waits out the first's write
        for add in sent:
            ref.tell(add)
        await probe.expect_message(1)
        await probe.expect_message(3)
        sent.append(Add(4, probe.ref))
        ref.tell(sent[-1])
        parent.tell("stop it after pending")  # reaches the last Add's write, which finishes
        await probe.expect_message(7)
        await probe.expect_terminated(ref)
        assert seen == sent


async def test_unhandled_is_published_once_for_the_original_message():
    @dataclass(frozen=True)
    class Wrapped:
        s: str

    class Declining(BehaviorInterceptor[str, str]):
        async def around_receive(
            self, ctx: ActorContext[str], msg: str, target: ReceiveTarget[str]
        ) -> Behavior[str]:
            return Behaviors.unhandled

    class Wrapping(BehaviorInterceptor[str, Wrapped]):
        async def around_receive(
            self, ctx: ActorContext[str], msg: str, target: ReceiveTarget[Wrapped]
        ) -> Behavior[Wrapped]:
            return await target(ctx, Wrapped(msg))

    async with ActorTestKit() as testkit:
        unhandled = testkit.create_unhandled_message_probe()
        declined_by_the_interceptor = testkit.spawn(
            Behaviors.intercept(Declining)(same_on_every_message())
        )
        declined_by_the_inner = testkit.spawn(Behaviors.intercept(Wrapping)(Behaviors.empty))
        for ref in (declined_by_the_interceptor, declined_by_the_inner):
            # one publication each: a second for "1" would come before "2"
            ref.tell("1")
            ref.tell("2")
            await unhandled.expect_message(UnhandledMessage("1", ref))
            await unhandled.expect_message(UnhandledMessage("2", ref))


async def test_post_stop_reaches_around_signal_once():
    async with ActorTestKit() as testkit:
        signals: list[tuple[Signal, int]] = []

        class Recording(BehaviorSignalInterceptor[str]):
            async def around_signal(
                self, ctx: ActorContext[str], signal: Signal, target: SignalTarget[str]
            ) -> Behavior[str]:
                signals.append((signal, len(ctx.children)))
                return await target(ctx, signal)

        @Behaviors.setup
        def inner(ctx: ActorContext[str]) -> Behavior[str]:
            ctx.spawn(Behaviors.ignore, "child")

            @Behaviors.receive_message
            def on_message(_msg: str) -> Behavior[str]:
                return Behaviors.stopped()

            return on_message

        probe: TestProbe[str] = testkit.create_test_probe()
        stops_itself = testkit.spawn(Behaviors.intercept(Recording)(inner))
        stops_itself.tell("stop")
        await probe.expect_terminated(stops_itself)
        # the children have stopped before PostStop
        assert signals == [(PostStop, 0)]
        signals.clear()
        stopped = testkit.spawn(Behaviors.intercept(Recording)(inner))
        await testkit.stop(stopped)
        assert signals == [(PostStop, 0)]


async def test_a_failing_interceptor_under_supervise_is_made_again_on_restart():
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        made: list[BehaviorInterceptor[str, str]] = []

        class Exploding(BehaviorInterceptor[str, str]):
            def __init__(self) -> None:
                made.append(self)

            async def around_receive(
                self, ctx: ActorContext[str], msg: str, target: ReceiveTarget[str]
            ) -> Behavior[str]:
                if msg == "boom":
                    raise ValueError(msg)
                probe.ref.tell(f"{made.index(self)}: {msg}")
                return await target(ctx, msg)

        ref = testkit.spawn(
            Behaviors.supervise(
                Behaviors.intercept(Exploding)(same_on_every_message())
            ).on_failure(SupervisorStrategy.restart())
        )
        ref.tell("a")
        await probe.expect_message("0: a")
        ref.tell("boom")
        ref.tell("b")
        await probe.expect_message("1: b")
        assert len(made) == 2


async def test_a_terminated_the_interceptor_leaves_unhandled_is_a_death_pact():
    class DecliningSignals(BehaviorSignalInterceptor[str]):
        async def around_signal(
            self, ctx: ActorContext[str], signal: Signal, target: SignalTarget[str]
        ) -> Behavior[str]:
            if isinstance(signal, Terminated):
                return Behaviors.unhandled
            return await target(ctx, signal)

    @Behaviors.setup
    def watcher(ctx: ActorContext[str]) -> Behavior[str]:
        ctx.watch(ctx.spawn(Behaviors.stopped(), "child"))

        def on_signal(_ctx: ActorContext[str], _sig: Signal) -> Behavior[str]:
            return Behaviors.same  # the inner would handle it

        return Behaviors.receive_signal(on_signal)

    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()
        ref = testkit.spawn(Behaviors.intercept(DecliningSignals)(watcher))
        await probe.expect_terminated(ref)


class Recording(BehaviorInterceptor[str, str]):
    """Records each message it sees; every instance ``is_same`` as every other."""

    def __init__(self, seen: list[str]) -> None:
        self.seen = seen

    async def around_receive(
        self, ctx: ActorContext[str], msg: str, target: ReceiveTarget[str]
    ) -> Behavior[str]:
        self.seen.append(msg)
        return await target(ctx, msg)

    def is_same(self, other: BehaviorInterceptor[Any, Any]) -> bool:
        return isinstance(other, Recording)


async def test_the_same_interceptor_further_in_under_a_supervisor_replaces_the_outer_one():
    seen: list[str] = []
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()

        @Behaviors.receive_message
        def recv(msg: str) -> Behavior[str]:
            probe.ref.tell(msg)
            return Behaviors.intercept(lambda: Recording(seen))(recv)

        supervised = Behaviors.supervise(recv).on_failure(SupervisorStrategy.restart())
        ref = testkit.spawn(Behaviors.intercept(lambda: Recording(seen))(supervised))
        for m in "abc":
            ref.tell(m)
            await probe.expect_message(m)
        assert seen == ["a", "b", "c"]  # as Pekko's deduplicate, which walks the supervisor


async def test_the_same_interceptor_in_a_restarted_inner_replaces_the_outer_one():
    seen: list[str] = []
    starts = 0
    async with ActorTestKit() as testkit:
        probe: TestProbe[str] = testkit.create_test_probe()

        @Behaviors.receive_message
        def recv(msg: str) -> Behavior[str]:
            if msg == "boom":
                raise ValueError(msg)
            probe.ref.tell(msg)
            return Behaviors.same

        @Behaviors.setup
        def inner(_ctx: ActorContext[str]) -> Behavior[str]:
            nonlocal starts
            starts += 1
            # the restarted incarnation brings the same interceptor with it
            return recv if starts == 1 else Behaviors.intercept(lambda: Recording(seen))(recv)

        supervised = Behaviors.supervise(inner).on_failure(SupervisorStrategy.restart())
        ref = testkit.spawn(Behaviors.intercept(lambda: Recording(seen))(supervised))
        ref.tell("boom")
        ref.tell("x")
        await probe.expect_message("x")
        assert seen == ["boom", "x"]


# --- interceptors inside supervision and persistence --------------------------------------------


class Spy(BehaviorInterceptor[Any, Any]):
    """Passes everything on, and records each message and signal it sees."""

    def __init__(self, seen: list[object]) -> None:
        self.seen = seen

    async def around_receive(
        self, ctx: ActorContext[Any], msg: Any, target: ReceiveTarget[Any]
    ) -> Behavior[Any]:
        self.seen.append(msg)
        return await target(ctx, msg)

    async def around_signal(
        self, ctx: ActorContext[Any], signal: Signal, target: SignalTarget[Any]
    ) -> Behavior[Any]:
        self.seen.append(signal)
        return await target(ctx, signal)


class FailingFirstSave(InMemoryStore[int]):
    """The first save waits for ``gate``, then fails; ``saving`` is set once it has begun."""

    def __init__(self) -> None:
        super().__init__()
        self.gate = asyncio.Event()
        self.saving = False
        self.failed = False

    async def save(self, persistence_id: str, state: int, revision: int) -> None:
        if not self.failed:
            self.saving = True
            await self.gate.wait()
            self.failed = True
            raise OSError("db down")
        await super().save(persistence_id, state, revision)


class DownStore(InMemoryStore[int]):
    """Every load fails, and counts the attempts."""

    def __init__(self) -> None:
        super().__init__()
        self.loads = 0

    async def load(self, persistence_id: str) -> tuple[int, int] | None:
        self.loads += 1
        raise OSError("down")


def adder(store: InMemoryStore[int], seen: list[object] | None) -> Behavior[Add]:
    """A persisted adder at "c" that replies with its new total, under a Spy if ``seen``."""

    @Behaviors.persisted(store)
    def counter(total: int) -> Behavior[Add]:
        @Behaviors.receive_message
        def on_message(msg: Add) -> Behavior[Add]:
            return counter(total + msg.n).then_reply(msg.reply_to, total + msg.n)

        return on_message

    recovered = counter.recover("c", empty=0)
    return recovered if seen is None else Behaviors.intercept(lambda: Spy(seen))(recovered)


@pytest.mark.parametrize("intercepted", [False, True], ids=["plain", "intercepted"])
@pytest.mark.parametrize(
    "strategy",
    [
        SupervisorStrategy.restart(),
        SupervisorStrategy.restart_with_backoff(0.01, 0.01, 0),
        SupervisorStrategy.resume(),
    ],
    ids=["restart", "backoff", "resume"],
)
async def test_an_intercepted_persisted_actor_under_supervise_keeps_its_stash_when_a_store_fails(
    strategy: SupervisorStrategy, intercepted: bool
):
    store, seen = FailingFirstSave(), list[object]()
    async with ActorTestKit() as testkit:
        probe: TestProbe[int] = testkit.create_test_probe()
        actor = adder(store, seen if intercepted else None)
        ref = testkit.spawn(Behaviors.supervise(actor).on_failure(strategy))
        ref.tell(Add(1, probe.ref))
        await eventually(lambda: store.saving)
        ref.tell(Add(2, probe.ref))  # stashed behind the write, which then fails
        store.gate.set()
        await probe.expect_message(2)  # from 0: a fresh incarnation, or the pre-write behavior
        last = Add(3, probe.ref)
        ref.tell(last)
        await probe.expect_message(5)
        # no interceptor sees the held Add(2) again: it goes below them
        first, held = Add(1, probe.ref), Add(2, probe.ref)
        restarted = [] if strategy == SupervisorStrategy.resume() else [PreRestart]
        assert seen == ([first, held, *restarted, last] if intercepted else [])
    assert store.states["c"] == (5, 2)


class SlowSave(InMemoryStore[int]):
    """The first save waits for ``gate``, then succeeds, or fails if ``fails``. ``saving`` is set
    once it has begun, and ``loads`` counts the loads."""

    def __init__(self, fails: bool = False) -> None:
        super().__init__()
        self.gate = asyncio.Event()
        self.fails = fails
        self.saving = False
        self.loads = 0

    async def load(self, persistence_id: str) -> tuple[int, int] | None:
        self.loads += 1
        return await super().load(persistence_id)

    async def save(self, persistence_id: str, state: int, revision: int) -> None:
        if not self.saving:
            self.saving = True
            await self.gate.wait()
            if self.fails:
                raise OSError("db down")
        await super().save(persistence_id, state, revision)


def reject_negative(msg: Add) -> Add:
    if msg.n < 0:
        raise ValueError("negative")
    return msg


class RejectNegative(BehaviorInterceptor[Add, Add]):
    async def around_receive(
        self, ctx: ActorContext[Add], msg: Add, target: ReceiveTarget[Add]
    ) -> Behavior[Add]:
        return await target(ctx, reject_negative(msg))


REJECTS: dict[str, Callable[[Behavior[Add]], Behavior[Add]]] = {
    "intercept": Behaviors.intercept(RejectNegative),
    "transform": lambda b: Behaviors.transform_messages(b, reject_negative),
}


@pytest.mark.parametrize("rejects", REJECTS)
@pytest.mark.parametrize("fails", [False, True], ids=["save-lands", "save-fails"])
async def test_resume_after_an_interceptor_fails_during_a_write_drops_only_that_message(
    fails: bool, rejects: str, caplog: pytest.LogCaptureFixture
):
    # as Pekko's resume, which keeps the PersistingState
    store = SlowSave(fails)
    async with ActorTestKit() as testkit:
        probe: TestProbe[int] = testkit.create_test_probe()
        actor = REJECTS[rejects](adder(store, None))
        ref = testkit.spawn(Behaviors.supervise(actor).on_failure(SupervisorStrategy.resume()))
        ref.tell(Add(1, probe.ref))
        await eventually(lambda: store.saving)
        ref.tell(Add(2, probe.ref))  # held behind the write
        ref.tell(Add(-1, probe.ref))  # fails in the interceptor, with the write in flight
        await eventually(lambda: "resuming after ValueError" in caplog.text)
        ref.tell(Add(3, probe.ref))  # held too
        store.gate.set()
        assert await probe.receive_messages(2 if fails else 3) == ([2, 5] if fails else [1, 3, 6])
    assert store.states["c"] == ((5, 2) if fails else (6, 3))


@pytest.mark.parametrize("rejects", REJECTS)
@pytest.mark.parametrize("fails", [False, True], ids=["save-lands", "save-fails"])
@pytest.mark.parametrize(
    "strategy",
    [SupervisorStrategy.restart(), SupervisorStrategy.restart_with_backoff(0.01, 0.01, 0)],
    ids=["restart", "backoff"],
)
async def test_a_restart_during_a_write_loads_once_the_write_has_ended(
    strategy: SupervisorStrategy, fails: bool, rejects: str
):
    store, starts = SlowSave(fails), 0

    @Behaviors.setup
    def incarnation(_ctx: ActorContext[Add]) -> Behavior[Add]:
        nonlocal starts
        starts += 1
        return adder(store, None)

    async with ActorTestKit() as testkit:
        probe: TestProbe[int] = testkit.create_test_probe()
        actor = REJECTS[rejects](incarnation)
        ref = testkit.spawn(Behaviors.supervise(actor).on_failure(strategy))
        ref.tell(Add(1, probe.ref))
        await eventually(lambda: store.saving)
        ref.tell(Add(2, probe.ref))  # held behind the write
        ref.tell(Add(-1, probe.ref))  # fails in the interceptor, with the write in flight
        await eventually(lambda: starts == 2)
        await asyncio.sleep(0.01)  # a load that did not wait would run now
        assert store.loads == 1
        store.gate.set()
        # the held Add(2) goes to the new incarnation, on what the write left; Add(1)'s reply was
        # the old one's to send
        await probe.expect_message(2 if fails else 3)
        ref.tell(Add(3, probe.ref))
        await probe.expect_message(5 if fails else 6)
    assert store.states["c"] == ((5, 2) if fails else (6, 3))


@dataclass(frozen=True)
class Plus:
    n: int
    reply_to: ActorRef[int]


class PlusToAdd(BehaviorInterceptor[Plus, Add]):
    """Changes the message type, as ``transform_messages`` does: anything but a Plus is
    unhandled."""

    async def around_receive(
        self, ctx: ActorContext[Plus], msg: Plus, target: ReceiveTarget[Add]
    ) -> Behavior[Add]:
        match msg:
            case Plus(n, reply_to):
                return await target(ctx, Add(n, reply_to))
            case _:
                return Behaviors.unhandled


@pytest.mark.parametrize(
    "strategy",
    [SupervisorStrategy.restart(), SupervisorStrategy.restart_with_backoff(0.01, 0.01, 0)],
    ids=["restart", "backoff"],
)
async def test_commands_held_during_a_failed_write_reach_the_inner_type_past_a_restart(
    strategy: SupervisorStrategy,
):
    store = FailingFirstSave()
    async with ActorTestKit() as testkit:
        probe: TestProbe[int] = testkit.create_test_probe()
        actor = Behaviors.intercept(PlusToAdd)(adder(store, None))
        ref = testkit.spawn(Behaviors.supervise(actor).on_failure(strategy))
        ref.tell(Plus(1, probe.ref))
        await eventually(lambda: store.saving)
        ref.tell(Plus(2, probe.ref))  # held as Add(2), behind the write, which then fails
        store.gate.set()
        await probe.expect_message(2)  # the Add(2) goes to the new incarnation, not PlusToAdd
        ref.tell(Plus(3, probe.ref))
        await probe.expect_message(5)
    assert store.states["c"] == (5, 2)


@pytest.mark.parametrize("intercepted", [False, True], ids=["plain", "intercepted"])
async def test_a_stop_during_a_backoff_dead_letters_the_commands_a_failed_write_held(
    intercepted: bool, caplog: pytest.LogCaptureFixture
):
    store = FailingFirstSave()
    async with ActorTestKit() as testkit:
        probe: TestProbe[int] = testkit.create_test_probe()
        dead = testkit.create_dead_letter_probe()
        actor = adder(store, [] if intercepted else None)
        backoff = SupervisorStrategy.restart_with_backoff(60, 60, 0)
        ref = testkit.spawn(Behaviors.supervise(actor).on_failure(backoff))
        ref.tell(Add(1, probe.ref))
        await eventually(lambda: store.saving)
        held = Add(2, probe.ref)
        ref.tell(held)
        store.gate.set()
        await eventually(lambda: "restarting in" in caplog.text)  # the backoff holds Add(2)
        await testkit.stop(ref)
        assert (await dead.receive_message()).message == held


async def test_held_commands_a_failing_backoff_restart_did_not_reach_wait_for_the_next_one():
    store, starts = FailingFirstSave(), 0
    async with ActorTestKit() as testkit:
        probe: TestProbe[int] = testkit.create_test_probe()

        @Behaviors.setup
        def incarnation(_ctx: ActorContext[Add]) -> Behavior[Add]:
            nonlocal starts
            starts += 1
            if starts == 1:
                return adder(store, None)  # persisted: its first write fails
            fails = starts == 2  # the first restart fails on the first held command

            @Behaviors.receive_message
            def plain(msg: Add) -> Behavior[Add]:
                if fails:
                    raise ValueError(msg)
                msg.reply_to.tell(-msg.n)
                return Behaviors.same

            return plain

        backoff = SupervisorStrategy.restart_with_backoff(0.01, 0.01, 0)
        ref = testkit.spawn(Behaviors.supervise(incarnation).on_failure(backoff))
        ref.tell(Add(1, probe.ref))
        await eventually(lambda: store.saving)
        ref.tell(Add(2, probe.ref))
        ref.tell(Add(3, probe.ref))  # both held behind the write, which then fails
        store.gate.set()
        await probe.expect_message(-3)  # Add(2) failed the first restart; Add(3) waited
        assert starts == 3


@pytest.mark.parametrize("intercepted", [False, True], ids=["plain", "intercepted"])
async def test_a_failing_recovery_under_an_interceptor_fails_the_actor_instead_of_restarting(
    intercepted: bool,
):
    store = DownStore()
    async with ActorTestKit() as testkit:
        probe: TestProbe[int] = testkit.create_test_probe()
        actor = adder(store, [] if intercepted else None)
        ref = testkit.spawn(Behaviors.supervise(actor).on_failure(SupervisorStrategy.restart()))
        await probe.expect_terminated(ref)  # a failing recovery is a failing start
    assert store.loads == 1


@pytest.mark.parametrize("supervised", [False, True], ids=["intercepted", "supervised"])
async def test_a_stop_during_a_write_under_an_interceptor_dead_letters_the_stashed_commands(
    supervised: bool,
):
    store, seen = FailingFirstSave(), list[object]()
    actor = adder(store, seen)
    if supervised:
        actor = Behaviors.supervise(actor).on_failure(SupervisorStrategy.restart())
    async with ActorTestKit() as testkit:
        probe: TestProbe[int] = testkit.create_test_probe()
        dead = testkit.create_dead_letter_probe()
        ref = testkit.spawn(actor)
        ref.tell(Add(1, probe.ref))
        await eventually(lambda: store.saving)
        stashed = Add(2, probe.ref)
        ref.tell(stashed)
        await eventually(lambda: seen == [Add(1, probe.ref), stashed])  # in the internal stash
        await testkit.stop(ref)
        assert (await dead.receive_message()).message == stashed


@pytest.mark.parametrize("supervised", [False, True], ids=["intercepted", "supervised"])
async def test_messages_during_a_backoff_under_an_interceptor_are_stashed_and_the_actor_restarts(
    supervised: bool,
):
    seen: list[object] = []
    async with ActorTestKit(manual_time=True) as testkit:
        manual = ManualTime(testkit.system)
        probe: TestProbe[str] = testkit.create_test_probe()
        refs: TestProbe[ActorRef[str]] = testkit.create_test_probe()

        @Behaviors.setup
        def inner(_ctx: ActorContext[str]) -> Behavior[str]:
            probe.ref.tell("started")

            @Behaviors.receive_message
            def on_message(msg: str) -> Behavior[str]:
                if msg == "boom":
                    raise ValueError(msg)
                probe.ref.tell(msg)
                return Behaviors.same

            return on_message

        backoff = SupervisorStrategy.restart_with_backoff(1, 1, 0).with_reset_after(2)
        actor = Behaviors.intercept(lambda: Spy(seen))(
            Behaviors.supervise(inner).on_failure(backoff)
        )
        if supervised:  # under a supervisor for another exception
            actor = Behaviors.supervise(actor).on_failure(SupervisorStrategy.stop(), OSError)
        parent = testkit.spawn(parent_of(actor, refs.ref))
        ref = await refs.receive_message()
        await probe.expect_message("started")
        for msg in ("boom", "a", "b"):
            ref.tell(msg)
        await manual.expect_no_message_for(0.5, probe)  # "a" and "b" wait out the backoff
        await manual.time_passes(0.5)
        for msg in ("started", "a", "b"):
            await probe.expect_message(msg)
        await manual.time_passes(2)  # the restart count resets
        ref.tell("boom")
        ref.tell("c")
        parent.tell("stop it after pending")  # the stop waits behind "c" in the backoff's stash
        await manual.expect_no_message_for(0.5, probe)
        await manual.time_passes(0.5)
        for msg in ("started", "c"):
            await probe.expect_message(msg)
        await probe.expect_terminated(ref)
    # each message once, as it entered; no backoff signal, only the PostStop
    assert seen == ["boom", "a", "b", "boom", "c", PostStop]


class OtherSameType(BehaviorInterceptor[str, str]):
    async def around_receive(
        self, ctx: ActorContext[str], msg: str, target: ReceiveTarget[str]
    ) -> Behavior[str]:
        return await target(ctx, msg)

    def is_same(self, other: BehaviorInterceptor[Any, Any]) -> bool:
        return isinstance(other, OtherSameType)


@pytest.mark.parametrize("nested", [False, True], ids=["one", "nested"])
async def test_not_grow_stack_when_nesting_the_same_interceptor_around_a_supervisor(nested: bool):
    def next_(n: int, p: ActorRef[tuple[int, int]]) -> Behavior[str]:
        @Behaviors.receive_message
        def on_message(_msg: str) -> Behavior[str]:
            if n == 20:
                # counts frames of the cell's private _supervise: rename it, and this test
                # must follow
                names = [f.name for f in traceback.extract_stack()]
                p.tell((names.count("around_receive"), names.count("_supervise")))
                return Behaviors.stopped()
            return next_(n + 1, p)

        b = Behaviors.supervise(on_message).on_failure(SupervisorStrategy.restart())
        if nested:  # a supervisor for another exception, with an interceptor of its own
            b = Behaviors.intercept(OtherSameType)(b)
            b = Behaviors.supervise(b).on_failure(SupervisorStrategy.restart(), OSError)
        return Behaviors.intercept(SameTypeInterceptor)(b)

    async with ActorTestKit() as testkit:
        probe: TestProbe[tuple[int, int]] = testkit.create_test_probe()
        ref = testkit.spawn(next_(0, probe.ref))
        for n in range(1, 22):
            ref.tell(str(n))
        # each new interceptor and supervisor replaces the old one, as in Pekko
        assert await probe.receive_message() == ((2, 2) if nested else (1, 1))


# --- a write started under a wrapper a handler returns ------------------------------------------

WRAPS: dict[str, Callable[[Behavior[Any]], Behavior[Any]]] = {
    "intercept": Behaviors.intercept(lambda: Spy([])),
    "supervise": lambda b: Behaviors.supervise(b).on_failure(SupervisorStrategy.resume()),
    "intercept-supervise": lambda b: Behaviors.intercept(lambda: Spy([]))(
        Behaviors.supervise(b).on_failure(SupervisorStrategy.resume())
    ),
}


def wrapping_adder(
    store: InMemoryStore[int],
    wrap: Callable[[Behavior[Any]], Behavior[Any]],
    events: ActorRef[str],
) -> Behavior[Add]:
    """A persisted adder at "c" whose handler returns its next behavior, the write, in ``wrap``,
    and which tells ``events`` of its PostStop."""

    @Behaviors.persisted(store)
    def counter(total: int) -> Behavior[Add]:
        @Behaviors.receive_message
        def on_message(msg: Add) -> Behavior[Add]:
            return wrap(counter(total + msg.n).then_reply(msg.reply_to, total + msg.n))

        def on_signal(_ctx: ActorContext[Add], sig: Signal) -> Behavior[Add]:
            if sig is PostStop:
                events.tell(f"post-stop at {total}")
            return Behaviors.same

        return on_message.receive_signal(on_signal)

    return counter.recover("c", empty=0)


@pytest.mark.parametrize("wrap", WRAPS)
async def test_a_stop_during_a_write_a_handler_wrapped_reaches_the_pre_write_behavior(wrap: str):
    store = FailingFirstSave()  # the gate stays shut: the write is in flight at the stop
    async with ActorTestKit() as testkit:
        probe: TestProbe[int] = testkit.create_test_probe()
        events: TestProbe[str] = testkit.create_test_probe()
        ref = testkit.spawn(wrapping_adder(store, WRAPS[wrap], events.ref))
        ref.tell(Add(1, probe.ref))
        await eventually(lambda: store.saving)
        await testkit.stop(ref)
        await events.expect_message("post-stop at 0")
        await events.expect_no_message(0.1)  # once


@pytest.mark.parametrize("wrap", WRAPS)
async def test_resume_after_a_failed_write_a_handler_wrapped_goes_back_to_the_pre_write_behavior(
    wrap: str,
):
    store = FailingFirstSave()
    async with ActorTestKit() as testkit:
        probe: TestProbe[int] = testkit.create_test_probe()
        events: TestProbe[str] = testkit.create_test_probe()
        actor = wrapping_adder(store, WRAPS[wrap], events.ref)
        ref = testkit.spawn(Behaviors.supervise(actor).on_failure(SupervisorStrategy.resume()))
        ref.tell(Add(1, probe.ref))
        await eventually(lambda: store.saving)
        ref.tell(Add(2, probe.ref))  # stashed behind the write, which then fails
        store.gate.set()
        await probe.expect_message(2)  # the pre-write behavior, at 0, takes the stashed Add(2)
    assert store.states["c"] == (2, 1)
