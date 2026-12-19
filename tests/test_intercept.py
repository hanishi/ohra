"""Behaviors.intercept, BehaviorInterceptor and BehaviorSignalInterceptor.

Ported from Apache Pekko's InterceptSpec (actor-typed-tests), but for "be possible to combine
with transformMessages" and "be possible to combine with MDC", which come with those
combinators. Narrowed:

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
makes a fresh interceptor.
"""

from __future__ import annotations

import logging
import traceback
from dataclasses import dataclass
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
    PreStartTarget,
    ReceiveTarget,
    Signal,
    SignalTarget,
    SupervisorStrategy,
    Terminated,
    UnhandledMessage,
)
from ohra.testkit import ActorTestKit, TestProbe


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
        parent.tell("stop it after pending")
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
