"""Message adapters as FunctionRef children, after Apache Pekko's FunctionRefSpec and the typed
MessageAdapterSpec, as far as ohra's ``message_adapter`` goes: dungeon/Children.scala
``addFunctionRef`` and ActorContextImpl.scala ``spawnMessageAdapter``."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

import pytest

from ohra import ActorContext, ActorRef, ActorSystem, Behavior, Behaviors
from ohra.eventstream import DeadLetter, EventStream
from ohra.cell import ActorCell
from ohra.ref import FunctionRef
from ohra.remote.remoting import EmptyLocalActorRef
from ohra.testkit import ActorTestKit, TestProbe
from tests.util import eventually, free_port


@dataclass(frozen=True)
class GetAdapters:
    reply_to: ActorRef[tuple[ActorRef[int], ActorRef[int]]]


@dataclass(frozen=True)
class Adapted:
    n: int


def owner(seen: ActorRef[int]) -> Behavior[GetAdapters | Adapted]:
    """Two adapters made in setup; what reaches either is forwarded to ``seen``."""

    @Behaviors.setup
    def setup(ctx: ActorContext[GetAdapters | Adapted]) -> Behavior[GetAdapters | Adapted]:
        def tenfold(n: int) -> Adapted:
            return Adapted(n * 10)

        first = ctx.message_adapter(Adapted)
        second = ctx.message_adapter(tenfold)

        @Behaviors.receive_message
        def receive(msg: GetAdapters | Adapted) -> Behavior[GetAdapters | Adapted]:
            match msg:
                case GetAdapters(reply_to):
                    reply_to.tell((first, second))
                case Adapted(n):
                    seen.tell(n)
            return Behaviors.same

        return receive

    return setup


async def adapters_of(
    kit: ActorTestKit, actor: ActorRef[GetAdapters | Adapted]
) -> tuple[ActorRef[int], ActorRef[int]]:
    probe: TestProbe[tuple[ActorRef[int], ActorRef[int]]] = kit.create_test_probe()
    actor.tell(GetAdapters(probe.ref))
    return await probe.receive_message()


async def test_adapter_is_a_child_path_with_its_own_uid():
    async with ActorTestKit() as kit:
        seen: TestProbe[int] = kit.create_test_probe()
        actor = kit.spawn(owner(seen.ref), "owner")
        first, second = await adapters_of(kit, actor)
        assert first.path == f"{actor.path}/$$0-adapter"
        assert second.path == f"{actor.path}/$$1-adapter"
        assert first.uid not in (0, actor.uid)
        assert second.uid not in (0, actor.uid, first.uid)


async def test_adapter_forwards_messages():
    async with ActorTestKit() as kit:
        seen: TestProbe[int] = kit.create_test_probe()
        first, second = await adapters_of(kit, kit.spawn(owner(seen.ref), "owner"))
        first.tell(1)
        await seen.expect_message(1)
        second.tell(2)
        await seen.expect_message(20)


async def _first_adapter(
    system: ActorSystem[None],
) -> tuple[ActorCell[GetAdapters | Adapted], ActorRef[int]]:
    """An ``owner`` under the system's root, and its first adapter, read from its reply."""
    cell = system._root.spawn_child(  # pyright: ignore[reportPrivateUsage]
        owner(FunctionRef("sink", lambda _n: None)), "owner", None
    )
    got: list[tuple[ActorRef[int], ActorRef[int]]] = []
    cell.ref.tell(GetAdapters(FunctionRef("reply", got.append)))
    await eventually(lambda: bool(got))
    return cell, got[0][0]


async def test_adapter_path_resolves_until_its_actor_stops():
    async with ActorSystem(Behaviors.ignore, "a", address=("127.0.0.1", free_port())) as system:
        remoting = system.remoting
        assert remoting is not None
        cell, adapter = await _first_adapter(system)
        assert system.resolve(f"{adapter.path}#{adapter.uid}") is adapter
        assert system.resolve(adapter.path) is adapter
        system._root.stop_child(cell.ref)  # pyright: ignore[reportPrivateUsage]
        await cell.done
        with pytest.raises(LookupError):
            system.resolve(f"{adapter.path}#{adapter.uid}")
        dead = remoting.resolve_payload(f"{adapter.path}#{adapter.uid}")
        assert isinstance(dead, EmptyLocalActorRef)
        assert dead.uid == adapter.uid


async def test_adapter_crosses_the_wire_without_a_temp_path():
    async with ActorSystem(Behaviors.ignore, "a", address=("127.0.0.1", free_port())) as system:
        remoting = system.remoting
        assert remoting is not None
        _, adapter = await _first_adapter(system)
        assert remoting.ref_path(adapter) == f"{adapter.path}#{adapter.uid}"


async def test_message_to_adapter_after_its_actor_stopped_is_a_dead_letter():
    async with ActorTestKit() as kit:
        seen: TestProbe[int] = kit.create_test_probe()
        actor = kit.spawn(owner(seen.ref), "owner")
        first, _ = await adapters_of(kit, actor)
        dead: TestProbe[DeadLetter] = kit.create_test_probe()
        kit.system.event_stream.tell(EventStream.Subscribe(DeadLetter, dead.ref))
        await kit.stop(actor)
        first.tell(7)
        letter = await dead.receive_message()
        assert letter.message == 7
        await seen.expect_no_message(0.05)


# --- watching is per ref: FunctionRefSpec "be watchable", "terminate when their parent terminates"


async def test_adapter_is_watchable():
    async with ActorTestKit() as kit:
        seen: TestProbe[int] = kit.create_test_probe()
        actor = kit.spawn(owner(seen.ref), "owner")
        first, _ = await adapters_of(kit, actor)
        probe: TestProbe[int] = kit.create_test_probe()
        watching = asyncio.ensure_future(probe.expect_terminated(first))
        # the watch may reach the actor before or after its stop: Terminated comes either way
        await kit.stop(actor)
        await watching


@dataclass(frozen=True)
class WatchWith:
    ref: ActorRef[Any]
    message: str


def watcher(to: ActorRef[str]) -> Behavior[WatchWith | str]:
    """Watches what it is told to, each with its own termination message, and forwards those."""

    @Behaviors.receive
    def receive(
        ctx: ActorContext[WatchWith | str], msg: WatchWith | str
    ) -> Behavior[WatchWith | str]:
        match msg:
            case WatchWith(ref, message):
                ctx.watch_with(ref, message)
                to.tell(f"watching {message}")
            case str():
                to.tell(msg)
        return Behaviors.same

    return receive


async def test_two_adapters_can_be_watched_with_different_messages():
    async with ActorTestKit() as kit:
        seen: TestProbe[int] = kit.create_test_probe()
        actor = kit.spawn(owner(seen.ref), "owner")
        first, second = await adapters_of(kit, actor)
        out: TestProbe[str] = kit.create_test_probe()
        w = kit.spawn(watcher(out.ref), "watcher")
        w.tell(WatchWith(first, "one"))
        w.tell(WatchWith(second, "two"))
        await out.expect_message("watching one")
        await out.expect_message("watching two")
        await kit.stop(actor)
        assert sorted([await out.receive_message(), await out.receive_message()]) == ["one", "two"]


async def test_adapter_terminates_when_its_actor_terminates():
    async with ActorTestKit() as kit:
        seen: TestProbe[int] = kit.create_test_probe()
        actor = kit.spawn(owner(seen.ref), "owner")
        first, _ = await adapters_of(kit, actor)
        out: TestProbe[str] = kit.create_test_probe()
        w = kit.spawn(watcher(out.ref), "watcher")
        w.tell(WatchWith(actor, "actor"))
        w.tell(WatchWith(first, "adapter"))
        await out.expect_message("watching actor")
        await out.expect_message("watching adapter")
        await kit.stop(actor)
        got = sorted([await out.receive_message(), await out.receive_message()])
        assert got == ["actor", "adapter"]


@dataclass(frozen=True)
class Unwatch:
    ref: ActorRef[Any]


def unwatcher(to: ActorRef[str]) -> Behavior[WatchWith | Unwatch | str]:
    @Behaviors.receive
    def receive(
        ctx: ActorContext[WatchWith | Unwatch | str], msg: WatchWith | Unwatch | str
    ) -> Behavior[WatchWith | Unwatch | str]:
        match msg:
            case WatchWith(ref, message):
                ctx.watch_with(ref, message)
            case Unwatch(ref):
                ctx.unwatch(ref)
                to.tell("unwatched")
            case str():
                to.tell(msg)
        return Behaviors.same

    return receive


async def test_unwatch_of_one_adapter_keeps_the_other_watch():
    async with ActorTestKit() as kit:
        seen: TestProbe[int] = kit.create_test_probe()
        actor = kit.spawn(owner(seen.ref), "owner")
        first, second = await adapters_of(kit, actor)
        out: TestProbe[str] = kit.create_test_probe()
        w = kit.spawn(unwatcher(out.ref), "watcher")
        w.tell(WatchWith(first, "one"))
        w.tell(WatchWith(second, "two"))
        w.tell(Unwatch(first))
        await out.expect_message("unwatched")
        await kit.stop(actor)
        await out.expect_message("two")
        await out.expect_no_message(0.05)


async def test_watch_of_dead_letter_ref_terminates_at_once():
    async with ActorTestKit() as kit:
        out: TestProbe[str] = kit.create_test_probe()
        w = kit.spawn(watcher(out.ref), "watcher")
        gone = EmptyLocalActorRef(kit.system, f"{w.path}-gone", 42)
        w.tell(WatchWith(gone, "gone"))
        await out.expect_message("watching gone")
        await out.expect_message("gone")


# --- a watcher that stops leaves the books of what it watched (Pekko's unwatchWatchedActors) ---


@dataclass(frozen=True)
class WatchAll:
    actor: ActorRef[Any]
    adapter: ActorRef[Any]
    ask_ref: ActorRef[Any]


def watch_all() -> Behavior[WatchAll]:
    @Behaviors.receive
    def receive(ctx: ActorContext[WatchAll], msg: WatchAll) -> Behavior[WatchAll]:
        ctx.watch(msg.actor)
        ctx.watch(msg.adapter)
        ctx.watch(msg.ask_ref)
        return Behaviors.stopped()

    return receive


async def test_a_stopped_watcher_is_removed_from_what_it_watched():
    from ohra.cell import _cell_of  # pyright: ignore[reportPrivateUsage]
    from ohra.patterns import start_ask

    async with ActorTestKit() as kit:
        seen: TestProbe[int] = kit.create_test_probe()
        actor = kit.spawn(owner(seen.ref), "owner")
        first, _ = await adapters_of(kit, actor)
        held: list[ActorRef[int]] = []
        asked = kit.spawn(Behaviors.receive_message(lambda m: (held.append(m), Behaviors.same)[1]))
        fut = start_ask(asked, lambda r: r, 5.0, scheduler=kit.scheduler)
        await eventually(lambda: bool(held))
        w = kit.spawn(watch_all())
        w.tell(WatchAll(actor, first, held[0]))
        probe: TestProbe[Any] = kit.create_test_probe()
        await probe.expect_terminated(w)
        owner_cell = _cell_of(actor)
        await eventually(lambda: not owner_cell.watched_by)
        assert not held[0]._watchers  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType]
        fut.cancel()


async def test_a_watch_of_an_adapter_after_its_actor_stopped_confirms_it_existed():
    # Pekko's FunctionRef.addWatcher once stopped answers with existenceConfirmed = true
    from ohra import Signal, Terminated

    async with ActorTestKit() as kit:
        seen: TestProbe[int] = kit.create_test_probe()
        actor = kit.spawn(owner(seen.ref), "owner")
        first, _ = await adapters_of(kit, actor)
        await kit.stop(actor)
        got: TestProbe[Terminated] = kit.create_test_probe()

        @Behaviors.setup
        def watcher(ctx: ActorContext[object]) -> Behavior[object]:
            ctx.watch(first)

            def on_signal(_: ActorContext[object], sig: Signal) -> Behavior[object]:
                if isinstance(sig, Terminated):
                    got.ref.tell(sig)
                return Behaviors.same

            return Behaviors.receive_signal(on_signal)

        kit.spawn(watcher)
        terminated = await got.receive_message()
        assert terminated.ref == first
        assert terminated._existence_confirmed  # pyright: ignore[reportPrivateUsage]


async def test_a_function_ref_removed_as_its_actor_stops_keeps_its_own_dead_letters():
    # the actor stops with the removal still queued: the removed ref names itself, not its actor
    from ohra.cell import _cell_of  # pyright: ignore[reportPrivateUsage]

    async with ActorTestKit() as kit:
        seen: TestProbe[int] = kit.create_test_probe()
        actor = kit.spawn(owner(seen.ref), "owner")
        first, _ = await adapters_of(kit, actor)
        assert isinstance(first, FunctionRef)
        cell = _cell_of(actor)
        kit.system._root.stop_child(actor)  # pyright: ignore[reportPrivateUsage]
        cell.remove_function_ref(first)  # queued behind the stop
        await cell.done
        dead: TestProbe[DeadLetter] = kit.create_test_probe()
        kit.system.event_stream.tell(EventStream.Subscribe(DeadLetter, dead.ref))
        first.tell(7)
        await dead.expect_message(DeadLetter(7, first))
