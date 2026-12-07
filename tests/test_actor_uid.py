"""Actor uids, after Apache Pekko's ActorPathSpec and ActorRefSpec, the uid cases: ActorPath.scala
``uid``, ActorRef.scala ``equals`` (path and uid), ActorCell.scala ``newUid``."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

import pytest

from ohra import (
    ActorContext,
    ActorRef,
    ActorSystem,
    Behavior,
    Behaviors,
    Signal,
    SupervisorStrategy,
    Terminated,
)
from ohra.remote import RemoteRef
from ohra.testkit import ActorTestKit, TestProbe
from tests.util import eventually, free_port


async def test_every_actor_has_a_nonzero_uid():
    async with ActorTestKit() as kit:
        a = kit.spawn(Behaviors.ignore, "a")
        b = kit.spawn(Behaviors.ignore, "b")
        assert a.uid != 0
        assert b.uid != 0
        assert a.uid != b.uid


async def test_recreated_actor_has_a_new_uid_and_an_unequal_ref():
    async with ActorTestKit() as kit:
        first = kit.spawn(Behaviors.ignore, "a")
        await kit.stop(first)
        second = kit.spawn(Behaviors.ignore, "a")
        assert first.path == second.path
        assert first.uid != second.uid
        assert first != second


@dataclass(frozen=True)
class _Ping:
    fail: bool
    reply_to: ActorRef[str]


def _fragile() -> Behavior[_Ping]:
    @Behaviors.receive_message
    def receive(msg: _Ping) -> Behavior[_Ping]:
        if msg.fail:
            raise RuntimeError("boom")
        msg.reply_to.tell("pong")
        return Behaviors.same

    return receive


async def test_restart_keeps_uid():
    async with ActorTestKit() as kit:
        ref = kit.spawn(Behaviors.supervise(_fragile()).on_failure(SupervisorStrategy.restart()))
        probe: TestProbe[str] = kit.create_test_probe()
        uid = ref.uid
        ref.tell(_Ping(True, probe.ref))
        ref.tell(_Ping(False, probe.ref))
        await probe.expect_message("pong")
        assert ref.uid == uid


async def test_remote_refs_are_equal_by_path_and_uid():
    async with ActorSystem(Behaviors.ignore, "a", address=("127.0.0.1", free_port())) as system:
        remoting = system.remoting
        assert remoting is not None
        p = "ohra://b@127.0.0.1:1/user/x"
        assert RemoteRef(p, remoting, 7) == RemoteRef(p, remoting, 7)
        assert RemoteRef(p, remoting, 7) != RemoteRef(p, remoting, 8)
        assert RemoteRef(p, remoting, 7) != RemoteRef(p, remoting)
        assert len({RemoteRef(p, remoting, 7), RemoteRef(p, remoting, 7)}) == 1
        assert hash(RemoteRef(p, remoting, 7)) == hash(RemoteRef(p, remoting, 8))


async def test_actor_names_may_not_contain_a_hash():
    async with ActorTestKit() as kit:
        with pytest.raises(ValueError):
            kit.spawn(Behaviors.ignore, "a#1")


# --- final review: equality is path and uid across ref kinds, as Pekko's ActorRef.equals --------


async def test_a_local_ref_equals_a_dead_letter_ref_with_its_path_and_uid():
    from ohra.remote.remoting import EmptyLocalActorRef

    async with ActorTestKit() as kit:
        x = kit.spawn(Behaviors.ignore, "x")
        same = EmptyLocalActorRef(kit.system, x.path, x.uid)
        assert x == same and same == x
        assert hash(x) == hash(same)
        assert x != EmptyLocalActorRef(kit.system, x.path, x.uid + 1)
        assert x != EmptyLocalActorRef(kit.system, x.path)


async def test_a_watch_of_a_ref_to_no_actor_reports_it_never_existed():
    from ohra.remote.remoting import EmptyLocalActorRef
    from ohra.signals import existence_confirmed

    got: asyncio.Future[Terminated] = asyncio.get_running_loop().create_future()
    async with ActorTestKit() as kit:
        nobody = EmptyLocalActorRef[Any](kit.system, f"{kit.system.path}/nobody", 7)

        @Behaviors.setup
        def watcher(ctx: ActorContext[object]) -> Behavior[object]:
            ctx.watch(nobody)

            def on_signal(_: ActorContext[object], sig: Signal) -> Behavior[object]:
                if isinstance(sig, Terminated):
                    got.set_result(sig)
                return Behaviors.same

            return Behaviors.receive_message(lambda _: Behaviors.same).receive_signal(on_signal)

        kit.spawn(watcher, "watcher")
        assert not existence_confirmed(await asyncio.wait_for(got, 1))


async def test_ownerless_function_refs_compare_by_identity():
    from ohra.ref import FunctionRef

    a: FunctionRef[int] = FunctionRef("p", lambda _n: None)
    b: FunctionRef[int] = FunctionRef("p", lambda _n: None)
    assert a != b
    assert len({a, b}) == 2


async def test_the_system_is_its_guardian():
    seen: list[ActorRef[None]] = []

    @Behaviors.setup
    def guardian(ctx: ActorContext[None]) -> Behavior[None]:
        seen.append(ctx.self)
        return Behaviors.ignore

    async with ActorSystem(guardian, "g", address=("127.0.0.1", free_port())) as system:
        await eventually(lambda: bool(seen))
        assert system.uid != 0
        assert system.uid == seen[0].uid
        assert system == seen[0]
        assert system.remoting is not None
        assert system.remoting.ref_path(system) == f"{system.path}#{system.uid}"
