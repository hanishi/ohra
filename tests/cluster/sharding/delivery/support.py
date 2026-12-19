"""Apache Pekko's ``TestShardingProducer`` (ReliableDeliveryShardingSpec.scala) and the one-node
cluster the spec joins first, which the sharding delivery tests share. Test modules import it as
a module (``from . import support``), so pytest never collects its ``Test*`` names."""

from __future__ import annotations

from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from typing import Any, Final

from ohra import (
    ActorContext,
    ActorRef,
    ActorSystem,
    Behavior,
    Behaviors,
    ShardingEnvelope,
    ShardingProducerController,
    TimerScheduler,
)
from ohra.testkit import TestKitSettings, TestProbe

from ....delivery.support import Job
from ....util import eventually, free_port
from ...test_cluster import all_up
from ...test_cluster_sharding import node


@dataclass
class Node:
    """What the spec uses of Pekko's ``ScalaTestWithActorTestKit``, on a cluster node."""

    system: ActorSystem[Any]
    settings: TestKitSettings = field(default_factory=TestKitSettings)

    def spawn[T](self, behavior: Behavior[T], name: str | None = None) -> ActorRef[T]:
        root = self.system._root  # pyright: ignore[reportPrivateUsage]
        return root.spawn_child(behavior, name, None).ref

    def create_test_probe[M](self) -> TestProbe[M]:  # pyright: ignore[reportInvalidTypeVarUse]
        return TestProbe[M](self)

    async def stop(self, ref: ActorRef[Any]) -> None:
        """Stop an actor ``spawn`` started and wait until it has stopped."""
        self.system._root.stop_child(ref)  # pyright: ignore[reportPrivateUsage]
        await TestProbe[Any](self).expect_terminated(ref)


async def single_node(stack: AsyncExitStack) -> Node:
    """Pekko's "join cluster": a node that joins itself, up once the block returns."""
    port = free_port()
    system = await stack.enter_async_context(node(port, [port]))
    await eventually(lambda: all_up(system, 1), timeout=5)
    return Node(system)


@dataclass(frozen=True, slots=True)
class _Tick:
    pass


_TICK: Final = _Tick()


class TestShardingProducer:
    """Pekko's ``TestShardingProducer``: a fast producer, sending ``Job("msg-n")`` to
    ``entity-{n % 3}`` on the first 20 ms tick after each ``RequestNext``."""

    @dataclass(frozen=True, slots=True)
    class RequestNext:
        send_to_ref: ActorRef[ShardingEnvelope[Job]]

    type Command = TestShardingProducer.RequestNext | _Tick

    @staticmethod
    def apply(
        producer_controller: ActorRef[ShardingProducerController.Start[Job]],
    ) -> Behavior[TestShardingProducer.Command]:
        @Behaviors.setup
        def setup(
            ctx: ActorContext[TestShardingProducer.Command],
        ) -> Behavior[TestShardingProducer.Command]:
            def adapt(
                req: ShardingProducerController.RequestNext[Job],
            ) -> TestShardingProducer.Command:
                return TestShardingProducer.RequestNext(req.send_next_to)

            producer_controller.tell(ShardingProducerController.Start(ctx.message_adapter(adapt)))

            # simulate fast producer
            def with_timers(
                timers: TimerScheduler[TestShardingProducer.Command],
            ) -> Behavior[TestShardingProducer.Command]:
                timers.start_timer_with_fixed_delay(_TICK, _TICK, 0.020)
                return _idle(0)

            return Behaviors.with_timers(with_timers)

        return setup


def _idle(n: int) -> Behavior[TestShardingProducer.Command]:
    @Behaviors.receive_message
    def on_message(msg: TestShardingProducer.Command) -> Behavior[TestShardingProducer.Command]:
        match msg:
            case _Tick():
                return Behaviors.same
            case TestShardingProducer.RequestNext(send_to):
                return _active(n + 1, send_to)

    return on_message


def _active(
    n: int, send_to: ActorRef[ShardingEnvelope[Job]]
) -> Behavior[TestShardingProducer.Command]:
    @Behaviors.receive
    def on_message(
        ctx: ActorContext[TestShardingProducer.Command], msg: TestShardingProducer.Command
    ) -> Behavior[TestShardingProducer.Command]:
        match msg:
            case _Tick():
                payload = f"msg-{n}"
                entity_id = f"entity-{n % 3}"
                ctx.log.info("sent %s to %s", payload, entity_id)
                send_to.tell(ShardingEnvelope(entity_id, Job(payload)))
                return _idle(n)
            case TestShardingProducer.RequestNext():
                # already active
                return Behaviors.same

    return on_message
