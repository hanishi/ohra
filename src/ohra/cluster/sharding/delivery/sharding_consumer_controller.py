"""Apache Pekko's ``ShardingConsumerController`` (ShardingConsumerController.scala) and its actor,
ShardingConsumerControllerImpl.scala.

The behavior of a sharded entity that consumes from ``ShardingProducerController``s. It spawns
the consumer as its child ``consumer``, which sends it ``ConsumerController.Start``; until then
the messages that arrive are stashed, up to ``buffer_size``. Then it spawns one
``ConsumerController`` per producer id, each delivering to the consumer. When a producer's
controller terminates, its consumer controller delivers what it has and stops, and messages for
that producer id wait until it has stopped; when the consumer terminates, so does the entity."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, cast

from ....behavior import Behavior, Behaviors, StashBuffer
from ....delivery import consumer_controller as cc_module
from ....delivery.consumer_controller import ConsumerController
from ....ref import ActorRef
from ....signals import Signal, Terminated
from ..shard import _child_name  # pyright: ignore[reportPrivateUsage]

if TYPE_CHECKING:
    from ....context import ActorContext


class ShardingConsumerController:
    @dataclass(frozen=True, slots=True)
    class Settings:
        """Pekko's ``pekko.reliable-delivery.sharding.consumer-controller``: how many messages
        are stashed until the consumer has sent ``Start``, and the settings of each
        ``ConsumerController``."""

        buffer_size: int = 1000
        consumer_controller_settings: ConsumerController.Settings = field(
            default_factory=ConsumerController.Settings
        )

    @staticmethod
    def apply[A, B](
        consumer_behavior: Callable[[ActorRef[ConsumerController.Start[A]]], Behavior[B]],
        settings: ShardingConsumerController.Settings | None = None,
    ) -> Behavior[ConsumerController.SequencedMessage[A]]:
        """The behavior of the entity to initialize in ``ClusterSharding``. It will manage the
        lifecycle and message delivery to the destination consumer actor, which
        ``consumer_behavior`` creates from the ref to send ``Start`` to. Pekko's ``apply`` and
        ``withSettings`` in one."""
        behavior = _sharding_consumer_controller(
            consumer_behavior, settings or ShardingConsumerController.Settings()
        )
        return cast(Behavior[ConsumerController.SequencedMessage[A]], behavior)  # Pekko's narrow


_enforce_local_consumer = cc_module._enforce_local_consumer  # pyright: ignore[reportPrivateUsage]

type _Command = ConsumerController.Command[Any]


def _sharding_consumer_controller(
    consumer_behavior: Callable[[ActorRef[Any]], Behavior[Any]],
    settings: ShardingConsumerController.Settings,
) -> Behavior[_Command]:
    """Pekko's ``ShardingConsumerControllerImpl.apply``."""

    @Behaviors.setup
    def setup(ctx: ActorContext[_Command]) -> Behavior[_Command]:
        consumer = ctx.spawn(consumer_behavior(ctx.self), "consumer")
        ctx.watch(consumer)
        return _wait_for_start(ctx, settings, consumer)

    return setup


def _wait_for_start(
    ctx: ActorContext[_Command],
    settings: ShardingConsumerController.Settings,
    consumer: ActorRef[Any],
) -> Behavior[_Command]:
    def with_stash(stash_buffer: StashBuffer[_Command]) -> Behavior[_Command]:
        def on_message(ctx: ActorContext[_Command], msg: _Command) -> Behavior[_Command]:
            match msg:
                case ConsumerController.Start(deliver_to):
                    _enforce_local_consumer(deliver_to)
                    ctx.unwatch(consumer)
                    ctx.watch(deliver_to)
                    return stash_buffer.unstash_all(
                        _active(ctx, deliver_to, settings, {}, {}, stash_buffer, frozenset())
                    )
                case other:
                    stash_buffer.stash(other)
                    return Behaviors.same

        def on_signal(ctx: ActorContext[_Command], signal: Signal) -> Behavior[_Command]:
            match signal:
                case Terminated(ref) if ref == consumer:
                    ctx.log.debug("Consumer terminated before initialized.")
                    return Behaviors.stopped()
                case _:
                    return Behaviors.unhandled

        return Behaviors.receive(on_message).receive_signal(on_signal)

    return Behaviors.with_stash(settings.buffer_size, with_stash)


def _active(
    ctx: ActorContext[_Command],
    deliver_to: ActorRef[ConsumerController.Delivery[Any]],
    settings: ShardingConsumerController.Settings,
    # ProducerController -> producerId
    producer_controllers: Mapping[ActorRef[Any], str],
    # producerId -> ConsumerController
    consumer_controllers: Mapping[str, ActorRef[_Command]],
    # Unlike Apache Pekko: the stash and the producerIds whose ConsumerController was told
    # DeliverThenStop. Pekko still sends such a producerId's messages to that ConsumerController,
    # so those of a producer controller recreated under the producerId are lost when it stops.
    # Here they wait until it has stopped, then start a new one; a resend of one already held,
    # or one past buffer_size, is dropped, as reliable delivery resends it.
    stash_buffer: StashBuffer[_Command],
    stopping: frozenset[str],
) -> Behavior[_Command]:
    """Pekko's ``ShardingConsumerControllerImpl.active``."""

    def on_message(ctx: ActorContext[_Command], msg: _Command) -> Behavior[_Command]:
        match msg:
            case ConsumerController.SequencedMessage() as seq_msg if (
                seq_msg.producer_id in stopping
            ):
                held: list[_Command] = []
                stash_buffer.foreach(held.append)
                if any(  # a resend: from the same producer controller, with the same seqNr
                    isinstance(m, ConsumerController.SequencedMessage)
                    and m.producer_controller == seq_msg.producer_controller
                    and m.seq_nr == seq_msg.seq_nr
                    for m in held
                ):
                    ctx.log.debug(
                        "Received duplicate SequencedMessage seqNr [%s] while held.",
                        seq_msg.seq_nr,
                    )
                elif stash_buffer.is_full:
                    # as the ConsumerController's full stash: it is resent
                    ctx.log.debug(
                        "Received SequencedMessage seqNr [%s], discarding message because "
                        "buffer is full.",
                        seq_msg.seq_nr,
                    )
                else:
                    stash_buffer.stash(seq_msg)
                return Behaviors.same
            case ConsumerController.SequencedMessage() as seq_msg:

                def updated_producer_controllers() -> Mapping[ActorRef[Any], str]:
                    if seq_msg.producer_controller in producer_controllers:
                        return producer_controllers
                    ctx.watch(seq_msg.producer_controller)
                    return {
                        **producer_controllers,
                        seq_msg.producer_controller: seq_msg.producer_id,
                    }

                c = consumer_controllers.get(seq_msg.producer_id)
                if c is not None:
                    c.tell(seq_msg)
                    return _active(
                        ctx,
                        deliver_to,
                        settings,
                        updated_producer_controllers(),
                        consumer_controllers,
                        stash_buffer,
                        stopping,
                    )
                ctx.log.debug(
                    "Starting ConsumerController for producerId [%s].", seq_msg.producer_id
                )
                behavior: Behavior[_Command] = ConsumerController.apply(
                    None, settings.consumer_controller_settings
                )
                cc = ctx.spawn(behavior, f"consumerController-{_child_name(seq_msg.producer_id)}")
                ctx.watch(cc)
                cc.tell(ConsumerController.Start(deliver_to))
                cc.tell(seq_msg)
                return _active(
                    ctx,
                    deliver_to,
                    settings,
                    updated_producer_controllers(),
                    {**consumer_controllers, seq_msg.producer_id: cc},
                    stash_buffer,
                    stopping,
                )
            case _:  # receiveMessagePartial
                return Behaviors.unhandled

    def on_signal(ctx: ActorContext[_Command], signal: Signal) -> Behavior[_Command]:
        match signal:
            case Terminated(ref) if ref == deliver_to:
                ctx.log.debug("Consumer terminated.")
                return Behaviors.stopped()
            case Terminated(ref):
                producer_id = producer_controllers.get(ref)
                if producer_id is not None:
                    ctx.log.debug(
                        "ProducerController for producerId [%s] terminated.", producer_id
                    )
                    new_controllers = {p: i for p, i in producer_controllers.items() if p != ref}
                    cc = consumer_controllers.get(producer_id)
                    new_stopping = stopping
                    if cc is not None:
                        cc.tell(ConsumerController.DeliverThenStop())
                        new_stopping = stopping | {producer_id}
                    return _active(
                        ctx,
                        deliver_to,
                        settings,
                        new_controllers,
                        consumer_controllers,
                        stash_buffer,
                        new_stopping,
                    )
                for producer_id, cc in consumer_controllers.items():
                    if ref == cc:
                        ctx.log.debug(
                            "ConsumerController for producerId [%s] terminated.", producer_id
                        )
                        new_consumers = {
                            i: c for i, c in consumer_controllers.items() if i != producer_id
                        }
                        # the producerId's messages that waited for it to stop
                        return stash_buffer.unstash_all(
                            _active(
                                ctx,
                                deliver_to,
                                settings,
                                producer_controllers,
                                new_consumers,
                                stash_buffer,
                                stopping - {producer_id},
                            )
                        )
                ctx.log.debug("Unknown %s terminated.", ref)
                return Behaviors.same
            case _:
                return Behaviors.unhandled

    return Behaviors.receive(on_message).receive_signal(on_signal)
