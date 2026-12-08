"""Apache Pekko's typed pub-sub ``Topic`` (Topic.scala) and its actor, TopicImpl.scala.

The topic actor keeps a local set of subscribers, whenever that is non-empty it registers itself
for a topic service key, and when it becomes empty again it deregisters from the service key.
Published messages go to all currently known topics registered for the topic service key and the
individual topic instances then broadcast the message to all local subscribers. This achieves
deduplication for nodes with multiple subscribers and avoids sending to nodes without any
subscribers."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, cast

from ..behavior import Behavior, Behaviors
from ..context import ActorContext
from ..receptionist import Deregister, Listing, Receptionist, Register, ServiceKey
from ..receptionist import Subscribe as ReceptionistSubscribe
from ..ref import ActorRef
from ..remote.serialization import OversizedPayloadError, SerializationError, remotable

_TRACE = 5  # Pekko's trace level, below DEBUG: logged only when a handler asks for level 5


class Topic:
    """A pub-sub topic: spawn ``Topic.apply("name")`` on each node that publishes or subscribes,
    then send it ``Topic.Subscribe``, ``Topic.Publish`` and the rest. A published message reaches
    every subscriber of the topic, on any node, once."""

    @dataclass(frozen=True, slots=True)
    class Publish[T]:
        """Publish ``message`` to every subscriber of the topic, here and on the other nodes."""

        message: T

        def __post_init__(self) -> None:
            if self.message is None:
                raise ValueError("[None] is not an allowed message")

    @dataclass(frozen=True, slots=True)
    class Subscribe[T]:
        """Subscribe ``subscriber``; it is watched, and removed when it stops."""

        subscriber: ActorRef[T]

    @dataclass(frozen=True, slots=True)
    class Unsubscribe[T]:
        subscriber: ActorRef[T]

    @dataclass(frozen=True, slots=True)
    class TopicStats:
        """``local_subscriber_count``: this instance's subscribers; ``topic_instance_count``: the
        instances, on any node, with subscribers, as this one last saw them."""

        local_subscriber_count: int
        topic_instance_count: int

    @dataclass(frozen=True, slots=True)
    class GetTopicStats[T]:
        reply_to: ActorRef[Topic.TopicStats]

    type Command[T] = (
        Topic.Publish[T] | Topic.Subscribe[T] | Topic.Unsubscribe[T] | Topic.GetTopicStats[T]
    )

    @staticmethod
    def apply[T](topic_name: str) -> Behavior[Topic.Command[T]]:
        """The topic ``topic_name``; ``T`` comes from the annotation the behavior is assigned
        to."""
        return cast(Behavior[Topic.Command[T]], _topic(topic_name, None))

    @staticmethod
    def create[T](message_class: type[T], topic_name: str) -> Behavior[Topic.Command[T]]:
        """The topic ``topic_name`` for messages of ``message_class``, which names ``T``."""
        return cast(Behavior[Topic.Command[T]], _topic(topic_name, message_class))


@remotable
@dataclass(frozen=True)
class _TopicServiceKey(ServiceKey[Any]):
    """The key a topic registers under. Pekko's is a ``ServiceKey[TopicImpl.Command[T]]``, whose
    type name keeps it apart from a user's key of the same id; ohra's key has no type name, so the
    class does: dataclass equality compares classes."""


@dataclass(frozen=True, slots=True)
class _TopicInstancesUpdated:
    topics: frozenset[ActorRef[Any]]


@remotable  # the one message that crosses nodes, as Pekko serializes only MessagePublished
@dataclass(frozen=True, slots=True)
class _MessagePublished:
    message: Any


@dataclass(frozen=True, slots=True)
class _SubscriberTerminated:
    subscriber: ActorRef[Any]


type _Msg = Topic.Command[Any] | _TopicInstancesUpdated | _MessagePublished | _SubscriberTerminated


def _topic(topic_name: str, message_class: type[Any] | None) -> Behavior[_Msg]:
    @Behaviors.setup
    def setup(ctx: ActorContext[_Msg]) -> Behavior[_Msg]:
        topic_service_key = _TopicServiceKey(topic_name)
        if message_class is None:  # no ClassTag: apply's T is static only
            ctx.log.debug("Starting up pub-sub topic [%s]", topic_name)
        else:
            ctx.log.debug(
                "Starting up pub-sub topic [%s] for messages of type [%s]",
                topic_name,
                message_class.__qualname__,
            )
        receptionist = Receptionist(ctx.system).ref

        def adapt(listing: Listing[Any]) -> _Msg:
            return _TopicInstancesUpdated(listing.service_instances)

        receptionist_adapter = ctx.message_adapter(adapt)
        receptionist.tell(ReceptionistSubscribe(topic_service_key, receptionist_adapter))

        def topic(
            topic_instances: frozenset[ActorRef[Any]], local_subscribers: frozenset[ActorRef[Any]]
        ) -> Behavior[_Msg]:
            @Behaviors.receive
            def on_message(ctx: ActorContext[_Msg], msg: _Msg) -> Behavior[_Msg]:
                match msg:
                    case Topic.Publish(message):
                        if not topic_instances:
                            if not local_subscribers:
                                ctx.log.log(
                                    _TRACE,
                                    "Publishing message of type [%s] but no subscribers, dropping",
                                    type(msg).__qualname__,
                                )
                                ctx.system.dropped(message, "No topic subscribers known", ctx.self)
                            else:
                                ctx.log.log(
                                    _TRACE,
                                    "Publishing message of type [%s] to local subscribers only "
                                    "(topic listing not seen yet)",
                                    type(msg).__qualname__,
                                )
                                for subscriber in local_subscribers:
                                    subscriber.tell(message)
                        else:
                            ctx.log.log(
                                _TRACE, "Publishing message of type [%s]", type(msg).__qualname__
                            )
                            pub = _MessagePublished(message)
                            for instance in topic_instances:
                                try:
                                    instance.tell(pub)
                                except OversizedPayloadError as e:  # as Artery's Encoder
                                    name = type(message).__qualname__
                                    reason = (
                                        f"Discarding oversized payload sent to {instance}: max "
                                        f"allowed size {e.limit} bytes. Message type [{name}]."
                                    )
                                    ctx.log.error(
                                        "Failed to serialize oversized message [%s].",
                                        name,
                                        exc_info=True,
                                    )
                                    ctx.system.dropped(pub, reason, instance)
                                except SerializationError:  # Artery logs and drops it
                                    ctx.log.error(
                                        "Failed to serialize message [%s].",
                                        type(message).__qualname__,
                                        exc_info=True,
                                    )
                        return Behaviors.same
                    case _MessagePublished(message):
                        ctx.log.log(
                            _TRACE, "Message of type [%s] published", type(message).__qualname__
                        )
                        for subscriber in local_subscribers:
                            subscriber.tell(message)
                        return Behaviors.same
                    case Topic.Subscribe(subscriber):
                        if subscriber not in local_subscribers:
                            ctx.watch_with(subscriber, _SubscriberTerminated(subscriber))
                            if not local_subscribers:
                                ctx.log.debug(
                                    "Local subscriber [%s] added, went from no subscribers to "
                                    "one, subscribing to receptionist",
                                    subscriber,
                                )
                                # we went from no subscribers to one, register to the receptionist
                                receptionist.tell(Register(topic_service_key, ctx.self))
                            else:
                                ctx.log.debug("Local subscriber [%s] added", subscriber)
                            return topic(topic_instances, local_subscribers | {subscriber})
                        ctx.log.debug(
                            "Local subscriber [%s] already subscribed, ignoring Subscribe command",
                            subscriber,
                        )
                        return Behaviors.same
                    case Topic.Unsubscribe(subscriber):
                        ctx.unwatch(subscriber)
                        remaining = local_subscribers - {subscriber}
                        if not remaining:
                            ctx.log.debug(
                                "Last local subscriber [%s] unsubscribed, deregistering from "
                                "receptionist",
                                subscriber,
                            )
                            # that was the lost subscriber, deregister from the receptionist
                            receptionist.tell(Deregister(topic_service_key, ctx.self))
                        else:
                            ctx.log.debug("Local subscriber [%s] unsubscribed", subscriber)
                        return topic(topic_instances, remaining)
                    case _SubscriberTerminated(subscriber):
                        remaining = local_subscribers - {subscriber}
                        if not remaining:
                            ctx.log.debug(
                                "Last local subscriber [%s] terminated, deregistering from "
                                "receptionist",
                                subscriber,
                            )
                            # that was the last subscriber, deregister from the receptionist
                            receptionist.tell(Deregister(topic_service_key, ctx.self))
                        else:
                            ctx.log.debug(
                                "Local subscriber [%s] terminated, removing from subscriber list",
                                subscriber,
                            )
                        return topic(topic_instances, remaining)
                    case _TopicInstancesUpdated(new_topics):
                        ctx.log.debug("Topic list updated [%s]", new_topics)
                        return topic(new_topics, local_subscribers)
                    case Topic.GetTopicStats(reply_to):
                        reply_to.tell(
                            Topic.TopicStats(len(local_subscribers), len(topic_instances))
                        )
                        return Behaviors.same

            return on_message

        return topic(frozenset(), frozenset())

    return setup
