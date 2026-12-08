"""Apache Pekko stream-typed's ``PubSub`` (PubSub.scala): sources and sinks to integrate
``Topic`` with streams, allowing for local or distributed publishing and subscribing of elements
through a stream."""

from __future__ import annotations

from ..pubsub import Topic
from ..ref import ActorRef
from .actor_source import ActorSource, OverflowStrategy
from .dsl import NOT_USED, NotUsed, Sink, Source


class PubSub:
    """Pekko's stream-typed ``PubSub``."""

    @staticmethod
    def source[T](
        topic_actor: ActorRef[Topic.Command[T]],
        buffer_size: int,
        overflow_strategy: OverflowStrategy,
    ) -> Source[T, NotUsed]:
        """A source that subscribes to ``topic_actor`` and streams the messages published to it.
        It can be materialized many times; each stream gets the messages published once the topic
        has its subscription and, where other instances are listed, once the receptionist lists
        this one. ``topic_actor`` is the topic instance on this node: told to one on another
        node, ``Topic.Subscribe``, which is not ``@remotable``, makes ``run`` raise
        ``SerializationError``.

        Backpressure from the running stream cannot reach the topic: while the stream
        backpressures, published messages are buffered up to ``buffer_size``, and when that is
        hit ``overflow_strategy`` decides what happens. ``OverflowStrategy.backpressure`` cannot
        be used."""

        def no_completion(_: T) -> bool:  # Pekko's PartialFunction.empty
            return False

        def no_failure(_: T) -> BaseException | None:  # Pekko's PartialFunction.empty
            return None

        def subscribe(ref: ActorRef[T]) -> NotUsed:
            topic_actor.tell(Topic.Subscribe(ref))
            return NOT_USED

        return ActorSource.actor_ref(
            no_completion, no_failure, buffer_size, overflow_strategy
        ).map_materialized_value(subscribe)

    @staticmethod
    def sink[T](topic_actor: ActorRef[Topic.Command[T]]) -> Sink[T, NotUsed]:
        """A sink that publishes each message to ``topic_actor``. There is no backpressure from the
        topic, so take care not to publish messages faster than the subscribers can handle them.
        If the topic has no subscribers when a message is published, or the topic actor is
        stopped, the message is dropped or a dead letter. ``topic_actor`` is the topic instance on
        this node. A ``None`` element fails the stream, as ``Topic.Publish(None)`` raises, and so
        does the first element for a topic on another node, as ``Topic.Publish`` is not
        ``@remotable``; nothing reports it, as the materialized value is ``NOT_USED``."""

        def publish(message: T) -> None:
            topic_actor.tell(Topic.Publish(message))

        return Sink.foreach(publish).map_materialized_value(lambda _: NOT_USED)
