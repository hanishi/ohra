"""PubSub.source and PubSub.sink, after Apache Pekko stream-typed's PubSubSpec: a source
subscribes each run's stage actor to the topic, and leaves it when the stream ends; a sink
publishes every element."""

from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack

import pytest

from ohra import ActorRef, SerializationError, Topic
from ohra.stream import (
    DONE,
    NOT_USED,
    BufferOverflowError,
    Keep,
    OverflowStrategy,
    PubSub,
    Sink,
    Source,
)
from ohra.testkit import ActorTestKit, TestProbe

from ..cluster.receptionist.test_cluster_receptionist_spec import cluster_of_two, spawn
from ..test_topic import await_stats


async def test_the_source_emits_messages_from_the_topic():
    async with ActorTestKit() as kit:
        topic: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("my-topic-1"))
        mat, queue = (
            PubSub.source(topic, 100, OverflowStrategy.fail)
            .to_mat(Sink.queue(), Keep.both)
            .run(kit.system)
        )
        assert mat is NOT_USED
        # wait until subscription has been seen
        await await_stats(kit, topic, local=1)

        topic.tell(Topic.Publish("published"))
        assert await queue.pull() == "published"
        queue.cancel()


async def test_the_sink_publishes_messages():
    async with ActorTestKit() as kit:
        topic: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("my-topic-2"))
        subscriber: TestProbe[str] = kit.create_test_probe()
        topic.tell(Topic.Subscribe(subscriber.ref))
        # wait until subscription has been seen
        await await_stats(kit, topic, local=1)

        assert Source.single("published").run_with(PubSub.sink(topic), kit.system) is NOT_USED
        await subscriber.expect_message("published")


async def test_a_cancelled_source_leaves_the_topic():
    async with ActorTestKit() as kit:
        topic: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("cancelled"))
        queue = PubSub.source(topic, 10, OverflowStrategy.fail).run_with(Sink.queue(), kit.system)
        await await_stats(kit, topic, local=1)

        queue.cancel()
        # the topic watches the stage actor, which stops with the stream
        await await_stats(kit, topic, local=0)


async def test_each_materialization_subscribes():
    async with ActorTestKit() as kit:
        topic: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("twice"))
        source = PubSub.source(topic, 10, OverflowStrategy.fail)
        first = source.run_with(Sink.queue(), kit.system)
        await await_stats(kit, topic, local=1)
        topic.tell(Topic.Publish("one"))
        assert await first.pull() == "one"

        second = source.run_with(Sink.queue(), kit.system)
        await await_stats(kit, topic, local=2)
        topic.tell(Topic.Publish("two"))
        assert await first.pull() == "two"
        assert await second.pull() == "two"  # not "one", published before it started
        first.cancel()
        second.cancel()


async def test_the_source_refuses_backpressure():
    async with ActorTestKit() as kit:
        topic: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("backpressure"))
        with pytest.raises(ValueError, match="Backpressure overflowStrategy not supported"):
            PubSub.source(topic, 10, OverflowStrategy.backpressure)


async def test_a_source_failed_by_overflow_leaves_the_topic():
    async with ActorTestKit() as kit:
        topic: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("overflow"))
        queue = PubSub.source(topic, 1, OverflowStrategy.fail).run_with(Sink.queue(), kit.system)
        await await_stats(kit, topic, local=1)

        for message in ("a", "b", "c"):
            topic.tell(Topic.Publish(message))
        await await_stats(kit, topic, local=0)
        with pytest.raises(BufferOverflowError):
            await queue.pull()


async def test_a_none_element_ends_the_sink_stream():
    async with ActorTestKit() as kit:
        topic: ActorRef[Topic.Command[str | None]] = kit.spawn(Topic.apply("none"))
        subscriber: TestProbe[str | None] = kit.create_test_probe()
        topic.tell(Topic.Subscribe(subscriber.ref))
        await await_stats(kit, topic, local=1)

        done = (
            Source.from_iterable(["x", None, "y"])
            .watch_termination(Keep.right)
            .to_mat(PubSub.sink(topic), Keep.left)
            .run(kit.system)
        )
        await subscriber.expect_message("x")
        # Topic.Publish(None) raises, as Pekko's on null: the sink fails and cancels upstream
        assert await done is DONE
        topic.tell(Topic.Publish("after"))
        await subscriber.expect_message("after")  # "y" was never published


async def test_a_source_on_a_topic_on_another_node_raises():
    async with AsyncExitStack() as stack:
        first, second = await cluster_of_two(stack)
        topic: ActorRef[Topic.Command[str]] = spawn(second, Topic.create(str, "far"), "FarTopic")
        assert first.remoting is not None and second.remoting is not None
        far = first.remoting.resolve(second.remoting.ref_path(topic))

        # Topic.Subscribe is not @remotable: the topic is meant to be the local instance
        with pytest.raises(SerializationError, match="Topic.Subscribe"):
            PubSub.source(far, 10, OverflowStrategy.fail).run_with(Sink.queue(), first)


async def test_a_sink_on_a_topic_on_another_node_ends_its_stream():
    async with AsyncExitStack() as stack:
        first, second = await cluster_of_two(stack)
        topic: ActorRef[Topic.Command[str]] = spawn(second, Topic.create(str, "far"), "FarTopic")
        assert first.remoting is not None and second.remoting is not None
        far = first.remoting.resolve(second.remoting.ref_path(topic))

        # Topic.Publish is not @remotable: the first element fails the sink, upstream sees a
        # cancel; the upstream never ends by itself, so only that failure ends the stream
        done = (
            Source.repeat("x")
            .watch_termination(Keep.right)
            .to_mat(PubSub.sink(far), Keep.left)
            .run(first)
        )
        async with asyncio.timeout(5):
            assert await done is DONE
