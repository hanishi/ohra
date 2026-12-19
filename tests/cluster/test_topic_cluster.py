"""Apache Pekko's typed pub-sub ``Topic`` across a cluster, ported from cluster-typed's PubSubSpec:
three nodes in one process. The spec's dc1/dc2 config is dropped: ohra has one data center."""

from __future__ import annotations

import logging
from contextlib import AsyncExitStack
from dataclasses import dataclass
from functools import partial
from typing import Any
from unittest.mock import patch

import pytest

from ohra import ActorRef, ActorSystem, Behaviors, RemoteRef, Topic, remotable
from ohra.eventstream import Dropped, EventStream
from ohra.receptionist import Find, Listing, Receptionist, Register, ServiceKey
from ohra.remote import remoting as remoting_module
from ohra.testkit import TestProbe

from ..util import free_port
from .receptionist.test_cluster_receptionist_spec import (
    cluster_of_two,
    join,
    new_system,
    probe,
    spawn,
    up_count,
)


@remotable
@dataclass(frozen=True)
class Message:
    msg: str


def assert_logged(caplog: pytest.LogCaptureFixture, text: str) -> None:
    assert text in caplog.text


def assert_up(system: ActorSystem[Any], n: int) -> None:
    assert up_count(system) == n


async def await_instances(system: ActorSystem[Any], topic: ActorRef[Any], n: int) -> None:
    stats: TestProbe[Topic.TopicStats] = probe(system)

    async def check() -> None:
        topic.tell(Topic.GetTopicStats(stats.ref))
        assert (await stats.receive_message()).topic_instance_count == n

    await stats.await_assert(check, 10)


async def test_a_topic_publishes_to_every_node_with_subscribers():
    async with AsyncExitStack() as stack:
        # be able to form
        first, second, third = [
            await stack.enter_async_context(new_system(free_port())) for _ in range(3)
        ]
        for system in (first, second, third):
            join(system, first)
        for system in (first, second, third):
            await probe(system).await_assert(partial(assert_up, system, 3), 10)

        # start a topic on each node
        topic = {
            s: spawn(s, Topic.create(Message, "animals"), "AnimalsTopic")
            for s in (first, second, third)
        }
        topic_probe: dict[ActorSystem[Any], TestProbe[Message]] = {
            s: probe(s) for s in (first, second, third)
        }
        for s in (first, second, third):
            topic[s].tell(Topic.Subscribe(topic_probe[s].ref))
        other_topic_probe: dict[ActorSystem[Any], TestProbe[Message]] = {}
        for s in (second, third):
            other_topic = spawn(s, Topic.create(Message, "other"))
            other_topic_probe[s] = probe(s)
            other_topic.tell(Topic.Subscribe(other_topic_probe[s].ref))

        # see nodes with subscribers registered
        for s in (first, second, third):
            await await_instances(s, topic[s], 3)

        # publish to all nodes
        topic[first].tell(Topic.Publish(Message("monkey")))
        for s in (first, second, third):
            await topic_probe[s].expect_message(Message("monkey"))
        for s in (second, third):
            # check that messages are not leaking between topics
            await other_topic_probe[s].expect_no_message()

        # not publish to unsubscribed
        topic[first].tell(Topic.Unsubscribe(topic_probe[first].ref))
        # unsubscribe does not need to be gossiped before it is effective
        await await_instances(first, topic[first], 2)
        # but it needs to reach the topic
        await await_instances(third, topic[third], 2)

        topic[third].tell(Topic.Publish(Message("donkey")))
        for s in (second, third):
            await topic_probe[s].expect_message(Message("donkey"))
        await topic_probe[first].expect_no_message()


async def await_stats(system: ActorSystem[Any], topic: ActorRef[Any], local: int, n: int) -> None:
    stats: TestProbe[Topic.TopicStats] = probe(system)

    async def check() -> None:
        topic.tell(Topic.GetTopicStats(stats.ref))
        assert await stats.receive_message() == Topic.TopicStats(local, n)

    await stats.await_assert(check, 10)


async def test_a_subscriber_on_another_node_is_removed_when_it_stops():
    async with AsyncExitStack() as stack:
        first, second = await cluster_of_two(stack)
        topic = spawn(first, Topic.create(str, "remote"), "RemoteTopic")
        subscriber = spawn(second, Behaviors.ignore, "subscriber")
        assert first.remoting is not None and second.remoting is not None
        remote = first.remoting.resolve(second.remoting.ref_path(subscriber))
        assert isinstance(remote, RemoteRef)
        topic.tell(Topic.Subscribe(remote))
        await await_stats(first, topic, 1, 1)

        second._root.stop_child(subscriber)  # pyright: ignore[reportPrivateUsage]
        await await_stats(first, topic, 0, 0)


@dataclass(frozen=True)
class Plain:  # not @remotable: it cannot cross nodes
    msg: str


async def test_a_message_that_cannot_cross_nodes_is_logged_and_kept_on_its_node(
    caplog: pytest.LogCaptureFixture,
):
    async with AsyncExitStack() as stack:
        first, second = await cluster_of_two(stack)
        topic = {s: spawn(s, Topic.create(Plain, "plain"), "PlainTopic") for s in (first, second)}
        topic_probe: dict[ActorSystem[Any], TestProbe[Plain]] = {
            s: probe(s) for s in (first, second)
        }
        for s in (first, second):
            topic[s].tell(Topic.Subscribe(topic_probe[s].ref))
        for s in (first, second):
            await await_stats(s, topic[s], 1, 2)

        with caplog.at_level(logging.ERROR):
            topic[first].tell(Topic.Publish(Plain("x")))
            await topic_probe[first].expect_message(Plain("x"))
            await topic_probe[second].expect_no_message()
        # Pekko's Encoder names the top-level message; the payload's type is in the error
        assert "Failed to serialize message [_MessagePublished]." in caplog.text
        assert "Plain is not registered" in caplog.text
        await await_stats(first, topic[first], 1, 2)  # the topic lives on


async def test_a_service_under_the_topic_name_stays_apart_across_nodes():
    async with AsyncExitStack() as stack:
        first, second = await cluster_of_two(stack)
        service: TestProbe[Any] = probe(first)
        Receptionist(first).ref.tell(Register(ServiceKey[Any]("fruit"), service.ref))
        topic = {s: spawn(s, Topic.create(str, "fruit"), "FruitTopic") for s in (first, second)}
        topic_probe: dict[ActorSystem[Any], TestProbe[str]] = {
            s: probe(s) for s in (first, second)
        }
        for s in (first, second):
            topic[s].tell(Topic.Subscribe(topic_probe[s].ref))
        for s in (first, second):
            await await_stats(s, topic[s], 1, 2)

        listing: TestProbe[Listing[Any]] = probe(second)

        async def only_the_service() -> None:
            Receptionist(second).ref.tell(Find(ServiceKey[Any]("fruit"), listing.ref))
            found = await listing.receive_message()
            assert type(found.key) is ServiceKey
            assert {r.path for r in found.service_instances} == {service.ref.path}

        await listing.await_assert(only_the_service, 10)
        topic[second].tell(Topic.Publish("lime"))
        for s in (first, second):
            await topic_probe[s].expect_message("lime")
        await service.expect_no_message()


async def test_an_oversized_message_is_logged_and_dropped_for_the_other_node(
    caplog: pytest.LogCaptureFixture,
):
    async with AsyncExitStack() as stack:
        first, second = await cluster_of_two(stack)
        topic = {s: spawn(s, Topic.create(str, "big"), "BigTopic") for s in (first, second)}
        topic_probe: dict[ActorSystem[Any], TestProbe[str]] = {
            s: probe(s) for s in (first, second)
        }
        for s in (first, second):
            topic[s].tell(Topic.Subscribe(topic_probe[s].ref))
        for s in (first, second):
            await await_stats(s, topic[s], 1, 2)
        dropped: TestProbe[Dropped] = probe(first)
        first.event_stream.tell(EventStream.Subscribe(Dropped, dropped.ref))

        big = "x" * 2**17
        with caplog.at_level(logging.ERROR), patch.object(remoting_module, "MAX_FRAME", 2**16):
            topic[first].tell(Topic.Publish(big))
            await topic_probe[first].expect_message(big)
            d = await dropped.receive_message()
        assert "Failed to serialize oversized message [_MessagePublished]." in caplog.text
        assert d.reason.startswith("Discarding oversized payload sent to ")
        assert f"max allowed size {2**16} bytes. Message type [_MessagePublished]." in d.reason
        await topic_probe[second].expect_no_message()


async def test_a_message_that_cannot_reach_a_remote_subscriber_is_logged_and_the_topic_lives_on(
    caplog: pytest.LogCaptureFixture,
):
    async with AsyncExitStack() as stack:
        first, second = await cluster_of_two(stack)
        topic = spawn(first, Topic.create(Plain, "plain-remote"), "PlainRemoteTopic")
        local: list[TestProbe[Plain]] = [probe(first) for _ in range(3)]
        subscriber: TestProbe[Plain] = probe(second)
        assert first.remoting is not None and second.remoting is not None
        remote = first.remoting.resolve(second.remoting.ref_path(subscriber.ref))
        assert isinstance(remote, RemoteRef)
        for ref in [remote, *(p.ref for p in local)]:
            topic.tell(Topic.Subscribe(ref))
        await await_stats(first, topic, 4, 1)

        with caplog.at_level(logging.ERROR):
            topic.tell(Topic.Publish(Plain("x")))
            for p in local:
                await p.expect_message(Plain("x"))
        assert "Failed to serialize message [Plain]." in caplog.text
        await await_stats(first, topic, 4, 1)  # the topic lives on
        await subscriber.expect_no_message()


async def test_a_second_unsubscribe_leaves_the_topic_working(caplog: pytest.LogCaptureFixture):
    async with AsyncExitStack() as stack:
        first, _ = await cluster_of_two(stack)
        topic = spawn(first, Topic.create(str, "twice"), "TwiceTopic")
        subscriber: TestProbe[str] = probe(first)
        topic.tell(Topic.Subscribe(subscriber.ref))
        await await_stats(first, topic, 1, 1)

        # the second Deregister is of a ref the receptionist no longer holds
        with caplog.at_level(logging.ERROR):
            topic.tell(Topic.Unsubscribe(subscriber.ref))
            topic.tell(Topic.Unsubscribe(subscriber.ref))
            await await_stats(first, topic, 0, 0)
            await probe(first).await_assert(
                lambda: assert_logged(caplog, "but that has never been registered"), 10
            )

        topic.tell(Topic.Subscribe(subscriber.ref))
        await await_stats(first, topic, 1, 1)
        topic.tell(Topic.Publish("again"))
        await subscriber.expect_message("again")


async def remote_probe(
    first: ActorSystem[Any], second: ActorSystem[Any]
) -> tuple[TestProbe[Any], RemoteRef[Any]]:
    """A probe on ``second`` and its ref as ``first`` resolves it."""
    subscriber: TestProbe[Any] = probe(second)
    assert first.remoting is not None and second.remoting is not None
    remote = first.remoting.resolve(second.remoting.ref_path(subscriber.ref))
    assert isinstance(remote, RemoteRef)
    return subscriber, remote


async def test_a_publish_before_the_listing_that_cannot_reach_a_remote_subscriber_is_logged(
    caplog: pytest.LogCaptureFixture,
):
    async with AsyncExitStack() as stack:
        first, second = await cluster_of_two(stack)
        topic = spawn(first, Topic.create(Plain, "plain-early"), "PlainEarlyTopic")
        local: TestProbe[Plain] = probe(first)
        subscriber, remote = await remote_probe(first, second)
        with caplog.at_level(logging.ERROR):
            topic.tell(Topic.Subscribe(remote))
            topic.tell(Topic.Subscribe(local.ref))
            topic.tell(Topic.Publish(Plain("x")))  # the topic has not seen itself listed yet
            await local.expect_message(Plain("x"))
        assert "Failed to serialize message [Plain]." in caplog.text
        await await_stats(first, topic, 2, 1)  # the topic lives on
        await subscriber.expect_no_message()


async def test_an_oversized_message_for_a_remote_subscriber_is_dropped_as_sent_to_it():
    async with AsyncExitStack() as stack:
        first, second = await cluster_of_two(stack)
        topic = spawn(first, Topic.create(str, "big-remote"), "BigRemoteTopic")
        subscriber, remote = await remote_probe(first, second)
        topic.tell(Topic.Subscribe(remote))
        await await_stats(first, topic, 1, 1)
        dropped: TestProbe[Dropped] = probe(first)
        first.event_stream.tell(EventStream.Subscribe(Dropped, dropped.ref))

        big = "x" * 2**17
        with patch.object(remoting_module, "MAX_FRAME", 2**16):
            topic.tell(Topic.Publish(big))
            d = await dropped.receive_message()
        assert (d.message, d.recipient) == (big, remote)
        await subscriber.expect_no_message()


async def test_stats_that_cannot_reach_a_remote_reply_to_are_logged_and_the_topic_lives_on(
    caplog: pytest.LogCaptureFixture,
):
    async with AsyncExitStack() as stack:
        first, second = await cluster_of_two(stack)
        topic = spawn(first, Topic.create(str, "stats"), "StatsTopic")
        reply_to, remote = await remote_probe(first, second)
        with caplog.at_level(logging.ERROR):
            topic.tell(Topic.GetTopicStats(remote))
            await await_stats(first, topic, 0, 0)  # the topic lives on
        assert "Failed to serialize message [Topic.TopicStats]." in caplog.text
        await reply_to.expect_no_message()
