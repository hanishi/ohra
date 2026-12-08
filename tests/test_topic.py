"""Apache Pekko's typed pub-sub ``Topic`` on one system, ported from LocalPubSubSpec, plus the
watches, the publish before the listing, and the dropped publish."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

import pytest

from ohra import ActorContext, ActorRef, Behavior, Behaviors, Topic
from ohra.eventstream import Dropped, EventStream
from ohra.receptionist import Find, Listing, Receptionist, Register, ServiceKey
from ohra.testkit import ActorTestKit, TestProbe


async def stats(probe: TestProbe[Topic.TopicStats], topic: ActorRef[Any]) -> Topic.TopicStats:
    topic.tell(Topic.GetTopicStats(probe.ref))
    return await probe.receive_message()


async def await_stats(
    kit: ActorTestKit, topic: ActorRef[Any], local: int | None = None, instances: int | None = None
) -> None:
    probe: TestProbe[Topic.TopicStats] = kit.create_test_probe()

    async def check() -> None:
        s = await stats(probe, topic)
        if local is not None:
            assert s.local_subscriber_count == local, s
        if instances is not None:
            assert s.topic_instance_count == instances, s

    await probe.await_assert(check)


async def test_publish_to_all_local_subscriber_actors_of_a_topic():
    async with ActorTestKit() as kit:
        fruit_topic: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("fruit1"))
        probes: list[TestProbe[str]] = [kit.create_test_probe() for _ in range(3)]
        for p in probes:
            fruit_topic.tell(Topic.Subscribe(p.ref))

        # the subscriber registration of all 3 completed
        await await_stats(kit, fruit_topic, local=3, instances=1)

        fruit_topic.tell(Topic.Publish("banana"))
        for p in probes:
            await p.expect_message("banana")


async def test_publish_to_all_subscriber_actors_across_several_instances_of_the_same_topic():
    async with ActorTestKit() as kit:
        # using different topic name than in the previous test to avoid interference
        fruit_topic1: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("fruit2"))
        fruit_topic2: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("fruit2"))
        probes: list[TestProbe[str]] = [kit.create_test_probe() for _ in range(3)]
        for p in probes:
            fruit_topic2.tell(Topic.Subscribe(p.ref))

        # the subscriber registration of all 3 completed
        await await_stats(kit, fruit_topic2, local=3)
        # and the other topic knows about it
        await await_stats(kit, fruit_topic1, instances=1)

        fruit_topic1.tell(Topic.Publish("apple"))
        for p in probes:
            await p.expect_message("apple")


async def test_does_not_publish_across_topics():
    async with ActorTestKit() as kit:
        fruit_topic: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("fruit3"))
        veggie_topic: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("veggies"))
        probe1: TestProbe[str] = kit.create_test_probe()

        fruit_topic.tell(Topic.Subscribe(probe1.ref))
        await await_stats(kit, fruit_topic, local=1)

        # the other topic should not know about it
        await await_stats(kit, veggie_topic, instances=0)

        veggie_topic.tell(Topic.Publish("carrot"))
        await probe1.expect_no_message(0.2)


async def test_does_not_publish_after_unsubscribe():
    async with ActorTestKit() as kit:
        fruit_topic: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("fruit4"))
        probe1: TestProbe[str] = kit.create_test_probe()

        fruit_topic.tell(Topic.Subscribe(probe1.ref))
        await await_stats(kit, fruit_topic, local=1)

        fruit_topic.tell(Topic.Unsubscribe(probe1.ref))
        await await_stats(kit, fruit_topic, local=0)

        fruit_topic.tell(Topic.Publish("orange"))
        await probe1.expect_no_message(0.2)


async def test_a_stopped_subscriber_is_removed_and_the_last_one_deregisters():
    async with ActorTestKit() as kit:
        topic_a: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("fruit5"))
        topic_b: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("fruit5"))
        subscriber: ActorRef[str] = kit.spawn(Behaviors.ignore)
        topic_a.tell(Topic.Subscribe(subscriber))
        await await_stats(kit, topic_b, instances=1)

        await kit.stop(subscriber)
        await await_stats(kit, topic_a, local=0)
        await await_stats(kit, topic_b, instances=0)


def adapter_subscriber(topic: ActorRef[Topic.Command[str]]) -> Behavior[int]:
    @Behaviors.setup
    def setup(ctx: ActorContext[int]) -> Behavior[int]:
        topic.tell(Topic.Subscribe(ctx.message_adapter(len)))
        return Behaviors.ignore

    return setup


async def test_a_message_adapter_subscriber_is_removed_when_its_actor_stops():
    async with ActorTestKit() as kit:
        topic: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("fruit6"))
        actor = kit.spawn(adapter_subscriber(topic))
        await await_stats(kit, topic, local=1, instances=1)

        await kit.stop(actor)
        await await_stats(kit, topic, local=0, instances=0)


async def test_a_publish_before_the_listing_reaches_local_subscribers_once():
    async with ActorTestKit() as kit:
        topic: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("fruit7"))
        probe: TestProbe[str] = kit.create_test_probe()
        topic.tell(Topic.Subscribe(probe.ref))
        topic.tell(Topic.Publish("kiwi"))  # the topic has not seen itself listed yet

        await probe.expect_message("kiwi")
        await probe.expect_no_message(0.2)


async def test_a_publish_with_no_subscribers_is_dropped():
    async with ActorTestKit() as kit:
        dropped: TestProbe[Dropped] = kit.create_test_probe()
        kit.system.event_stream.tell(EventStream.Subscribe(Dropped, dropped.ref))
        topic: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("fruit8"))

        topic.tell(Topic.Publish("plum"))
        await dropped.expect_message(Dropped("plum", "No topic subscribers known", topic))


async def test_a_duplicate_subscribe_is_ignored():
    async with ActorTestKit() as kit:
        topic: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("fruit9"))
        probe: TestProbe[str] = kit.create_test_probe()
        topic.tell(Topic.Subscribe(probe.ref))
        topic.tell(Topic.Subscribe(probe.ref))
        await await_stats(kit, topic, local=1, instances=1)

        topic.tell(Topic.Publish("fig"))
        await probe.expect_message("fig")
        await probe.expect_no_message(0.2)


def test_publish_of_none_raises():
    with pytest.raises(ValueError, match=r"\[None\] is not an allowed message"):
        Topic.Publish(None)


async def test_a_service_registered_under_the_topic_name_is_not_a_topic_instance():
    async with ActorTestKit() as kit:
        service: TestProbe[Any] = kit.create_test_probe()
        receptionist = Receptionist(kit.system).ref
        receptionist.tell(Register(ServiceKey[Any]("fruit10"), service.ref))
        topic: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("fruit10"))
        probe: TestProbe[str] = kit.create_test_probe()
        topic.tell(Topic.Subscribe(probe.ref))
        await await_stats(kit, topic, local=1, instances=1)

        topic.tell(Topic.Publish("lime"))
        await probe.expect_message("lime")
        await service.expect_no_message(0.2)
        listing: TestProbe[Listing[Any]] = kit.create_test_probe()
        receptionist.tell(Find(ServiceKey[Any]("fruit10"), listing.ref))
        assert (await listing.receive_message()).service_instances == {service.ref}


async def test_an_unsubscribe_of_a_ref_never_subscribed_changes_nothing():
    async with ActorTestKit() as kit:
        topic: ActorRef[Topic.Command[str]] = kit.spawn(Topic.apply("fruit11"))
        probe: TestProbe[str] = kit.create_test_probe()
        topic.tell(Topic.Unsubscribe(probe.ref))
        await await_stats(kit, topic, local=0, instances=0)

        topic.tell(Topic.Subscribe(probe.ref))
        await await_stats(kit, topic, local=1, instances=1)
        topic.tell(Topic.Publish("pear"))
        await probe.expect_message("pear")


async def test_create_takes_the_message_type_and_logs_it(caplog: pytest.LogCaptureFixture):
    async with ActorTestKit() as kit:
        with caplog.at_level(logging.DEBUG):
            topic = kit.spawn(Topic.create(Basket.Fruit, "fruit12"))
            probe: TestProbe[Basket.Fruit] = kit.create_test_probe()
            topic.tell(Topic.Subscribe(probe.ref))
            topic.tell(Topic.Publish(Basket.Fruit("date")))
            await probe.expect_message(Basket.Fruit("date"))
        assert (
            "Starting up pub-sub topic [fruit12] for messages of type [Basket.Fruit]"
            in caplog.text
        )


class Basket:
    @dataclass(frozen=True)
    class Fruit:
        name: str
