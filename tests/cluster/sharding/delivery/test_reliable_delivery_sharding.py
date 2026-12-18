"""Apache Pekko's ReliableDeliveryShardingSpec. The tests here need no cluster: a probe stands in
for the region, and the test tells the child producer controllers the ``Request`` their consumer
controller would send. Manual time keeps the controllers' timers from firing."""

from __future__ import annotations

from ohra import (
    ActorRef,
    Behavior,
    ConsumerController,
    ShardingEnvelope,
    ShardingProducerController,
)
from ohra.delivery.producer_controller import Request
from ohra.testkit import ActorTestKit, FishingOutcome, FishingOutcomes, TestProbe

from ....delivery.support import Job

type SequencedMessage = ConsumerController.SequencedMessage[Job]
type RequestNext = ShardingProducerController.RequestNext[Job]

PRODUCER_ID = "p-1"


def spawn_controller(
    testkit: ActorTestKit, region: ActorRef[ShardingEnvelope[SequencedMessage]]
) -> ActorRef[ShardingProducerController.Command[Job]]:
    behavior: Behavior[ShardingProducerController.Command[Job]] = ShardingProducerController.apply(
        PRODUCER_ID, region
    )
    return testkit.spawn(behavior, "shardingController-1")


async def next_sequenced(
    probe: TestProbe[ShardingEnvelope[SequencedMessage]],
) -> SequencedMessage:
    return (await probe.receive_message()).message


async def test_includes_demand_information_in_request_next() -> None:
    async with ActorTestKit(manual_time=True) as testkit:
        sharding_probe: TestProbe[ShardingEnvelope[SequencedMessage]] = testkit.create_test_probe()
        controller = spawn_controller(testkit, sharding_probe.ref)
        producer_probe: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(ShardingProducerController.Start(producer_probe.ref))

        next1 = await producer_probe.receive_message()
        assert next1.entities_with_demand == frozenset()
        assert next1.buffered_for_entities_without_demand == {}

        next1.send_next_to.tell(ShardingEnvelope("entity-1", Job("msg-1")))
        # for the first message no RequestNext until initial roundtrip
        await producer_probe.expect_no_message()

        seq1 = await next_sequenced(sharding_probe)
        assert seq1.message == Job("msg-1")
        seq1.producer_controller.tell(Request(0, 5, True, False))

        next2 = await producer_probe.receive_message()
        assert next2.entities_with_demand == {"entity-1"}
        assert next2.buffered_for_entities_without_demand == {}

        next2.send_next_to.tell(ShardingEnvelope("entity-1", Job("msg-2")))
        next3 = await producer_probe.receive_message()
        # could be sent immediately since had demand, and Request(requestUpToSeqNr-5)
        assert next3.entities_with_demand == {"entity-1"}
        assert next3.buffered_for_entities_without_demand == {}

        next3.send_next_to.tell(ShardingEnvelope("entity-1", Job("msg-3")))
        next4 = await producer_probe.receive_message()
        assert next4.entities_with_demand == {"entity-1"}
        assert next4.buffered_for_entities_without_demand == {}

        next4.send_next_to.tell(ShardingEnvelope("entity-1", Job("msg-4")))
        next5 = await producer_probe.receive_message()
        assert next5.entities_with_demand == {"entity-1"}
        assert next5.buffered_for_entities_without_demand == {}

        next5.send_next_to.tell(ShardingEnvelope("entity-1", Job("msg-5")))
        # no more demand Request(requestUpToSeqNr-5)
        await producer_probe.expect_no_message()
        # but we can anyway send more, which will be buffered
        next5.send_next_to.tell(ShardingEnvelope("entity-1", Job("msg-6")))

        await sharding_probe.receive_message()
        await sharding_probe.receive_message()
        await sharding_probe.receive_message()
        seq5 = await next_sequenced(sharding_probe)
        assert seq5.message == Job("msg-5")

        next6 = await producer_probe.receive_message()
        assert next6.entities_with_demand == frozenset()
        assert next6.buffered_for_entities_without_demand == {"entity-1": 1}

        # and we can send to another entity
        next6.send_next_to.tell(ShardingEnvelope("entity-2", Job("msg-7")))
        await producer_probe.expect_no_message()
        seq7 = await next_sequenced(sharding_probe)
        assert seq7.message == Job("msg-7")
        seq7.producer_controller.tell(Request(0, 5, True, False))

        next8 = await producer_probe.receive_message()
        assert next8.entities_with_demand == {"entity-2"}
        assert next8.buffered_for_entities_without_demand == {"entity-1": 1}

        # when new demand the buffered messages will be be sent
        seq5.producer_controller.tell(Request(5, 10, True, False))

        def fish(envelope: ShardingEnvelope[SequencedMessage]) -> FishingOutcome:
            match envelope:
                case ShardingEnvelope(
                    "entity-1", ConsumerController.SequencedMessage(message=Job("msg-6"))
                ):
                    return FishingOutcomes.complete()
                case ShardingEnvelope(
                    "entity-1", ConsumerController.SequencedMessage(message=Job())
                ):
                    # A redelivery can race with the renewed demand, so tolerate buffered msg-6
                    # arriving after duplicate earlier messages.
                    return FishingOutcomes.continue_and_ignore()
                case other:
                    return FishingOutcomes.fail(
                        f"Unexpected message while waiting for buffered msg-6: [{other}]"
                    )

        fished = await sharding_probe.fish_for_message(
            3.0, fish, "waiting for buffered msg-6 after renewed demand"
        )
        assert fished[-1].message.message == Job("msg-6")

        next9 = await producer_probe.receive_message()
        assert next9.entities_with_demand == {"entity-1", "entity-2"}
        assert next9.buffered_for_entities_without_demand == {}

        await testkit.stop(controller)


async def test_allows_a_restart_of_the_producer() -> None:
    async with ActorTestKit(manual_time=True) as testkit:
        sharding_probe: TestProbe[ShardingEnvelope[SequencedMessage]] = testkit.create_test_probe()
        controller = spawn_controller(testkit, sharding_probe.ref)
        producer_probe: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(ShardingProducerController.Start(producer_probe.ref))

        (await producer_probe.receive_message()).send_next_to.tell(
            ShardingEnvelope("entity-1", Job("msg-1"))
        )
        seq1 = await next_sequenced(sharding_probe)
        assert seq1.message == Job("msg-1")
        seq1.producer_controller.tell(Request(0, 5, True, False))

        (await producer_probe.receive_message()).send_next_to.tell(
            ShardingEnvelope("entity-1", Job("msg-2"))
        )
        assert (await next_sequenced(sharding_probe)).message == Job("msg-2")

        # restart producer, new Start
        producer_probe2: TestProbe[RequestNext] = testkit.create_test_probe()
        controller.tell(ShardingProducerController.Start(producer_probe2.ref))

        (await producer_probe2.receive_message()).send_next_to.tell(
            ShardingEnvelope("entity-1", Job("msg-3"))
        )
        assert (await next_sequenced(sharding_probe)).message == Job("msg-3")

        await testkit.stop(controller)
