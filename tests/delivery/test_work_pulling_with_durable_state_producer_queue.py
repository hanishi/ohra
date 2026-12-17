"""Apache Pekko's WorkPullingWithEventSourcedProducerQueueSpec, on ``DurableStateProducerQueue``
over an ``InMemoryStore``: the work-pulling controller, or the controller and its workers, stopped
and started again on the same queue. Without the chunked variant, as chunking is not ported. The
workers share one probe, as which worker gets a job is a random choice."""

from __future__ import annotations

from ohra import (
    ActorRef,
    Behavior,
    ConsumerController,
    DurableProducerQueue,
    DurableStateProducerQueue,
    InMemoryStore,
    ServiceKey,
    WorkPullingProducerController,
)
from ohra.testkit import ActorTestKit, FishingOutcome, FishingOutcomes, TestProbe

# as the spec's config: flow-control-window = 20
SETTINGS = ConsumerController.Settings(flow_control_window=20)

type Store = InMemoryStore[DurableProducerQueue.State[str]]
type Command = WorkPullingProducerController.Command[str]
type RequestNext = WorkPullingProducerController.RequestNext[str]
type Delivery = ConsumerController.Delivery[str]
type ConsumerCommand = ConsumerController.Command[str]


def spawn_controller(
    testkit: ActorTestKit, producer_id: str, key: ServiceKey[ConsumerCommand], store: Store
) -> ActorRef[Command]:
    behavior: Behavior[Command] = WorkPullingProducerController.apply(
        producer_id, key, DurableStateProducerQueue.apply(producer_id, store)
    )
    return testkit.spawn(behavior)


def spawn_worker(
    testkit: ActorTestKit, key: ServiceKey[ConsumerCommand], consumer: TestProbe[Delivery]
) -> ActorRef[ConsumerCommand]:
    behavior: Behavior[ConsumerCommand] = ConsumerController.apply(key, SETTINGS)
    worker = testkit.spawn(behavior)
    worker.tell(ConsumerController.Start(consumer.ref))
    return worker


async def receive_and_confirm(consumer: TestProbe[Delivery], expected: str) -> None:
    delivery = await consumer.receive_message()
    assert delivery.message == expected
    delivery.confirm_to.tell(ConsumerController.CONFIRMED)


async def test_delivers_messages_after_full_producer_and_consumer_restart() -> None:
    async with ActorTestKit() as testkit:
        store: Store = InMemoryStore()
        key: ServiceKey[ConsumerCommand] = ServiceKey("worker-1")
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        consumer: TestProbe[Delivery] = testkit.create_test_probe()

        controller = spawn_controller(testkit, "p1", key, store)
        controller.tell(WorkPullingProducerController.Start(producer.ref))
        worker = spawn_worker(testkit, key, consumer)

        (await producer.receive_message()).send_next_to.tell("a")
        (await producer.receive_message()).send_next_to.tell("b")
        (await producer.receive_message()).send_next_to.tell("c")
        await producer.receive_message()

        assert (await consumer.receive_message()).message == "a"

        await testkit.stop(controller)
        await producer.expect_terminated(controller)
        await testkit.stop(worker)
        await consumer.expect_terminated(worker)

        controller2 = spawn_controller(testkit, "p1", key, store)
        controller2.tell(WorkPullingProducerController.Start(producer.ref))
        worker2 = spawn_worker(testkit, key, consumer)
        # two workers on the same probe, to reproduce Pekko's issue #29854
        worker3 = spawn_worker(testkit, key, consumer)

        request_next4 = await producer.receive_message()
        await producer.expect_no_message()

        deliveries: list[Delivery] = []
        for _ in range(3):
            delivery = await consumer.receive_message()
            delivery.confirm_to.tell(ConsumerController.CONFIRMED)
            deliveries.append(delivery)
        # the two workers share the probe, so the order of delivery is not known
        assert {delivery.message for delivery in deliveries} == {"a", "b", "c"}

        await producer.expect_no_message()
        request_next4.send_next_to.tell("d")

        await receive_and_confirm(consumer, "d")

        await testkit.stop(controller2)
        await testkit.stop(worker2)
        await testkit.stop(worker3)


async def test_delivers_messages_after_producer_restart_keeping_same_consumer_controller() -> None:
    async with ActorTestKit() as testkit:
        store: Store = InMemoryStore()
        key: ServiceKey[ConsumerCommand] = ServiceKey("worker-2")
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        consumer: TestProbe[Delivery] = testkit.create_test_probe()

        controller = spawn_controller(testkit, "p2", key, store)
        controller.tell(WorkPullingProducerController.Start(producer.ref))
        worker = spawn_worker(testkit, key, consumer)

        (await producer.receive_message()).send_next_to.tell("a")
        (await producer.receive_message()).send_next_to.tell("b")
        (await producer.receive_message()).send_next_to.tell("c")
        await producer.receive_message()

        delivery1 = await consumer.receive_message()
        assert delivery1.message == "a"

        await testkit.stop(controller)

        controller2 = spawn_controller(testkit, "p2", key, store)
        controller2.tell(WorkPullingProducerController.Start(producer.ref))

        # in flight from the stopped controller: the confirmation is not stored
        delivery1.confirm_to.tell(ConsumerController.CONFIRMED)

        # from the stopped controller, buffered in the worker's consumer controller
        await receive_and_confirm(consumer, "b")
        await receive_and_confirm(consumer, "c")

        request_next4 = await producer.receive_message()
        await producer.expect_no_message()
        request_next4.send_next_to.tell("d")

        # Pekko's TODO: should we try harder to deduplicate first?
        await receive_and_confirm(consumer, "a")

        (await producer.receive_message()).send_next_to.tell("e")

        await receive_and_confirm(consumer, "b")
        await receive_and_confirm(consumer, "c")
        await receive_and_confirm(consumer, "d")
        await receive_and_confirm(consumer, "e")

        await testkit.stop(controller2)
        await testkit.stop(worker)


async def test_delivers_messages_after_restart_when_using_several_workers() -> None:
    async with ActorTestKit() as testkit:
        store: Store = InMemoryStore()
        key: ServiceKey[ConsumerCommand] = ServiceKey("worker-3")
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        # one probe for all workers, as the routing is not known
        consumer: TestProbe[Delivery] = testkit.create_test_probe()
        received: list[Delivery] = []

        controller = spawn_controller(testkit, "p3", key, store)
        controller.tell(WorkPullingProducerController.Start(producer.ref))

        worker1 = spawn_worker(testkit, key, consumer)
        worker2 = spawn_worker(testkit, key, consumer)
        worker3 = spawn_worker(testkit, key, consumer)

        batch1 = 15
        confirmed1 = 10
        for n in range(1, batch1 + 1):
            request_next = await producer.receive_message()
            if n in (1, 7, 13):  # Pekko's issue #29854, not every time as it takes long
                await producer.expect_no_message(0.05)
            request_next.send_next_to.tell(f"msg-{n}")

        for _ in range(confirmed1):
            delivery = await consumer.receive_message()
            received.append(delivery)
            delivery.confirm_to.tell(ConsumerController.CONFIRMED)

        assert len({delivery.message for delivery in received}) == confirmed1

        await producer.receive_message()

        await testkit.stop(controller)
        await testkit.stop(worker2)

        worker4 = spawn_worker(testkit, key, consumer)
        # two more workers on the same probe, to reproduce Pekko's issue #29854
        worker5 = spawn_worker(testkit, key, consumer)

        controller2 = spawn_controller(testkit, "p3", key, store)
        controller2.tell(WorkPullingProducerController.Start(producer.ref))

        batch2 = 5
        for n in range(batch1 + 1, batch1 + batch2 + 1):
            request_next = await producer.receive_message()
            if n in (batch1 + 1, batch1 + 3):  # Pekko's issue #29854
                await producer.expect_no_message(0.05)
            request_next.send_next_to.tell(f"msg-{n}")

        def fisher(delivery: Delivery) -> FishingOutcome:
            received.append(delivery)
            delivery.confirm_to.tell(ConsumerController.CONFIRMED)
            if len({d.message for d in received}) == batch1 + batch2:
                return FishingOutcomes.complete()
            return FishingOutcomes.continue_()

        await consumer.fish_for_message(consumer.remaining_or_default, fisher)

        assert {d.message for d in received} == {f"msg-{n}" for n in range(1, batch1 + batch2 + 1)}

        await testkit.stop(controller2)
        await testkit.stop(worker1)
        await testkit.stop(worker3)
        await testkit.stop(worker4)
        await testkit.stop(worker5)
