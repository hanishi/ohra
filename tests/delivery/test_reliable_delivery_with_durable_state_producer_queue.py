"""Apache Pekko's ReliableDeliveryWithEventSourcedProducerQueueSpec, on
``DurableStateProducerQueue`` over an ``InMemoryStore``: the producer controller, or both
controllers, stopped and started again on the same queue. Without the chunked variant, as chunking
is not ported. The last test waits until the store holds the confirmation before it stops the
controllers, where Pekko's drains a possible redelivery for 500 ms."""

from __future__ import annotations

from ohra import (
    ActorRef,
    Behavior,
    ConsumerController,
    DurableProducerQueue,
    DurableStateProducerQueue,
    InMemoryStore,
    ProducerController,
)
from ohra.testkit import ActorTestKit, TestProbe

from ..util import eventually

# as the spec's config: flow-control-window = 20
SETTINGS = ConsumerController.Settings(flow_control_window=20)

type Store = InMemoryStore[DurableProducerQueue.State[str]]
type RequestNext = ProducerController.RequestNext[str]
type Delivery = ConsumerController.Delivery[str]
type ProducerCommand = ProducerController.Command[str]
type ConsumerCommand = ConsumerController.Command[str]


def spawn_producer_controller(
    testkit: ActorTestKit, producer_id: str, store: Store
) -> ActorRef[ProducerCommand]:
    behavior: Behavior[ProducerCommand] = ProducerController.apply(
        producer_id, DurableStateProducerQueue.apply(producer_id, store)
    )
    return testkit.spawn(behavior)


def spawn_consumer_controller(testkit: ActorTestKit) -> ActorRef[ConsumerCommand]:
    behavior: Behavior[ConsumerCommand] = ConsumerController.apply(settings=SETTINGS)
    return testkit.spawn(behavior)


def start_producer_and_consumer(
    testkit: ActorTestKit,
    producer_id: str,
    store: Store,
    producer: TestProbe[RequestNext],
    consumer: TestProbe[Delivery],
) -> tuple[ActorRef[ProducerCommand], ActorRef[ConsumerCommand]]:
    """Pekko's ``startProducerAndConsumer``."""
    producer_controller = spawn_producer_controller(testkit, producer_id, store)
    producer_controller.tell(ProducerController.Start(producer.ref))
    consumer_controller = spawn_consumer_controller(testkit)
    consumer_controller.tell(ConsumerController.Start(consumer.ref))
    consumer_controller.tell(ConsumerController.RegisterToProducerController(producer_controller))
    return producer_controller, consumer_controller


async def receive_and_confirm(consumer: TestProbe[Delivery], expected: str) -> None:
    delivery = await consumer.receive_message()
    assert delivery.message == expected
    delivery.confirm_to.tell(ConsumerController.CONFIRMED)


async def test_delivers_messages_after_full_producer_and_consumer_restart() -> None:
    async with ActorTestKit() as testkit:
        store: Store = InMemoryStore()
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        consumer: TestProbe[Delivery] = testkit.create_test_probe()
        producer_controller, consumer_controller = start_producer_and_consumer(
            testkit, "p1", store, producer, consumer
        )

        (await producer.receive_message()).send_next_to.tell("a")
        (await producer.receive_message()).send_next_to.tell("b")
        (await producer.receive_message()).send_next_to.tell("c")
        await producer.receive_message()

        assert (await consumer.receive_message()).message == "a"

        await testkit.stop(producer_controller)
        await producer.expect_terminated(producer_controller)
        await testkit.stop(consumer_controller)
        await consumer.expect_terminated(consumer_controller)

        producer_controller2, consumer_controller2 = start_producer_and_consumer(
            testkit, "p1", store, producer, consumer
        )

        await receive_and_confirm(consumer, "a")
        await receive_and_confirm(consumer, "b")
        await receive_and_confirm(consumer, "c")

        request_next4 = await producer.receive_message()
        assert request_next4.current_seq_nr == 4
        request_next4.send_next_to.tell("d")

        await receive_and_confirm(consumer, "d")

        await testkit.stop(producer_controller2)
        await testkit.stop(consumer_controller2)


async def test_delivers_messages_after_producer_restart_keeping_same_consumer_controller() -> None:
    async with ActorTestKit() as testkit:
        store: Store = InMemoryStore()
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        consumer: TestProbe[Delivery] = testkit.create_test_probe()
        producer_controller, consumer_controller = start_producer_and_consumer(
            testkit, "p2", store, producer, consumer
        )

        (await producer.receive_message()).send_next_to.tell("a")
        (await producer.receive_message()).send_next_to.tell("b")
        (await producer.receive_message()).send_next_to.tell("c")
        await producer.receive_message()

        delivery1 = await consumer.receive_message()
        assert delivery1.message == "a"

        await testkit.stop(producer_controller)
        await consumer.expect_terminated(producer_controller)

        producer_controller2 = spawn_producer_controller(testkit, "p2", store)
        producer_controller2.tell(ProducerController.Start(producer.ref))
        consumer_controller.tell(
            ConsumerController.RegisterToProducerController(producer_controller2)
        )

        delivery1.confirm_to.tell(ConsumerController.CONFIRMED)

        request_next4 = await producer.receive_message()
        assert request_next4.current_seq_nr == 4
        request_next4.send_next_to.tell("d")

        # Pekko's TODO: should we try harder to deduplicate first?
        await receive_and_confirm(consumer, "a")

        (await producer.receive_message()).send_next_to.tell("e")

        await receive_and_confirm(consumer, "b")
        await receive_and_confirm(consumer, "c")
        await receive_and_confirm(consumer, "d")
        await receive_and_confirm(consumer, "e")

        await testkit.stop(producer_controller2)
        await testkit.stop(consumer_controller)


async def test_resumes_correctly_after_restart_when_all_messages_were_confirmed() -> None:
    async with ActorTestKit() as testkit:
        store: Store = InMemoryStore()
        producer_id = "p-restart-clean"
        producer: TestProbe[RequestNext] = testkit.create_test_probe()
        consumer: TestProbe[Delivery] = testkit.create_test_probe()

        # send one message and confirm it fully, then stop both controllers cleanly
        pc1, cc1 = start_producer_and_consumer(testkit, producer_id, store, producer, consumer)
        (await producer.receive_message()).send_next_to.tell("msg-1")
        await receive_and_confirm(consumer, "msg-1")
        next_seq_nr = (await producer.receive_message()).current_seq_nr
        # the confirmation is stored behind, without a reply: wait until the store holds it
        await eventually(lambda: store.states[producer_id][0].highest_confirmed_seq_nr == 1)
        await testkit.stop(pc1)
        await producer.expect_terminated(pc1)
        await testkit.stop(cc1)
        await consumer.expect_terminated(cc1)

        # started again: must not fail, and must resume from the stored sequence number
        pc2, cc2 = start_producer_and_consumer(testkit, producer_id, store, producer, consumer)
        request2 = await producer.receive_message()
        assert request2.current_seq_nr == next_seq_nr
        request2.send_next_to.tell("msg-2")
        assert (await consumer.receive_message()).message == "msg-2"

        await testkit.stop(pc2)
        await testkit.stop(cc2)
