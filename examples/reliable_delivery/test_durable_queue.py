"""A producer controller with a durable queue in SQLite, stopped before the consumer confirmed
anything: started again on the same queue, it sends the messages again."""

from pathlib import Path

from ohra import (
    ActorRef,
    ConsumerController,
    DurableProducerQueue,
    DurableStateProducerQueue,
    ProducerController,
    SqliteStore,
)
from ohra.testkit import ActorTestKit, TestProbe


async def test_unconfirmed_messages_survive_a_restart(testkit: ActorTestKit, tmp_path: Path):
    store = SqliteStore[DurableProducerQueue.State[str]](tmp_path / "queue.db")
    producer: TestProbe[ProducerController.RequestNext[str]] = testkit.create_test_probe()
    consumer: TestProbe[ConsumerController.Delivery[str]] = testkit.create_test_probe()

    def start() -> tuple[
        ActorRef[ProducerController.Command[str]], ActorRef[ConsumerController.Command[str]]
    ]:
        producer_controller: ActorRef[ProducerController.Command[str]] = testkit.spawn(
            ProducerController.apply("orders", DurableStateProducerQueue.apply("orders", store))
        )
        producer_controller.tell(ProducerController.Start(producer.ref))
        consumer_controller: ActorRef[ConsumerController.Command[str]] = testkit.spawn(
            ConsumerController.apply()
        )
        consumer_controller.tell(ConsumerController.Start(consumer.ref))
        consumer_controller.tell(
            ConsumerController.RegisterToProducerController(producer_controller)
        )
        return producer_controller, consumer_controller

    producer_controller, consumer_controller = start()
    (await producer.receive_message()).send_next_to.tell("a")
    (await producer.receive_message()).send_next_to.tell("b")
    await producer.receive_message()  # "b" is stored too
    assert (await consumer.receive_message()).message == "a"  # but not confirmed
    await testkit.stop(producer_controller)
    await testkit.stop(consumer_controller)

    start()
    for expected in ("a", "b"):
        delivery = await consumer.receive_message()
        assert delivery.message == expected
        delivery.confirm_to.tell(ConsumerController.CONFIRMED)
