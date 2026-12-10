"""The producer side by hand, with probes: one message sent with ask_next_to, replied to with its
sequence number once the consumer has confirmed it."""

from ohra import ActorRef, ConsumerController, ProducerController
from ohra.testkit import ActorTestKit, TestProbe


async def test_ask_next_to_replies_once_the_consumer_confirmed(testkit: ActorTestKit):
    consumer: TestProbe[ConsumerController.Delivery[str]] = testkit.create_test_probe()
    consumer_controller: ActorRef[ConsumerController.Command[str]] = testkit.spawn(
        ConsumerController.apply()
    )
    consumer_controller.tell(ConsumerController.Start(consumer.ref))

    producer: TestProbe[ProducerController.RequestNext[str]] = testkit.create_test_probe()
    producer_controller: ActorRef[ProducerController.Command[str]] = testkit.spawn(
        ProducerController.apply("p-1")
    )
    producer_controller.tell(ProducerController.Start(producer.ref))
    producer_controller.tell(ProducerController.RegisterConsumer(consumer_controller))

    request = await producer.receive_message()
    assert (request.current_seq_nr, request.confirmed_seq_nr) == (1, 0)
    replies: TestProbe[int] = testkit.create_test_probe()
    request.ask_next_to.tell(ProducerController.MessageWithConfirmation("hello", replies.ref))

    delivery = await consumer.receive_message()
    assert (delivery.message, delivery.producer_id, delivery.seq_nr) == ("hello", "p-1", 1)
    delivery.confirm_to.tell(ConsumerController.CONFIRMED)
    await replies.expect_message(1)
