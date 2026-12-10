"""Apache Pekko's PointToPointDocExample: a producer of Fibonacci numbers and their consumer,
connected by a producer controller and a consumer controller. The consumer also tells each
number it processed to ``processed``, so a test can see them."""

import uuid
from dataclasses import dataclass

from ohra import (
    ActorContext,
    ActorRef,
    Behavior,
    Behaviors,
    ConsumerController,
    ProducerController,
)


@dataclass(frozen=True)
class FibonacciNumber:
    n: int
    value: int


# the producer


@dataclass(frozen=True)
class WrappedRequestNext:
    r: ProducerController.RequestNext[FibonacciNumber]


def fibonacci_producer(
    producer_controller: ActorRef[ProducerController.Command[FibonacciNumber]],
) -> Behavior[WrappedRequestNext]:
    @Behaviors.setup
    def setup(ctx: ActorContext[WrappedRequestNext]) -> Behavior[WrappedRequestNext]:
        request_next_adapter = ctx.message_adapter(WrappedRequestNext)
        producer_controller.tell(ProducerController.Start(request_next_adapter))
        return fibonacci(0, 1, 0)

    return setup


def fibonacci(n: int, b: int, a: int) -> Behavior[WrappedRequestNext]:
    @Behaviors.receive
    def on_message(
        ctx: ActorContext[WrappedRequestNext], msg: WrappedRequestNext
    ) -> Behavior[WrappedRequestNext]:
        ctx.log.info("Generated fibonacci %s: %s", n, a)
        msg.r.send_next_to.tell(FibonacciNumber(n, a))
        if n == 1000:
            return Behaviors.stopped()
        return fibonacci(n + 1, a + b, b)

    return on_message


# the consumer


@dataclass(frozen=True)
class WrappedDelivery:
    d: ConsumerController.Delivery[FibonacciNumber]


def fibonacci_consumer(
    consumer_controller: ActorRef[ConsumerController.Command[FibonacciNumber]],
    processed: ActorRef[FibonacciNumber],
) -> Behavior[WrappedDelivery]:
    @Behaviors.setup
    def setup(ctx: ActorContext[WrappedDelivery]) -> Behavior[WrappedDelivery]:
        delivery_adapter = ctx.message_adapter(WrappedDelivery)
        consumer_controller.tell(ConsumerController.Start(delivery_adapter))

        @Behaviors.receive
        def on_message(
            ctx: ActorContext[WrappedDelivery], msg: WrappedDelivery
        ) -> Behavior[WrappedDelivery]:
            match msg:
                case WrappedDelivery(ConsumerController.Delivery(number, confirm_to)):
                    ctx.log.info("Processed fibonacci %s: %s", number.n, number.value)
                    processed.tell(number)
                    confirm_to.tell(ConsumerController.CONFIRMED)
                    return Behaviors.same

        return on_message

    return setup


# connecting the two


def guardian(processed: ActorRef[FibonacciNumber]) -> Behavior[None]:
    @Behaviors.setup
    def setup(ctx: ActorContext[None]) -> Behavior[None]:
        consumer_controller: ActorRef[ConsumerController.Command[FibonacciNumber]] = ctx.spawn(
            ConsumerController.apply(), "consumerController"
        )
        ctx.spawn(fibonacci_consumer(consumer_controller, processed), "consumer")

        producer_id = f"fibonacci-{uuid.uuid4()}"
        producer_controller: ActorRef[ProducerController.Command[FibonacciNumber]] = ctx.spawn(
            ProducerController.apply(producer_id), "producerController"
        )
        ctx.spawn(fibonacci_producer(producer_controller), "producer")

        consumer_controller.tell(
            ConsumerController.RegisterToProducerController(producer_controller)
        )
        return Behaviors.empty

    return setup
