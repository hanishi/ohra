"""Apache Pekko's WorkPullingDocExample: image converters, the workers, and an image work manager
that hands each conversion job to a converter that has asked for one. Each converter also tells
each job it converted to ``converted``, so a test can see them."""

import uuid
from dataclasses import dataclass

from ohra import (
    ActorContext,
    ActorRef,
    Behavior,
    Behaviors,
    ConsumerController,
    ServiceKey,
    StashBuffer,
    WorkPullingProducerController,
)


@dataclass(frozen=True)
class ConversionJob:
    result_id: uuid.UUID
    from_format: str
    to_format: str
    image: bytes


# the worker

SERVICE_KEY: ServiceKey[ConsumerController.Command[ConversionJob]] = ServiceKey("ImageConverter")


@dataclass(frozen=True)
class WrappedDelivery:
    d: ConsumerController.Delivery[ConversionJob]


def image_converter(converted: ActorRef[ConversionJob]) -> Behavior[WrappedDelivery]:
    @Behaviors.setup
    def setup(ctx: ActorContext[WrappedDelivery]) -> Behavior[WrappedDelivery]:
        delivery_adapter = ctx.message_adapter(WrappedDelivery)
        consumer_controller: ActorRef[ConsumerController.Command[ConversionJob]] = ctx.spawn(
            ConsumerController.apply(SERVICE_KEY), "consumerController"
        )
        consumer_controller.tell(ConsumerController.Start(delivery_adapter))

        @Behaviors.receive_message
        def on_message(msg: WrappedDelivery) -> Behavior[WrappedDelivery]:
            match msg:
                case WrappedDelivery(ConsumerController.Delivery(job, confirm_to)):
                    # convert the image, store the result under job.result_id
                    converted.tell(job)
                    # and when done, confirm
                    confirm_to.tell(ConsumerController.CONFIRMED)
                    return Behaviors.same

        return on_message

    return setup


# the producer


@dataclass(frozen=True)
class Convert:
    from_format: str
    to_format: str
    image: bytes


@dataclass(frozen=True)
class WrappedRequestNext:
    r: WorkPullingProducerController.RequestNext[ConversionJob]


type Command = Convert | WrappedRequestNext


def image_work_manager() -> Behavior[Command]:
    @Behaviors.setup
    def setup(ctx: ActorContext[Command]) -> Behavior[Command]:
        request_next_adapter = ctx.message_adapter(WrappedRequestNext)
        producer_controller: ActorRef[WorkPullingProducerController.Command[ConversionJob]] = (
            ctx.spawn(
                WorkPullingProducerController.apply("workManager", SERVICE_KEY),
                "producerController",
            )
        )
        producer_controller.tell(WorkPullingProducerController.Start(request_next_adapter))
        return Behaviors.with_stash(1000, lambda stash: wait_for_next(ctx, stash))

    return setup


def wait_for_next(ctx: ActorContext[Command], stash: StashBuffer[Command]) -> Behavior[Command]:
    @Behaviors.receive_message
    def on_message(msg: Command) -> Behavior[Command]:
        match msg:
            case WrappedRequestNext(request_next):
                return stash.unstash_all(active(ctx, stash, request_next))
            case Convert():
                if stash.is_full:
                    ctx.log.warning("Too many Convert requests.")
                else:
                    stash.stash(msg)
                return Behaviors.same

    return on_message


def active(
    ctx: ActorContext[Command],
    stash: StashBuffer[Command],
    request_next: WorkPullingProducerController.RequestNext[ConversionJob],
) -> Behavior[Command]:
    @Behaviors.receive_message
    def on_message(msg: Command) -> Behavior[Command]:
        match msg:
            case Convert(from_format, to_format, image):
                result_id = uuid.uuid4()
                request_next.send_next_to.tell(
                    ConversionJob(result_id, from_format, to_format, image)
                )
                return wait_for_next(ctx, stash)
            case WrappedRequestNext():
                raise RuntimeError("Unexpected RequestNext")

    return on_message
