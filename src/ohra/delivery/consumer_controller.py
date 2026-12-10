"""Apache Pekko's ``ConsumerController`` (ConsumerController.scala): the protocol and settings.

Chunking is not ported."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Final

from ..eventstream import DeadLetterSuppression
from ..ref import ActorRef
from ..remote.serialization import Serialization
from . import producer_controller

type SeqNr = int


class ConsumerController:
    @dataclass(frozen=True, slots=True)
    class Confirmed:
        """Send to ``Delivery.confirm_to`` when the message has been processed."""

    CONFIRMED: Final = Confirmed()

    @dataclass(frozen=True, slots=True)
    class Delivery[A]:
        message: A
        confirm_to: ActorRef[ConsumerController.Confirmed]
        producer_id: str
        seq_nr: SeqNr

    @dataclass(frozen=True, slots=True)
    class Start[A]:
        deliver_to: ActorRef[ConsumerController.Delivery[A]]

    @dataclass(frozen=True, slots=True)
    class RegisterToProducerController[A]:
        producer_controller: ActorRef[producer_controller.ProducerController.Command[A]]

    @dataclass(frozen=True, slots=True)
    class DeliverThenStop[A]:
        """Stop after the messages already delivered are confirmed."""

    @dataclass(frozen=True, slots=True)
    class SequencedMessage[A](DeadLetterSuppression):
        """The message the producer controller sends to the consumer controller."""

        producer_id: str
        seq_nr: SeqNr
        message: A
        first: bool
        ack: bool
        producer_controller: ActorRef[Any] = field(compare=False)

        def as_first(self) -> ConsumerController.SequencedMessage[A]:
            return ConsumerController.SequencedMessage(
                self.producer_id,
                self.seq_nr,
                self.message,
                True,
                self.ack,
                self.producer_controller,
            )

    @dataclass(frozen=True, slots=True)
    class Settings:
        flow_control_window: int = 50
        resend_interval_min: float = 2.0
        resend_interval_max: float = 30.0
        only_flow_control: bool = False

    type Command[A] = (
        ConsumerController.Start[A]
        | ConsumerController.SequencedMessage[A]
        | ConsumerController.RegisterToProducerController[A]
        | ConsumerController.DeliverThenStop[A]
    )


Serialization.register(
    ConsumerController.SequencedMessage,
    f"delivery.{ConsumerController.SequencedMessage.__qualname__}",
)
