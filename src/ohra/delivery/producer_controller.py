"""Apache Pekko's ``ProducerController`` (ProducerController.scala): the protocol and settings,
and the messages of ProducerControllerImpl.scala that the consumer controller sends.

Chunking is not ported."""

from __future__ import annotations

from dataclasses import dataclass

from ..eventstream import DeadLetterSuppression
from ..ref import ActorRef
from ..remote.serialization import Serialization
from . import consumer_controller

type SeqNr = int


@dataclass(frozen=True, slots=True)
class Request(DeadLetterSuppression):
    """Sent by the consumer controller to allow the producer controller to send up to
    ``request_up_to_seq_nr``, confirming everything up to ``confirmed_seq_nr``."""

    confirmed_seq_nr: SeqNr
    request_up_to_seq_nr: SeqNr
    support_resend: bool
    via_timeout: bool

    def __post_init__(self) -> None:
        if self.confirmed_seq_nr > self.request_up_to_seq_nr:
            raise ValueError(
                f"confirmedSeqNr [{self.confirmed_seq_nr}] should be <= "
                f"requestUpToSeqNr [{self.request_up_to_seq_nr}]"
            )


@dataclass(frozen=True, slots=True)
class Resend(DeadLetterSuppression):
    from_seq_nr: SeqNr


@dataclass(frozen=True, slots=True)
class Ack(DeadLetterSuppression):
    confirmed_seq_nr: SeqNr


class ProducerController:
    @dataclass(frozen=True, slots=True)
    class RequestNext[A]:
        """Sent to the producer: it may send one ``A`` to ``send_next_to``, or one
        ``MessageWithConfirmation`` to ``ask_next_to``."""

        producer_id: str
        current_seq_nr: SeqNr
        confirmed_seq_nr: SeqNr
        send_next_to: ActorRef[A]
        ask_next_to: ActorRef[ProducerController.MessageWithConfirmation[A]]

    @dataclass(frozen=True, slots=True)
    class Start[A]:
        producer: ActorRef[ProducerController.RequestNext[A]]

    @dataclass(frozen=True, slots=True)
    class MessageWithConfirmation[A]:
        """Replied to with the sequence number once the message is confirmed."""

        message: A
        reply_to: ActorRef[SeqNr]

    @dataclass(frozen=True, slots=True)
    class RegisterConsumer[A]:
        consumer_controller: ActorRef[consumer_controller.ConsumerController.Command[A]]

    @dataclass(frozen=True, slots=True)
    class Settings:
        durable_queue_request_timeout: float = 3.0
        durable_queue_retry_attempts: int = 10
        durable_queue_resend_first_interval: float = 1.0

    type Command[A] = ProducerController.Start[A] | ProducerController.RegisterConsumer[A]


for _cls in (Request, Resend, Ack, ProducerController.RegisterConsumer):
    Serialization.register(_cls, f"delivery.{_cls.__qualname__}")
