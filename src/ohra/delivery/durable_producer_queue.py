"""Apache Pekko's ``DurableProducerQueue`` (DurableProducerQueue.scala): the protocol a durable
queue for a ``ProducerController`` speaks, and the ``State`` it replays after a restart.

Chunking (``ChunkedMessage``, ``isFirstChunk``, ``cleanupPartialChunkedMessages``) is not ported,
and neither are Pekko's event-sourcing events ``Confirmed`` and ``Cleanup``."""

from __future__ import annotations

from collections.abc import Mapping, Set
from dataclasses import dataclass, replace
from typing import Any, Final

from ..ref import ActorRef
from ..remote.serialization import Serialization

type SeqNr = int
type ConfirmationQualifier = str
type TimestampMillis = int


class DurableProducerQueue:
    NO_QUALIFIER: Final = ""

    @dataclass(frozen=True, slots=True)
    class MessageSent[A]:
        """The fact (event) that a message has been sent."""

        seq_nr: SeqNr
        message: A
        ack: bool
        confirmation_qualifier: ConfirmationQualifier
        timestamp_millis: TimestampMillis

        def __hash__(self) -> int:
            return hash(self.seq_nr)  # Pekko's hashCode is the seqNr's only

        def with_confirmation_qualifier(
            self, qualifier: ConfirmationQualifier
        ) -> DurableProducerQueue.MessageSent[A]:
            return replace(self, confirmation_qualifier=qualifier)

        def with_timestamp_millis(
            self, timestamp: TimestampMillis
        ) -> DurableProducerQueue.MessageSent[A]:
            return replace(self, timestamp_millis=timestamp)

    @dataclass(frozen=True, slots=True)
    class State[A]:
        current_seq_nr: SeqNr
        highest_confirmed_seq_nr: SeqNr
        confirmed_seq_nr: Mapping[ConfirmationQualifier, tuple[SeqNr, TimestampMillis]]
        unconfirmed: tuple[DurableProducerQueue.MessageSent[A], ...]

        @staticmethod
        def empty() -> DurableProducerQueue.State[Any]:
            return DurableProducerQueue.State(1, 0, {}, ())

        def add_message_sent(
            self, sent: DurableProducerQueue.MessageSent[A]
        ) -> DurableProducerQueue.State[A]:
            return replace(
                self, current_seq_nr=sent.seq_nr + 1, unconfirmed=(*self.unconfirmed, sent)
            )

        def confirmed(
            self,
            seq_nr: SeqNr,
            confirmation_qualifier: ConfirmationQualifier,
            timestamp_millis: TimestampMillis,
        ) -> DurableProducerQueue.State[A]:
            return replace(
                self,
                highest_confirmed_seq_nr=max(self.highest_confirmed_seq_nr, seq_nr),
                confirmed_seq_nr={
                    **self.confirmed_seq_nr,
                    confirmation_qualifier: (seq_nr, timestamp_millis),
                },
                unconfirmed=tuple(
                    u
                    for u in self.unconfirmed
                    if not (
                        u.confirmation_qualifier == confirmation_qualifier and u.seq_nr <= seq_nr
                    )
                ),
            )

        def cleanup(self, confirmation_qualifiers: Set[str]) -> DurableProducerQueue.State[A]:
            return replace(
                self,
                confirmed_seq_nr={
                    q: v
                    for q, v in self.confirmed_seq_nr.items()
                    if q not in confirmation_qualifiers
                },
            )

    @dataclass(frozen=True, slots=True)
    class LoadState[A]:
        """Request that the durable queue sends its ``State`` to ``reply_to``."""

        reply_to: ActorRef[DurableProducerQueue.State[A]]

    @dataclass(frozen=True, slots=True)
    class StoreMessageSentAck:
        stored_seq_nr: SeqNr

    @dataclass(frozen=True, slots=True)
    class StoreMessageSent[A]:
        """Store the fact that a message is to be sent; replied to with ``StoreMessageSentAck``
        when stored. The command may be retried, so the queue should be idempotent."""

        sent: DurableProducerQueue.MessageSent[A]
        reply_to: ActorRef[DurableProducerQueue.StoreMessageSentAck]

    @dataclass(frozen=True, slots=True)
    class StoreMessageConfirmed[A]:
        """Store the fact that a message has been confirmed to be delivered and processed."""

        seq_nr: SeqNr
        confirmation_qualifier: ConfirmationQualifier
        timestamp_millis: TimestampMillis

    type Command[A] = (
        DurableProducerQueue.LoadState[A]
        | DurableProducerQueue.StoreMessageSent[A]
        | DurableProducerQueue.StoreMessageConfirmed[A]
    )


for _cls in (DurableProducerQueue.State, DurableProducerQueue.MessageSent):
    Serialization.register(_cls, f"delivery.{_cls.__qualname__}")
