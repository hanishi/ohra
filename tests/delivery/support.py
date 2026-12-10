"""The pieces of Apache Pekko's TestConsumer (TestConsumer.scala) that the delivery tests share.
Test modules import it as a module (``from . import support``)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from ohra import ActorRef, ConsumerController
from ohra.remote.serialization import Serialization


@dataclass(frozen=True, slots=True)
class Job:
    payload: str


Serialization.register(Job, "delivery-test.Job")


def sequenced_message(
    producer_id: str, n: int, producer_controller: ActorRef[Any], ack: bool = False
) -> ConsumerController.SequencedMessage[Job]:
    """Pekko's ``TestConsumer.sequencedMessage``: ``Job("msg-n")``, first when ``n`` is 1."""
    return ConsumerController.SequencedMessage(
        producer_id, n, Job(f"msg-{n}"), n == 1, ack, producer_controller
    )
