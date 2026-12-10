"""Point-to-point reliable delivery across two nodes, which no Apache Pekko spec covers: the
producer controller on ``a``, the consumer controller on ``b``, as Pekko's docs use them. Two
systems on one event loop, as ``tests/test_remote_throttler.py``'s ``pair()``, with a
``Throttler`` on ``a`` to lose what ``a`` sends to ``b``."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

import pytest

from ohra import (
    ActorRef,
    ActorSystem,
    Behavior,
    Behaviors,
    ConsumerController,
    ProducerController,
    SerializationError,
)
from ohra.remote import Direction
from ohra.remote.remoting import with_uid
from ohra.remote.throttler import Blackhole, Throttler, Unthrottled
from ohra.testkit import TestProbe
from ohra.testkit.settings import TestKitSettings

from ..util import FAST_REMOTE, free_port
from . import support

# as ReliableDeliveryRandomSpec's: a lost message is resent after half a second
SETTINGS = ConsumerController.Settings(
    flow_control_window=20, resend_interval_min=0.5, resend_interval_max=2.0
)
PRODUCER_ID = "p-1"
Job = support.Job

type Delivery = ConsumerController.Delivery[support.Job]
type RequestNext = ProducerController.RequestNext[Any]


@dataclass
class Host:
    """What a ``TestProbe`` needs of its test kit."""

    system: ActorSystem[Any]
    settings: TestKitSettings


@dataclass
class Pair:
    a: ActorSystem[None]
    b: ActorSystem[None]
    throttler: Throttler

    def spawn[T](self, system: ActorSystem[Any], behavior: Behavior[T]) -> ActorRef[T]:
        return system._root.spawn_child(behavior, None, None).ref  # pyright: ignore[reportPrivateUsage]

    def probe[M](self, system: ActorSystem[Any]) -> TestProbe[M]:  # pyright: ignore[reportInvalidTypeVarUse]
        """A probe on ``system``; its message type comes from the annotation at the call site."""
        return TestProbe[M](Host(system, TestKitSettings()))

    def on_b(self, ref: ActorRef[Any]) -> ActorRef[Any]:
        """``ref``, an actor on ``a``, as ``b`` reaches it."""
        return self.b.resolve(with_uid(ref.path, ref.uid))

    def set_send_to_b(self, blackhole: bool) -> None:
        assert self.b.address is not None
        self.throttler.set_throttle(
            "127.0.0.1",
            self.b.address.port,
            Direction.SEND,
            Blackhole() if blackhole else Unthrottled(),
        )


@asynccontextmanager
async def pair() -> AsyncGenerator[Pair]:
    async with (
        ActorSystem(
            Behaviors.empty, "a", address=("127.0.0.1", free_port()), remote=FAST_REMOTE
        ) as a,
        ActorSystem(
            Behaviors.empty, "b", address=("127.0.0.1", free_port()), remote=FAST_REMOTE
        ) as b,
    ):
        assert a.remoting is not None
        a.remoting.throttler = throttler = Throttler()
        yield Pair(a, b, throttler)


def producer_controller_on_a(p: Pair) -> ActorRef[ProducerController.Command[Any]]:
    behavior: Behavior[ProducerController.Command[Any]] = ProducerController.apply(PRODUCER_ID)
    return p.spawn(p.a, behavior)


def consumer_controller_on_b(p: Pair) -> ActorRef[ConsumerController.Command[support.Job]]:
    behavior: Behavior[ConsumerController.Command[support.Job]] = ConsumerController.apply(
        settings=SETTINGS
    )
    return p.spawn(p.b, behavior)


async def test_messages_cross_nodes() -> None:
    async with pair() as p:
        consumer_end_probe: TestProbe[support.TestConsumer.Collected] = p.probe(p.b)
        consumer_controller = consumer_controller_on_b(p)
        p.spawn(
            p.b,
            support.TestConsumer.apply(0.0, 20, consumer_end_probe.ref, consumer_controller),
        )
        producer_controller = producer_controller_on_a(p)
        p.spawn(p.a, support.TestProducer.apply(0.0, producer_controller))

        consumer_controller.tell(
            ConsumerController.RegisterToProducerController(p.on_b(producer_controller))
        )

        # TestConsumer fails on a duplicate and ends at the first seqNr >= 20: 20 messages
        # collected means 1 to 19 came before 20, once each
        collected = await consumer_end_probe.receive_message(5.0)
        assert collected == support.TestConsumer.Collected(frozenset({PRODUCER_ID}), 20)


async def test_messages_lost_on_the_link_are_resent() -> None:
    async with pair() as p:
        consumer: TestProbe[Delivery] = p.probe(p.b)
        consumer_controller = consumer_controller_on_b(p)
        consumer_controller.tell(ConsumerController.Start(consumer.ref))
        producer: TestProbe[RequestNext] = p.probe(p.a)
        producer_controller = producer_controller_on_a(p)
        producer_controller.tell(ProducerController.Start(producer.ref))
        consumer_controller.tell(
            ConsumerController.RegisterToProducerController(p.on_b(producer_controller))
        )

        async def deliver(n: int) -> None:
            delivery = await consumer.receive_message(5.0)
            assert (delivery.message, delivery.seq_nr) == (Job(f"msg-{n}"), n)
            delivery.confirm_to.tell(ConsumerController.CONFIRMED)

        for n in range(1, 6):
            (await producer.receive_message()).send_next_to.tell(Job(f"msg-{n}"))
            await deliver(n)

        p.set_send_to_b(blackhole=True)
        for n in range(6, 11):
            (await producer.receive_message()).send_next_to.tell(Job(f"msg-{n}"))
        await consumer.expect_no_message(0.3)  # lost, with the consumer controller's retries
        p.set_send_to_b(blackhole=False)

        # the consumer controller's Retry sends its Request again, and the producer controller
        # resends what is unconfirmed
        for n in range(6, 11):
            await deliver(n)
        await consumer.expect_no_message(0.3)


@dataclass(frozen=True)
class NotRemotable:
    """A message no ``@remotable`` registers."""

    payload: str


async def test_a_message_that_cannot_cross_nodes_stops_the_producer_controller(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async with pair() as p:
        consumer: TestProbe[Delivery] = p.probe(p.b)
        consumer_controller = consumer_controller_on_b(p)
        consumer_controller.tell(ConsumerController.Start(consumer.ref))
        producer: TestProbe[RequestNext] = p.probe(p.a)
        producer_controller = producer_controller_on_a(p)
        producer_controller.tell(ProducerController.Start(producer.ref))
        consumer_controller.tell(
            ConsumerController.RegisterToProducerController(p.on_b(producer_controller))
        )

        (await producer.receive_message()).send_next_to.tell(NotRemotable("msg-1"))

        # the producer controller's tell to the remote consumer controller raises, and the
        # producer controller fails and stops, rather than resending it forever
        await producer.expect_terminated(producer_controller)
        failures = [r.exc_info[1] for r in caplog.records if r.exc_info is not None]
        assert len(failures) == 1 and isinstance(failures[0], SerializationError)
        assert str(failures[0]) == "NotRemotable is not registered; decorate it with @remotable"
        await consumer.expect_no_message(0.1)
