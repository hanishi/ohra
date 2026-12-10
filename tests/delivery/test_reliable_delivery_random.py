"""Apache Pekko's ReliableDeliveryRandomSpec: every test, without
ReliableDeliveryRandomChunkedSpec, as chunking is not ported. Real time, as Pekko's; each test
ends on the consumer's ``Collected``. The random seed is logged, as Pekko logs it, so a failing
run can be replayed by putting the seed in place of ``time.time_ns()``.

ohra has no ``Behaviors.intercept``, so Pekko's ``RandomFlakyNetwork`` interceptors on the two
controllers are two proxy actors between them, with Pekko's drop probabilities per message type:
``to_consumer`` drops a ``SequencedMessage`` with the consumer drop probability and forwards it
with ``to_producer`` as its producer controller; ``to_producer`` drops a ``Request``, ``Resend`` or
``RegisterConsumer`` with the producer drop probability and forwards a ``RegisterConsumer`` as
``RegisterConsumer(to_consumer)``."""

from __future__ import annotations

import dataclasses
import logging
import random
import time
from collections.abc import Callable
from typing import Any, cast

import pytest

from ohra import (
    ActorContext,
    ActorRef,
    Behavior,
    Behaviors,
    ConsumerController,
    ProducerController,
)
from ohra.delivery import DurableProducerQueue
from ohra.delivery.producer_controller import Request, Resend
from ohra.testkit import ActorTestKit, TestProbe

from . import support

# as the spec's config
SETTINGS = ConsumerController.Settings(
    flow_control_window=20, resend_interval_min=0.5, resend_interval_max=2.0
)
# Pekko's spec keeps the default durable-queue request-timeout of 3 s; a StoreMessageSent the
# test durable queue fails is lost and waits for it, so it is shortened to keep the wall time
# low. The queue's replies are at most 40 ms late.
PRODUCER_SETTINGS = ProducerController.Settings(durable_queue_request_timeout=0.5)
PRODUCER_ID = "p-1"

type Collected = support.TestConsumer.Collected


def random_flaky_network(
    rnd: random.Random,
    drop_probability: float,
    drops: tuple[type, ...],
    target: ActorRef[Any],
    rewrite: Callable[[Any], Any],
) -> Behavior[Any]:
    """Pekko's ``RandomFlakyNetwork`` in front of ``target``: drops a message of a ``drops`` type
    with ``drop_probability``, else forwards ``rewrite(msg)``."""

    @Behaviors.receive
    def on_message(ctx: ActorContext[Any], msg: Any) -> Behavior[Any]:
        if isinstance(msg, drops) and rnd.random() < drop_probability:
            ctx.log.info("dropped %s", msg)
        else:
            target.tell(rewrite(msg))
        return Behaviors.same

    return on_message


async def run(
    caplog: pytest.LogCaptureFixture,
    rnd_seed: int,
    rnd: random.Random,
    number_of_messages: int,
    producer_drop_probability: float,
    consumer_drop_probability: float,
    durable_fail_probability: float | None,
    resend_lost: bool,
) -> None:
    """Pekko's ``test``. The seed and the dropped messages are logged at INFO, captured so a
    failing run shows them."""
    caplog.set_level(logging.INFO)
    async with ActorTestKit() as testkit:
        consumer_controller_settings = dataclasses.replace(
            SETTINGS, only_flow_control=not resend_lost
        )

        consumer_delay = rnd.randrange(40) / 1000
        producer_delay = rnd.randrange(40) / 1000
        durable_delay = rnd.randrange(40) / 1000 if durable_fail_probability is not None else 0.0
        testkit.system.log.info(
            "Random seed [%s], consumerDropProbability [%s], producerDropProbability [%s], "
            "consumerDelay [%s], producerDelay [%s], durableFailProbability [%s], "
            "durableDelay [%s]",
            rnd_seed,
            consumer_drop_probability,
            producer_drop_probability,
            consumer_delay,
            producer_delay,
            durable_fail_probability,
            durable_delay,
        )

        consumer_end_probe: TestProbe[Collected] = testkit.create_test_probe()
        consumer_behavior: Behavior[ConsumerController.Command[support.Job]] = (
            ConsumerController.apply(settings=consumer_controller_settings)
        )
        consumer_controller = testkit.spawn(consumer_behavior)
        testkit.spawn(
            support.TestConsumer.apply(
                consumer_delay, number_of_messages, consumer_end_probe.ref, consumer_controller
            )
        )

        state_holder: list[DurableProducerQueue.State[support.Job]] = []
        durable_queue = (
            None
            if durable_fail_probability is None
            else support.test_durable_producer_queue(
                durable_delay,
                state_holder,
                lambda _: rnd.random() < durable_fail_probability,
            )
        )
        producer_behavior: Behavior[ProducerController.Command[support.Job]] = (
            ProducerController.apply(PRODUCER_ID, durable_queue, PRODUCER_SETTINGS)
        )
        producer_controller = testkit.spawn(producer_behavior)
        producer = testkit.spawn(support.TestProducer.apply(producer_delay, producer_controller))

        # the flaky network: what the producer controller sends to the consumer controller goes
        # through to_consumer, what the consumer controller sends back through to_producer
        def reply_via_to_producer(msg: Any) -> Any:
            match msg:
                case ConsumerController.SequencedMessage():
                    seq_msg = cast(ConsumerController.SequencedMessage[support.Job], msg)
                    return dataclasses.replace(seq_msg, producer_controller=to_producer)
                case _:
                    return msg

        def register_to_consumer(msg: Any) -> Any:
            match msg:
                case ProducerController.RegisterConsumer():
                    register: ProducerController.RegisterConsumer[support.Job] = (
                        ProducerController.RegisterConsumer(to_consumer)
                    )
                    return register
                case _:
                    return msg

        to_consumer = testkit.spawn(
            random_flaky_network(
                rnd,
                consumer_drop_probability,
                (ConsumerController.SequencedMessage,),
                consumer_controller,
                reply_via_to_producer,
            )
        )
        to_producer = testkit.spawn(
            random_flaky_network(
                rnd,
                producer_drop_probability,
                (Request, Resend, ProducerController.RegisterConsumer),
                producer_controller,
                register_to_consumer,
            )
        )

        consumer_controller.tell(ConsumerController.RegisterToProducerController(to_producer))

        await consumer_end_probe.receive_message(120.0)

        await testkit.stop(producer)
        await testkit.stop(producer_controller)
        await testkit.stop(consumer_controller)


async def test_flaky_network(caplog: pytest.LogCaptureFixture) -> None:
    rnd_seed = time.time_ns() // 1_000_000
    rnd = random.Random(rnd_seed)
    consumer_drop_probability = 0.1 + rnd.random() * 0.2
    producer_drop_probability = 0.1 + rnd.random() * 0.2
    await run(
        caplog,
        rnd_seed,
        rnd,
        number_of_messages=63,
        producer_drop_probability=producer_drop_probability,
        consumer_drop_probability=consumer_drop_probability,
        durable_fail_probability=None,
        resend_lost=True,
    )


async def test_flaky_durable_producer_queue(caplog: pytest.LogCaptureFixture) -> None:
    rnd_seed = time.time_ns() // 1_000_000
    rnd = random.Random(rnd_seed)
    durable_fail_probability = 0.1 + rnd.random() * 0.1
    await run(
        caplog,
        rnd_seed,
        rnd,
        number_of_messages=31,
        producer_drop_probability=0.0,
        consumer_drop_probability=0.0,
        durable_fail_probability=durable_fail_probability,
        resend_lost=True,
    )


async def test_flaky_network_and_flaky_durable_producer_queue(
    caplog: pytest.LogCaptureFixture,
) -> None:
    rnd_seed = time.time_ns() // 1_000_000
    rnd = random.Random(rnd_seed)
    consumer_drop_probability = 0.1 + rnd.random() * 0.1
    producer_drop_probability = 0.1 + rnd.random() * 0.1
    durable_fail_probability = 0.1 + rnd.random() * 0.1
    await run(
        caplog,
        rnd_seed,
        rnd,
        number_of_messages=17,
        producer_drop_probability=producer_drop_probability,
        consumer_drop_probability=consumer_drop_probability,
        durable_fail_probability=durable_fail_probability,
        resend_lost=True,
    )


async def test_flaky_network_without_resending(caplog: pytest.LogCaptureFixture) -> None:
    rnd_seed = time.time_ns() // 1_000_000
    rnd = random.Random(rnd_seed)
    consumer_drop_probability = 0.1 + rnd.random() * 0.4
    producer_drop_probability = 0.1 + rnd.random() * 0.3
    await run(
        caplog,
        rnd_seed,
        rnd,
        number_of_messages=63,
        producer_drop_probability=producer_drop_probability,
        consumer_drop_probability=consumer_drop_probability,
        durable_fail_probability=None,
        resend_lost=False,
    )
