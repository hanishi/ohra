# 15. Reliable delivery

## The problem

A `tell` is delivered at most once. On one node a message is lost only when its actor has stopped or its mailbox is full; across nodes it is also lost when the connection drops, the peer restarts, or the link is quarantined. Most messages can live with that, as the sender asks again or the next message makes up for it. Some cannot: a payment to book, an order to ship, a job that must run.

Knowing that a message reached the other node, or the other actor's mailbox, is not enough either. The actor may fail right after, before it has done the work. Only the receiver can say when a message has been processed, so delivery that does not lose messages needs its help.

A fast sender has the opposite problem. Nothing in a `tell` slows it down, so the messages pile up in the receiver's mailbox, or in the connection's buffer, until something gives.

## The idea

Two actors sit between the producer and the consumer. The producer sends to a **producer controller**, and the consumer receives from a **consumer controller**. The producer controller numbers each message and keeps it until the consumer controller says it has been processed. The consumer controller hands the messages over one at a time, in order, and waits for the consumer to **confirm** each one before it hands over the next.

The consumer controller drives the flow. It tells the producer controller how many messages it may send, the **flow control window**, and asks for more as the consumer confirms them. The producer controller tells the producer each time it may send one more message, so a fast producer waits for a slow consumer instead of burying it. A lost message shows up as a gap in the numbers, or as silence, and the consumer controller asks for the missing messages again; duplicates are dropped by their numbers.

As long as neither side crashes, every message is processed once, in the order it was sent. `ohra.delivery` is Apache Pekko's reliable delivery: point to point, one producer and one consumer, [work pulling](#work-pulling), one producer and a changing pool of workers, and [sharding](#sharding), producers sending to sharded entities.

## A first example

A producer of Fibonacci numbers and a consumer that processes them. It is Pekko's `PointToPointDocExample`, in [`examples/reliable_delivery/fibonacci.py`](../../examples/reliable_delivery/fibonacci.py), where the consumer also tells each number it processed to `processed`, so that a test can see them:

```python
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
```

- **`ProducerController.Start(request_next_adapter)`** starts the producer side. The producer controller answers with a `RequestNext` each time the producer may send one message, and the producer sends it to the `RequestNext`'s `send_next_to`. Until the next `RequestNext` it sends nothing more; this is the flow control. The adapter wraps the `RequestNext` in the producer's own message, `WrappedRequestNext`.
- **`ConsumerController.Start(delivery_adapter)`** starts the consumer side. Each message arrives wrapped in a `Delivery`, with the message, a `confirm_to` ref, the producer's id and the sequence number.
- **`confirm_to.tell(ConsumerController.CONFIRMED)`** says the message has been processed. The consumer controller delivers nothing more until it gets it, and the producer controller keeps the message until then, to send again if it is lost.
- **`RegisterToProducerController(producer_controller)`** connects the two controllers. Here both are spawned by one guardian; across nodes, the ref goes to the other side in an ordinary message, or through the [receptionist](02-actor-system.md#receptionist).
- **`ConsumerController.apply()` and `ProducerController.apply(producer_id)`** take their message type, `A`, from the annotation of the variable they are assigned to, as `Topic.apply` does. `producer_id` names the producer in each `Delivery`.

The producer stops after the number for `n == 1000`, and its producer controller still delivers what it holds. The test, [`test_fibonacci.py`](../../examples/reliable_delivery/test_fibonacci.py), checks that every number arrives once, in order:

```python
from fibonacci import FibonacciNumber, guardian
from ohra.testkit import ActorTestKit, TestProbe


async def test_every_number_is_processed_once_in_order(testkit: ActorTestKit):
    processed: TestProbe[FibonacciNumber] = testkit.create_test_probe()
    testkit.spawn(guardian(processed.ref))

    numbers = await processed.receive_messages(1001)
    a, b = 0, 1
    for n, number in enumerate(numbers):
        assert number == FibonacciNumber(n, a)
        a, b = b, a + b
```

`pytest examples/reliable_delivery` prints `5 passed`, with the durable queue's test [below](#a-durable-queue-on-a-store), the [work-pulling example](#work-pulling)'s and the [sharding example](#sharding)'s.

> **Coming from Apache Pekko**
>
> - The API is actor-typed's `pekko.actor.typed.delivery` in snake_case: `ProducerController`, `ConsumerController`, `WorkPullingProducerController` and `DurableProducerQueue`, each with its messages nested in it, importable from `ohra` and `ohra.delivery`. Cluster-sharding-typed's `ShardingProducerController` and `ShardingConsumerController` are importable from `ohra`, `ohra.cluster.sharding` and `ohra.cluster.sharding.delivery`.
> - `EventSourcedProducerQueue[A](persistenceId)` is `DurableStateProducerQueue.apply(persistence_id, store)`: the same queue, with its state written to a durable-state store, as ohra has no event sourcing.
> - `ProducerController[A](producerId, durableQueueBehavior = None)` is `ProducerController.apply(producer_id)`, `WorkPullingProducerController[A](producerId, workerServiceKey, durableQueueBehavior = None)` is `WorkPullingProducerController.apply(producer_id, worker_service_key)`, and `ConsumerController[A]()` is `ConsumerController.apply()`, each taking `A` from the annotation or the service key. `ShardingProducerController[A](producerId, region, durableQueueBehavior = None)` is `ShardingProducerController.apply(producer_id, region)`, and `ShardingConsumerController(start => behavior)` is `ShardingConsumerController.apply(lambda start: behavior)`, and `ShardingConsumerController.withSettings(settings)(f)` is `apply(f, settings)`. `ConsumerController.Confirmed`, an object, is the value `ConsumerController.CONFIRMED`.
> - The settings are frozen dataclasses passed to `apply`, with durations in seconds, not `pekko.reliable-delivery` in the config.
> - Large messages are not chunked, and several Pekko defects are fixed, in work pulling and in sharding. [Appendix B](appendix-deviations.md) has the full list.

## How it works

### The protocol

The producer controller wraps each message in a `SequencedMessage` with a sequence number, from 1 up with no gaps, and sends it to the consumer controller. The consumer controller answers with a `Request`: the highest number confirmed so far, and the highest it may be sent. The first message goes without waiting for a `Request`, and the consumer controller answers it with a window of `flow_control_window` messages, 50 by default. Then it asks for more each time half of the window has been confirmed:

```mermaid
sequenceDiagram
  participant P as producer
  participant PC as producer controller
  participant CC as consumer controller
  participant C as consumer
  P->>PC: Start(producer)
  C->>CC: Start(deliver_to)
  CC->>PC: RegisterConsumer(consumer controller)
  PC->>P: RequestNext(1)
  P->>PC: message 1, to send_next_to
  PC->>CC: SequencedMessage(1, first)
  CC->>PC: Request(confirmed 0, up to 50)
  CC->>C: Delivery(1)
  PC->>P: RequestNext(2)
  P->>PC: message 2
  PC->>CC: SequencedMessage(2)
  Note over CC: stashed until 1 is confirmed
  PC->>P: RequestNext(3)
  C->>CC: Confirmed
  CC->>PC: Request(confirmed 1, up to 50)
  CC->>C: Delivery(2)
  Note over CC,PC: at 25 confirmed, Request(confirmed 25, up to 75)
```

The producer controller sends a `RequestNext` as long as the window has room. When it has sent up to the requested number it stops asking, and the producer waits until the next `Request` makes room. The consumer controller stashes the messages that arrive while the consumer works on one, up to `flow_control_window` of them, and hands them over one at a time.

The producer controller keeps every message it has sent until a `Request` or an `Ack` confirms it, and drops it then. So the window also bounds how many messages it holds in memory.

### The producer side

`ProducerController.apply(producer_id, durable_queue_behavior=None, settings=None)` is the producer controller's behavior. The producer sends it `Start(producer)`, where `producer` is a ref for `RequestNext`, usually a message adapter. A `RequestNext` has:

- **`send_next_to`**: tell one message here. It is a ref of the message type, `A`.
- **`ask_next_to`**: or send one `MessageWithConfirmation(message, reply_to)` here, to be told when it has been handled ([below](#ask-from-the-producer)).
- **`producer_id`**, **`current_seq_nr`** and **`confirmed_seq_nr`**: the producer's id, the number the next message will get, and the highest confirmed so far.

The producer sends one message for each `RequestNext`. A message sent when there is no demand fails the producer controller. A `Start` from a new producer replaces the old one, and the new one is sent a `RequestNext` if one was outstanding, so a restarted producer can carry on. The producer and its controller must be on the same node: a `Start` that replaces the producer with a ref to another node fails the producer controller with `ValueError`, and with a first `Start` from another node, the producer controller fails when it sends the `RequestNext`, which cannot cross nodes.

### Ask from the producer

Sending to `ask_next_to` instead of `send_next_to` gets a reply: the message's sequence number, once the consumer has confirmed it. With a [durable queue](#the-durable-queue), the reply comes once the message is stored, which may be before the consumer has processed it. This is [`test_ask.py`](../../examples/reliable_delivery/test_ask.py), with probes for the producer and the consumer, which shows the messages each side gets:

```python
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
```

An actor asks with `ctx.ask(request.ask_next_to, lambda reply_to: ProducerController.MessageWithConfirmation(msg, reply_to), adapt, timeout)`; `TestProducerWithAsk` in [`tests/delivery/support.py`](../../tests/delivery/support.py) is one. The reply does not replace the `RequestNext`: the producer still waits for the next one before it sends again. A message sent with `ask_next_to` is marked for an `Ack`, so the consumer controller tells the producer controller as soon as it is confirmed, without waiting for the next `Request`.

### The consumer side

`ConsumerController.apply(service_key=None, settings=None)` is the consumer controller's behavior. The consumer sends it `Start(deliver_to)`, and gets each message as a `Delivery(message, confirm_to, producer_id, seq_nr)`. It confirms with `confirm_to.tell(ConsumerController.CONFIRMED)`, at once or later, after some work of its own: the next `Delivery` comes only after the confirmation. Messages that arrive before the `Start` are stashed and delivered after it.

The consumer controller watches the consumer and stops when it stops. A `Start` from a new consumer replaces the old one, so a consumer that restarts can send `Start` again. `DeliverThenStop()` stops the consumer controller once the messages it has received are delivered and confirmed. The consumer and its controller must be on the same node: a `Start` with a ref to another node fails the consumer controller with `ValueError`.

### Connecting the two

The producer controller needs to know where to send. Either side can make the connection:

- **`ConsumerController.RegisterToProducerController(producer_controller)`**, told to the consumer controller, which sends `ProducerController.RegisterConsumer(self)` to the producer controller, and sends it again on its retry timer until the first message arrives.
- **`ProducerController.RegisterConsumer(consumer_controller)`**, told to the producer controller directly, as the test above does.

It is the application's job to get the ref from one side to the other: in an ordinary message, or through the receptionist. `ConsumerController.apply(service_key)` registers the consumer controller with the receptionist under that key. The producer controller sends nothing before it has both its `Start` and a consumer controller, so either may come first.

Neither controller watches the other. To recover from a crash on one side, watch the other side's controller and connect a new one:

- **A new consumer controller.** On `RegisterConsumer` from a new consumer controller, the producer controller sends it every message not yet confirmed, starting again from the first of them. Some may already have been processed by the old consumer.
- **A new producer controller.** Its first message is marked first, and the consumer controller follows it from that message on, dropping the old producer. The new producer controller starts from sequence number 1 unless a durable queue gives it its state back.

### Lost messages

Lost messages are found and resent by the consumer controller's requests, never pushed by the producer controller on its own, except the first:

- **A gap.** A message with a higher number than expected makes the consumer controller send `Resend(from_seq_nr)` and drop everything until the missing message arrives. The producer controller sends again every unconfirmed message from that number on.
- **Silence.** While it waits for messages, the consumer controller sends its last `Request` again every `resend_interval_min` seconds, 2 by default, and the interval grows by half each time nothing arrives, up to `resend_interval_max`, 30. The producer controller answers a repeated `Request` by sending its unconfirmed messages again. So a lost last message, or a lost `Request`, is made up for.
- **The first message.** Until the first message is confirmed, the producer controller sends it again every `durable_queue_resend_first_interval` seconds, 1 by default, since there is no `Request` yet to repeat.
- **Duplicates.** A message whose number was already received is dropped by the consumer controller.

With `only_flow_control=True` in the consumer controller's settings, lost messages are not resent. The producer controller learns it from the first `Request`, and from then on keeps nothing once a message is sent; the messages sent before that `Request` are kept until it comes. A gap is delivered as it is. Flow control still works. This suits a producer and a consumer on the same node, where messages are lost only when an actor stops.

### Across nodes

The producer controller and the consumer controller may be on different nodes, with the producer next to its controller and the consumer next to its own. Their messages (`SequencedMessage`, `Request`, `Resend`, `Ack` and `RegisterConsumer`) are registered for remoting, and the producer's messages cross inside `SequencedMessage`, so their type must be `@remotable` ([chapter 4](04-remoting.md)). One that is not fails the producer controller with `SerializationError` when it sends it, and the producer controller stops. [`tests/delivery/test_reliable_delivery_remote.py`](../../tests/delivery/test_reliable_delivery_remote.py) runs both across two nodes, and drops what one node sends to the other for a while, to show the messages being resent.

### Delivery semantics

As long as neither the producer nor the consumer crashes, the messages reach the consumer in the order they were sent to the producer controller, without loss or duplicates: effectively once, with no deduplication of your own.

The unconfirmed messages are in the producer controller's memory. If the producer's process crashes, they are lost. A [durable queue](#the-durable-queue) keeps them, and a producer controller started again with the same queue sends them again. Some may have been processed already, when the crash came after the confirmation but before the queue had stored it, so delivery is at least once.

If the consumer crashes, a new consumer controller registered with the same producer controller gets every unconfirmed message again, and the old consumer may have processed some of them. That is at least once too.

### The durable queue

`ProducerController.apply(producer_id, durable_queue_behavior)` spawns the durable queue as its child `durable`, watches it, and asks it for its state before it starts. With the state loaded, it sends the unconfirmed messages again before it asks the producer for new ones. The queue speaks `DurableProducerQueue`'s protocol:

| Message | Sent | Reply |
|---|---|---|
| `LoadState(reply_to)` | once, when the producer controller starts | the `State` |
| `StoreMessageSent(sent, reply_to)` | before each message is sent; `sent` is a `MessageSent(seq_nr, message, ack, confirmation_qualifier, timestamp_millis)` | `StoreMessageSentAck(stored_seq_nr)` once stored |
| `StoreMessageConfirmed(seq_nr, confirmation_qualifier, timestamp_millis)` | when the confirmed number goes up | none |

The producer controller asks with a timeout of `durable_queue_request_timeout` seconds and asks again on a timeout, so `StoreMessageSent` may come twice for one message and the queue should store it once. After `durable_queue_retry_attempts` attempts it fails with `TimeoutError`. If the queue stops, the producer controller fails too. `StoreMessageConfirmed` is not waited for: the confirmation is stored behind, which is where a duplicate after a crash comes from.

`State(current_seq_nr, highest_confirmed_seq_nr, confirmed_seq_nr, unconfirmed)` is what the queue holds, and `State.empty()` is the state of a new producer. Its `add_message_sent`, `confirmed` and `cleanup` return the state after a store, a confirmation and a cleanup, as a queue applies them. The confirmation qualifier is `DurableProducerQueue.NO_QUALIFIER` for point to point.

A durable queue costs a store before every message, so use one only where losing the unconfirmed messages on a crash is not acceptable. `test_durable_producer_queue` in [`tests/delivery/support.py`](../../tests/delivery/support.py), Pekko's `TestDurableProducerQueue`, is an in-memory one for tests of your own.

### A durable queue on a store

`DurableStateProducerQueue.apply(persistence_id, store, settings=None)` is Pekko's `EventSourcedProducerQueue` on [persistence](03-persistence.md): its `State` is saved with `Behaviors.persisted` to any `Store`, `SqliteStore` on one host and `PostgresStore` on a cluster. This is [`test_durable_queue.py`](../../examples/reliable_delivery/test_durable_queue.py): a producer controller stopped before the consumer confirmed anything, and started again on the same queue, sends both messages again:

```python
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
```

- **The whole state is written, every time.** Pekko's queue stores an event for each message and each confirmation; ohra has no events, so it writes the whole `State` before each message is sent and after each confirmation. A write costs more the more messages are unconfirmed, which the flow control window bounds.
- **One producer per `persistence_id`.** Two producers must not use one id at the same time. Run the producer as a [cluster singleton](06-singleton.md), or give each node an id of its own. A second writer's save fails with `RevisionConflictError`, and its queue restarts and reloads.
- **The messages must fit the store's codec.** The default codec is pickle, so a message must pickle. One that does not makes the write fail.
- **A failing store restarts the queue with backoff**, from 1 second (or `restart_max_backoff`, if less) up to `restart_max_backoff`. It reloads what was committed. The producer controller asks again on its timeout, and a `StoreMessageSent` the store had committed before it failed is acknowledged, not stored twice. If the store stays down, the producer controller gives up after `durable_queue_retry_attempts` and fails.
- **Old confirmation entries are removed.** The queue keeps the highest confirmed number for each confirmation qualifier. An entry unused for `cleanup_unused_after` is removed once its qualifier has no unconfirmed message, checked when the queue starts and every `cleanup_unused_after / 2` after. Point to point has one qualifier, `NO_QUALIFIER`; work pulling and sharding have one for each worker or entity.

### Settings

`DurableStateProducerQueue.Settings`, with Pekko's defaults:

| Setting | Default | What it does |
|---|---|---|
| `restart_max_backoff` | `10.0` | seconds: the longest backoff before the queue restarts after a store failure |
| `cleanup_unused_after` | `3600.0` | seconds a confirmation entry may go unused before it is removed |

`ProducerController.Settings`, with Pekko's defaults:

| Setting | Default | What it does |
|---|---|---|
| `durable_queue_request_timeout` | `3.0` | seconds to wait for the durable queue's reply before asking again |
| `durable_queue_retry_attempts` | `10` | attempts before the producer controller fails |
| `durable_queue_resend_first_interval` | `1.0` | seconds between two sends of the first message, until it is confirmed |

`ConsumerController.Settings`, with Pekko's defaults:

| Setting | Default | What it does |
|---|---|---|
| `flow_control_window` | `50` | messages in flight between the controllers; more are requested when half of the window has been confirmed |
| `resend_interval_min` | `2.0` | seconds before the first repeated `Request` when nothing arrives |
| `resend_interval_max` | `30.0` | the longest interval between two repeated `Request`s |
| `only_flow_control` | `False` | do not resend lost messages, only control the flow |

Each `apply` takes its settings as an argument, and `None` means the defaults:

```python
from ohra import Behavior, ConsumerController

settings = ConsumerController.Settings(flow_control_window=20, resend_interval_min=0.5)
consumer_controller: Behavior[ConsumerController.Command[str]] = ConsumerController.apply(
    settings=settings
)
```

### Limits

Each message crosses as one frame, as every message does, so it has to fit in remoting's 16 MiB frame, and a large one holds up the connection, heartbeats included, while it is written. Pekko can split large messages into chunks; ohra does not, so send a key to data stored elsewhere instead.

## Work pulling

In work pulling, workers pull jobs from a shared work manager at their own pace, where a manager that pushed jobs to them would not know how busy each one is. Each job goes to one of the workers that have asked for one, chosen at random, so two jobs in a row may go to two workers and be processed in any order. Use it where the order of the jobs does not matter.

### The picture

The producer sends its jobs to a `WorkPullingProducerController`. Each worker runs a consumer controller made with `ConsumerController.apply(service_key)`, which registers it with the [receptionist](02-actor-system.md#receptionist) under the key. The work-pulling controller subscribes to the same key, and for each worker that registers it spawns a child `ProducerController` and connects it to the worker's consumer controller. So each worker is point-to-point delivery, as above, and the work-pulling controller is the producer of all of them:

```mermaid
flowchart LR
  P[producer] --> WPC[work-pulling producer controller]
  WPC --> PC1[producer controller] --> CC1[consumer controller] --> W1[worker]
  WPC --> PC2[producer controller] --> CC2[consumer controller] --> W2[worker]
  CC1 -. registers .-> R[(receptionist)]
  CC2 -. registers .-> R
  WPC -. subscribes .-> R
```

Workers come and go with their registrations, from any node of the [cluster](05-cluster.md), as the cluster receptionist spreads them. The producer must be on the work-pulling controller's node, as with a producer controller, and each worker on its consumer controller's node.

### An example

Pekko's `WorkPullingDocExample`, in [`examples/reliable_delivery/image_converter.py`](../../examples/reliable_delivery/image_converter.py): image converters are the workers, and an image work manager hands them the conversion jobs. Each converter also tells each job it converted to `converted`, so that a test can see them:

```python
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
```

- **The worker is a plain consumer.** `ConsumerController.apply(SERVICE_KEY)` registers the consumer controller with the receptionist, and the converter confirms each job as in point to point. It never names the work manager.
- **`WorkPullingProducerController.apply(producer_id, worker_service_key)`** is the work-pulling controller's behavior, its `A` taken from the key. `Start(producer)` starts it, as a producer controller's `Start` does.
- **`RequestNext(send_next_to, ask_next_to)`** comes each time the producer may send one job. It has no sequence numbers, as each worker's producer controller numbers its own.
- **The work manager stashes** the `Convert` requests that come while it has no `RequestNext`, up to 1000, and sends one job for each `RequestNext`. The two `Start`s take message adapters, so that the `RequestNext` and the `Delivery` arrive in the work manager's and the converter's own protocols.

The test, [`test_image_converter.py`](../../examples/reliable_delivery/test_image_converter.py), sends five images to a work manager with two converters, and checks that each is converted once:

```python
from image_converter import Convert, ConversionJob, image_converter, image_work_manager
from ohra.testkit import ActorTestKit, TestProbe


async def test_every_job_is_converted_once(testkit: ActorTestKit):
    converted: TestProbe[ConversionJob] = testkit.create_test_probe()
    testkit.spawn(image_converter(converted.ref))
    testkit.spawn(image_converter(converted.ref))
    manager = testkit.spawn(image_work_manager())

    images = [bytes([n]) for n in range(5)]
    for image in images:
        manager.tell(Convert("png", "jpeg", image))

    jobs = await converted.receive_messages(5)
    assert sorted(job.image for job in jobs) == images
    assert len({job.result_id for job in jobs}) == 5
    await converted.expect_no_message()
```

### How the jobs flow

The work-pulling controller sends the producer a `RequestNext` whenever any worker has demand, that is, whenever a worker's producer controller has asked it for a message. It sends the job to one of those workers at random, and asks again at once if another worker still has demand; otherwise it waits for the next worker to ask. A worker's producer controller asks while the worker's flow control window has room, so a slow worker, whose window fills up, gets fewer jobs, and the workers together set the pace.

The workers with demand may all leave between the `RequestNext` and the job. The job is then buffered, and sent when a worker has demand again. Up to `buffer_size` jobs are buffered, and one more fails the work-pulling controller with `ValueError`.

`GetWorkerStats(reply_to)` is answered with `WorkerStats(number_of_workers)`, the workers registered at the moment.

### Ask from the producer with work pulling

A job sent as `MessageWithConfirmation(message, reply_to)` to the `RequestNext`'s `ask_next_to` is replied with `Done` once the worker has confirmed it, or, with a durable queue, once the job is stored. An actor asks with `ctx.ask(request.ask_next_to, lambda reply_to: WorkPullingProducerController.MessageWithConfirmation(job, reply_to), adapt, timeout)`, as with a producer controller. The reply does not replace the `RequestNext`.

### When a worker leaves

A worker leaves when its consumer controller stops, or when its node leaves the cluster or is downed and removed, since the receptionist drops its registration then. The work-pulling controller stops that worker's producer controller and sends the jobs the worker had not confirmed to the other workers, in any order. When no other worker has demand they wait in the same buffer as the producer's jobs, and count toward `buffer_size`, so a `buffer_size` below a worker's flow-control window can end in the full-buffer `ValueError`. The old worker may have processed some of them before it left, so they may be processed twice. A worker on an unreachable node stays registered, and keeps its unconfirmed jobs, until its node is downed and removed.

### Work pulling delivery semantics

As long as neither the producer nor a worker crashes or leaves, each job reaches one worker, without loss or duplicates. The unconfirmed jobs are in the work-pulling controller's memory, so they are lost if its process crashes, unless it has a durable queue. A worker that leaves has its unconfirmed jobs sent to the others, and some may have been processed already: at least once.

### The durable queue with work pulling

`WorkPullingProducerController.apply(producer_id, worker_service_key, durable_queue_behavior)` takes the same durable queue as a producer controller, spawned as its child `durable`. The queue is the work-pulling controller's, not the workers': it stores each job before it is sent, with its worker's confirmation qualifier, the name of the worker's producer controller, and each confirmation with the same qualifier. So the queue holds one confirmed number for each worker. Started again on the same queue, the work-pulling controller sends the unconfirmed jobs again, to whichever workers have demand, before it asks the producer for new ones. They wait in the buffer until then, which is made larger by their number for as long as that controller runs, so any number of them fits on top of `buffer_size`. Some may have been processed already, when the crash came before their confirmation was stored: at least once. The entries of workers that are gone are removed after `cleanup_unused_after`, as [above](#a-durable-queue-on-a-store).

The image work manager with a durable queue in SQLite, as Pekko's example has it:

```python
from image_converter import SERVICE_KEY, ConversionJob
from ohra import (
    Behavior,
    DurableProducerQueue,
    DurableStateProducerQueue,
    SqliteStore,
    WorkPullingProducerController,
)

store = SqliteStore[DurableProducerQueue.State[ConversionJob]]("work.db")
producer_controller: Behavior[WorkPullingProducerController.Command[ConversionJob]] = (
    WorkPullingProducerController.apply(
        "workManager", SERVICE_KEY, DurableStateProducerQueue.apply("ImageWorkManager", store)
    )
)
```

A job that is handed over from a worker that left is stored again, with its new worker's qualifier, and then confirmed under its old one. [`tests/delivery/test_work_pulling_with_durable_state_producer_queue.py`](../../tests/delivery/test_work_pulling_with_durable_state_producer_queue.py) stops the work-pulling controller, and its workers, and starts them again on one queue.

### Work pulling across nodes

The jobs cross nodes inside each worker's `SequencedMessage`, so their type must be `@remotable` ([chapter 4](04-remoting.md)). One that is not fails that worker's producer controller with `SerializationError`, and it stops. The work-pulling controller does not watch its children, as in Pekko, so the worker stays registered with the job unconfirmed and no demand: `GetWorkerStats` still counts it, it gets no more jobs, and its job is not handed over until the worker deregisters. With only remote workers the producer is never asked again, and the only sign is one actor-failure log. [`tests/delivery/test_work_pulling_cluster.py`](../../tests/delivery/test_work_pulling_cluster.py) runs the work-pulling controller on one node and a worker on another, and makes that node leave, so that its unconfirmed jobs go to a worker on the first node.

### Work pulling settings

`WorkPullingProducerController.Settings`, with Pekko's defaults:

| Setting | Default | What it does |
|---|---|---|
| `buffer_size` | `1000` | jobs buffered while no worker has demand; one more fails the work-pulling controller |
| `internal_ask_timeout` | `60.0` | seconds a job sent to a worker may wait for its confirmation before the timeout is logged; the job stays unconfirmed and is resent if the worker leaves |
| `producer_controller_settings` | `ProducerController.Settings()` | the settings of each worker's producer controller, and of the durable queue's timeouts and retries |

```python
from ohra import WorkPullingProducerController

settings = WorkPullingProducerController.Settings(buffer_size=100, internal_ask_timeout=10.0)
```

## Sharding

Reliable delivery to [sharded](07-sharding.md) entities: a producer sends messages to any entity by its id, and each entity confirms the messages it has processed. The producer sends to a `ShardingProducerController`, and each entity is a `ShardingConsumerController` around the consumer. One sharding producer controller per node can send to every entity of a type, and nothing needs registering between the two sides.

### The sharding picture

The sharding producer controller spawns one child producer controller per entity, named by the entity id quoted as a shard quotes its entities' names. The child's messages go to the [region](07-sharding.md#how-it-works) on its node, each wrapped in a `ShardingEnvelope` with the entity id, and the region takes them to the entity wherever it runs. So each entity is point-to-point delivery, as above, and the sharding producer controller is the producer of all of them:

```mermaid
flowchart LR
  P[producer] --> SPC[sharding producer controller]
  SPC --> PC1[producer controller for entity-1]
  SPC --> PC2[producer controller for entity-2]
  PC1 --> R[(region)]
  PC2 --> R
  R --> E1[entity-1: sharding consumer controller] --> CC1[consumer controller] --> C1[consumer]
  R --> E2[entity-2: sharding consumer controller] --> CC2[consumer controller] --> C2[consumer]
```

The entity's behavior is `ShardingConsumerController.apply(consumer_behavior)`. It spawns the consumer as its child `consumer`, from `consumer_behavior` given the ref to send `ConsumerController.Start` to, and for each producer controller that sends to it a consumer controller named `consumerController-` and the quoted producer id. The child producer controller's producer id is the sharding producer controller's, a dash and the entity id, so a sharding producer controller `todo-producer` sends to the entity `list-1` as the producer `todo-producer-list-1`, which is the `producer_id` of each `Delivery`. An entity takes messages from several sharding producer controllers, one consumer controller for each. The producer must be on its sharding producer controller's node, as with a producer controller, and the consumer is on its entity's.

### A sharding example

Pekko's `ShardingDocExample`, in [`examples/reliable_delivery/todo_list.py`](../../examples/reliable_delivery/todo_list.py): each todo list is an entity that saves its whole state to a database on every change, and confirms the update once the save has completed. A todo service sends the updates:

```python
from dataclasses import dataclass
from typing import Any, Protocol

from ohra import (
    ActorContext,
    ActorRef,
    Behavior,
    Behaviors,
    Cluster,
    ClusterSharding,
    ConsumerController,
    Done,
    Entity,
    EntityTypeKey,
    Failure,
    ShardingConsumerController,
    ShardingProducerController,
    Success,
    Try,
    remotable,
)

# the consumer


@dataclass(frozen=True)
class State:
    tasks: tuple[str, ...]


class DB(Protocol):
    async def save(self, id: str, value: State) -> Done: ...
    async def load(self, id: str) -> State: ...


@remotable
@dataclass(frozen=True)
class AddTask:
    item: str


@remotable
@dataclass(frozen=True)
class CompleteTask:
    item: str


type TodoCommand = AddTask | CompleteTask


@dataclass(frozen=True)
class InitialState:
    state: State


@dataclass(frozen=True)
class SaveSuccess:
    confirm_to: ActorRef[ConsumerController.Confirmed]


@dataclass(frozen=True)
class DBError:
    cause: Exception


@dataclass(frozen=True)
class CommandDelivery:
    command: TodoCommand
    confirm_to: ActorRef[ConsumerController.Confirmed]


type TodoListMessage = InitialState | SaveSuccess | DBError | CommandDelivery


def todo_list(
    id: str, db: DB, consumer_controller: ActorRef[ConsumerController.Start[TodoCommand]]
) -> Behavior[TodoListMessage]:
    @Behaviors.setup
    def setup(ctx: ActorContext[TodoListMessage]) -> Behavior[TodoListMessage]:
        def adapt_load(result: Try[State]) -> TodoListMessage:
            match result:
                case Success(value):
                    return InitialState(value)
                case Failure(cause):
                    return DBError(cause)

        ctx.pipe_to_self(db.load(id), adapt_load)

        @Behaviors.receive_message
        def start(msg: TodoListMessage) -> Behavior[TodoListMessage]:
            match msg:
                case InitialState(state):

                    def adapt_delivery(
                        delivery: ConsumerController.Delivery[TodoCommand],
                    ) -> TodoListMessage:
                        return CommandDelivery(delivery.message, delivery.confirm_to)

                    delivery_adapter = ctx.message_adapter(adapt_delivery)
                    consumer_controller.tell(ConsumerController.Start(delivery_adapter))
                    return active(ctx, id, db, state)
                case DBError(cause):
                    raise cause
                case _:
                    return Behaviors.unhandled

        return start

    return setup


def active(
    ctx: ActorContext[TodoListMessage], id: str, db: DB, state: State
) -> Behavior[TodoListMessage]:
    @Behaviors.receive_message
    def on_message(msg: TodoListMessage) -> Behavior[TodoListMessage]:
        match msg:
            case CommandDelivery(AddTask(item), confirm_to):
                new_state = State((*state.tasks, item))
                save(ctx, id, db, new_state, confirm_to)
                return active(ctx, id, db, new_state)
            case CommandDelivery(CompleteTask(item), confirm_to):
                new_state = State(tuple(task for task in state.tasks if task != item))
                save(ctx, id, db, new_state, confirm_to)
                return active(ctx, id, db, new_state)
            case SaveSuccess(confirm_to):
                confirm_to.tell(ConsumerController.CONFIRMED)
                return Behaviors.same
            case DBError(cause):
                raise cause
            case _:
                return Behaviors.unhandled

    return on_message


def save(
    ctx: ActorContext[TodoListMessage],
    id: str,
    db: DB,
    new_state: State,
    confirm_to: ActorRef[ConsumerController.Confirmed],
) -> None:
    def adapt(result: Try[Done]) -> TodoListMessage:
        match result:
            case Success():
                return SaveSuccess(confirm_to)
            case Failure(cause):
                return DBError(cause)

    ctx.pipe_to_self(db.save(id, new_state), adapt)


# the producer


@dataclass(frozen=True)
class Accepted:
    pass


@dataclass(frozen=True)
class Rejected:
    pass


@dataclass(frozen=True)
class MaybeAccepted:
    pass


type Response = Accepted | Rejected | MaybeAccepted


@dataclass(frozen=True)
class UpdateTodo:
    list_id: str
    item: str
    completed: bool
    reply_to: ActorRef[Response]


@dataclass(frozen=True)
class WrappedRequestNext:
    request_next: ShardingProducerController.RequestNext[TodoCommand]


@dataclass(frozen=True)
class Confirmed:
    original_reply_to: ActorRef[Response]


@dataclass(frozen=True)
class TimedOut:
    original_reply_to: ActorRef[Response]


type TodoServiceCommand = UpdateTodo | WrappedRequestNext | Confirmed | TimedOut

ASK_TIMEOUT = 5.0


def todo_service(
    producer_controller: ActorRef[ShardingProducerController.Command[TodoCommand]],
) -> Behavior[TodoServiceCommand]:
    @Behaviors.setup
    def setup(ctx: ActorContext[TodoServiceCommand]) -> Behavior[TodoServiceCommand]:
        request_next_adapter = ctx.message_adapter(WrappedRequestNext)
        producer_controller.tell(ShardingProducerController.Start(request_next_adapter))

        @Behaviors.receive_message
        def start(msg: TodoServiceCommand) -> Behavior[TodoServiceCommand]:
            match msg:
                case WrappedRequestNext(next):
                    return service_active(ctx, next)
                case UpdateTodo(reply_to=reply_to):
                    # not hooked up with the sharding producer controller yet
                    reply_to.tell(Rejected())
                    return Behaviors.same
                case _:
                    return Behaviors.unhandled

        return start

    return setup


def service_active(
    ctx: ActorContext[TodoServiceCommand],
    request_next: ShardingProducerController.RequestNext[TodoCommand],
) -> Behavior[TodoServiceCommand]:
    @Behaviors.receive_message
    def on_message(msg: TodoServiceCommand) -> Behavior[TodoServiceCommand]:
        match msg:
            case WrappedRequestNext(next):
                return service_active(ctx, next)
            case UpdateTodo(list_id, item, completed, reply_to):
                if request_next.buffered_for_entities_without_demand.get(list_id, 0) >= 100:
                    reply_to.tell(Rejected())
                else:
                    request_msg: TodoCommand = CompleteTask(item) if completed else AddTask(item)

                    def adapt(result: Try[Done]) -> TodoServiceCommand:
                        match result:
                            case Success():
                                return Confirmed(reply_to)
                            case Failure():
                                return TimedOut(reply_to)

                    ctx.ask(
                        request_next.ask_next_to,
                        lambda ask_reply_to: ShardingProducerController.MessageWithConfirmation(
                            list_id, request_msg, ask_reply_to
                        ),
                        adapt,
                        ASK_TIMEOUT,
                    )
                return Behaviors.same
            case Confirmed(original_reply_to):
                original_reply_to.tell(Accepted())
                return Behaviors.same
            case TimedOut(original_reply_to):
                original_reply_to.tell(MaybeAccepted())
                return Behaviors.same

    return on_message


# initialized with sharding, from the guardian

TYPE_KEY = EntityTypeKey[ConsumerController.SequencedMessage[TodoCommand]]("todo")


def init(ctx: ActorContext[Any], db: DB) -> ActorRef[TodoServiceCommand]:
    system = ctx.system

    region = ClusterSharding(system).init(
        Entity(
            TYPE_KEY,
            lambda entity_context: ShardingConsumerController.apply(
                lambda start: todo_list(entity_context.entity_id, db, start)
            ),
        )
    )

    self_address = Cluster(system).self_member.address
    producer_id = f"todo-producer-{self_address.host}:{self_address.port}"

    producer_controller: ActorRef[ShardingProducerController.Command[TodoCommand]] = ctx.spawn(
        ShardingProducerController.apply(producer_id, region), "producerController"
    )

    return ctx.spawn(todo_service(producer_controller), "producer")
```

- **The entity loads its state first.** `todo_list` sends the consumer controller its `Start` only once the database has answered, so the updates wait in the `ShardingConsumerController`, up to its `buffer_size`, until then. Each update is saved, and confirmed on `SaveSuccess`: the next update comes only after that, so saves never overlap. A database error fails the entity.
- **The service asks.** For each `UpdateTodo`, `todo_service` asks `ask_next_to` with `MessageWithConfirmation(list_id, message, reply_to)`, and answers `Accepted` on the `Done`, which comes once the list has confirmed the update, or `MaybeAccepted` if the ask times out first. It answers `Rejected` before its first `RequestNext`, and when 100 updates are buffered for that list.
- **`init` runs in the guardian.** The entity type's key is for `ConsumerController.SequencedMessage[TodoCommand]`, which is what the region carries. The producer id has the node's address in it, so that each node's sharding producer controller is a producer of its own.
- **The updates are `@remotable`,** since they cross nodes inside `SequencedMessage` when a list lives on another node.

The test, [`test_todo_list.py`](../../examples/reliable_delivery/test_todo_list.py), runs it on a one-node cluster with a database in memory, and checks that each update is saved once, in order, and accepted:

```python
from typing import Any

from todo_list import (
    DB,
    Accepted,
    Response,
    State,
    TodoServiceCommand,
    UpdateTodo,
    init,
)
from ohra import (
    DONE,
    ActorContext,
    ActorRef,
    Behavior,
    Behaviors,
    Cluster,
    ClusterSettings,
    Done,
    Join,
)
from ohra.testkit import MultiNodeConfig, MultiNodeSpec, TestProbe, multi_node_spec

config = MultiNodeConfig()
config.role("node")
config.common_config(cluster=ClusterSettings())


class InMemoryDB(DB):
    """Pekko's ``DB``, faked: every state saved, per list."""

    def __init__(self) -> None:
        self.saved: dict[str, list[State]] = {}

    async def save(self, id: str, value: State) -> Done:
        self.saved.setdefault(id, []).append(value)
        return DONE

    async def load(self, id: str) -> State:
        states = self.saved.get(id)
        return states[-1] if states else State(())


@multi_node_spec(config)
async def test_every_update_is_saved_once_and_accepted(spec: MultiNodeSpec):
    Cluster(spec.system).manager.tell(Join(Cluster(spec.system).self_address))
    db = InMemoryDB()

    services: TestProbe[ActorRef[TodoServiceCommand]] = spec.create_test_probe()

    @Behaviors.setup
    def guardian(ctx: ActorContext[Any]) -> Behavior[Any]:
        services.ref.tell(init(ctx, db))
        return Behaviors.empty

    spec.spawn(guardian)
    service = await services.receive_message()

    async def update(list_id: str, item: str, completed: bool = False) -> Response:
        reply: TestProbe[Response] = spec.create_test_probe()
        service.tell(UpdateTodo(list_id, item, completed, reply.ref))
        return await reply.receive_message(10.0)

    # Rejected until the service has its first RequestNext
    async def first_update_accepted() -> None:
        assert await update("list-1", "milk") == Accepted()

    await spec.await_assert(first_update_accepted)
    assert await update("list-2", "bread") == Accepted()
    assert await update("list-1", "eggs") == Accepted()
    assert await update("list-1", "milk", completed=True) == Accepted()

    assert db.saved == {
        "list-1": [State(("milk",)), State(("milk", "eggs")), State(("eggs",))],
        "list-2": [State(("bread",))],
    }
```

### Demand per entity

`ShardingProducerController.RequestNext(send_next_to, ask_next_to, entities_with_demand, buffered_for_entities_without_demand)` comes each time the producer may send one more message, a `ShardingEnvelope(entity_id, message)` to `send_next_to`. It may go to any entity. A message to one of `entities_with_demand` is sent at once. One to any other entity, a new one included, is buffered in the sharding producer controller until that entity's producer controller asks for it, and `buffered_for_entities_without_demand` counts the buffered messages per entity, so a producer can hold back from an entity that is slow. Up to `buffer_size` messages are buffered in all, and one more fails the sharding producer controller with `ValueError`. The buffer allows several messages for one `RequestNext`, but send one and wait for the next.

A message to a new entity is followed by no `RequestNext` until the entity's producer controller has asked for it, a round trip to the entity. A message buffered for an entity that already has one is followed by a `RequestNext` at once, showing the new count.

`MessageWithConfirmation(entity_id, message, reply_to)`, sent to `ask_next_to`, is replied to with `Done` once the entity has confirmed it, or, with a durable queue, once it is stored. If the entity confirms only after `internal_ask_timeout`, the reply still comes, once the entity has been idle for the longer of `resend_first_unconfirmed_idle_timeout` and `internal_ask_timeout`, checked every half of `resend_first_unconfirmed_idle_timeout`.

### When an entity stops

An entity stops when it is passivated, when its shard is handed off, when its node leaves, or when it fails, and its consumer controllers stop with it. The unconfirmed messages stay with the entity's producer controller, on the producer's node, and are sent again, from the first, when the entity starts again, which the next message sent to it does. If none comes, the first unconfirmed message is sent again once the entity has been idle for `resend_first_unconfirmed_idle_timeout`, 10 seconds by default, and that starts it. The entity may have processed some of them before it stopped. The `ShardingConsumerController` stops when the consumer stops before sending `Start`, and after it when the `Start`'s `deliver_to` terminates.

The entity also watches each producer controller that sends to it, on any node. When one terminates, the entity tells its consumer controller `DeliverThenStop`, so that it delivers what it has received and then stops. Messages from a new producer controller with the same producer id, after a producer restart for example, wait in the entity until the old consumer controller has stopped, and then go to a new one.

### Cleanup and the idle resend

An entity's producer controller with nothing unconfirmed or buffered, idle for `cleanup_unused_after`, 120 seconds by default, is stopped, checked every half of that; its entity sees it terminate and stops the consumer controller for it. A later message to the entity starts a new producer controller, whose first message the entity's new consumer controller follows from sequence number 1. While the old one is still stopping, the new one is named with `!1` after the quoted id.

Every half of `resend_first_unconfirmed_idle_timeout`, each entity with unconfirmed messages and idle for that long has its first unconfirmed message sent again, which is how an entity that stopped gets its messages back when nothing new is sent to it. An entity counts as idle from the last message sent to it, or the last confirmation or demand from it. Idle time is measured on the system scheduler's clock, so [manual time](12-testing.md) drives it in tests.

### The durable queue with sharding

`ShardingProducerController.apply(producer_id, region, durable_queue_behavior)` takes the same durable queue as a producer controller, spawned as its child `durable!`, so that no entity's producer controller can take its name. One queue holds the messages for all the entities: each message is stored before it is sent, with its entity id as the confirmation qualifier, and so is each confirmation, so the queue holds one confirmed number per entity. The stores run one at a time, in order. Started again on the same queue, the sharding producer controller sends the unconfirmed messages again, each to its entity, before it asks the producer for new ones; they are not counted against `buffer_size`, but while they are buffered a message the producer sends to an entity without demand can find the buffer full. Some may have been processed already, when the crash came before their confirmation was stored: at least once.

```python
from todo_list import TodoCommand
from ohra import (
    ActorRef,
    Behavior,
    ConsumerController,
    DurableProducerQueue,
    DurableStateProducerQueue,
    ShardingEnvelope,
    ShardingProducerController,
    SqliteStore,
)


def durable_producer_controller(
    producer_id: str,
    region: ActorRef[ShardingEnvelope[ConsumerController.SequencedMessage[TodoCommand]]],
) -> Behavior[ShardingProducerController.Command[TodoCommand]]:
    store = SqliteStore[DurableProducerQueue.State[TodoCommand]]("todo.db")
    return ShardingProducerController.apply(
        producer_id, region, DurableStateProducerQueue.apply(producer_id, store)
    )
```

With a qualifier per entity, the queue's state has an entry for every entity the producer ever sent to, and `DurableStateProducerQueue` writes the whole state on every store. Its cleanup, [above](#a-durable-queue-on-a-store), keeps that bounded: an entity's entry goes once it has been unused for `cleanup_unused_after` and that entity has no unconfirmed message, whatever the other entities have. Pekko's queue keeps every entry while any entity has an unconfirmed message, which with many entities is nearly always ([appendix B](appendix-deviations.md)). [`tests/cluster/sharding/delivery/test_durable_sharding.py`](../../tests/cluster/sharding/delivery/test_durable_sharding.py) is Pekko's `DurableShardingSpec`.

### Sharding delivery semantics

As long as neither the producer nor the entity crashes, each entity gets the messages sent to it in the order they were sent to the sharding producer controller, without loss or duplicates. There is no order between messages to different entities. The unconfirmed messages are in the sharding producer controller's memory, so they are lost if the producer's process crashes, unless it has a durable queue, and then some may be delivered twice: at least once. An entity that stops, or whose shard moves, gets its unconfirmed messages again, and may have processed some of them already: at least once too.

### Sharding across nodes

The entities run wherever sharding puts them, and the messages cross nodes inside `ShardingEnvelope(entity_id, SequencedMessage)`, so their type must be `@remotable` ([chapter 4](04-remoting.md)). The confirmations come back to each entity's producer controller, and each entity watches its producer controllers across nodes. [`tests/cluster/sharding/delivery/test_sharding_delivery_cluster.py`](../../tests/cluster/sharding/delivery/test_sharding_delivery_cluster.py) runs the producer on one node and every entity on another, with a [role](07-sharding.md#roles), and shows the cases below.

A message that is not `@remotable` does not fail the controllers, since the entity's producer controller only tells the region on its own node. It works while its entity lives on that node, so the failure can first show up after a rebalance, or once another node joins. When the entity is on another node, the region cannot send the message on: it logs `Failed to serialize message [ShardingEnvelope].` as an error, with the `SerializationError` that names the type, drops the message and goes on, as Apache Pekko's remoting does. One over the 16 MiB frame is logged as "Failed to serialize oversized message" and published as `Dropped`. Nothing else on the producer's node is disturbed: the entities the region hosts, and the messages it holds for other entities, carry on. That one entity is held up, though:

- **The message is never delivered.** It stays unconfirmed, so a `MessageWithConfirmation` gets no `Done`, and each resend of it is dropped and logged again, for as long as it is unconfirmed: every second while it is the first message to its entity, when a later message to the entity shows the gap, and on the idle resend.
- **The entity's later messages wait behind it for good.** If it was the first message to a new entity, no `RequestNext` follows it, so the producer may wait for one that never comes.

Every other entity, on any node, keeps receiving its messages.

To recover, make the message's type `@remotable`, or stop the sharding producer controller. Nothing sends the message again then, but the unconfirmed messages of every entity are dropped with it. With a durable queue the message was stored before it was sent, so a sharding producer controller started again on the queue loads it, and it is dropped again until its type is `@remotable`.

### Sharding settings

`ShardingProducerController.Settings`, with Pekko's defaults:

| Setting | Default | What it does |
|---|---|---|
| `buffer_size` | `1000` | messages buffered for entities without demand, in all; one more fails the sharding producer controller |
| `internal_ask_timeout` | `60.0` | seconds a message sent to an entity may wait for its confirmation before the timeout is logged; the message stays unconfirmed |
| `cleanup_unused_after` | `120.0` | seconds an entity's producer controller may be idle, with nothing unconfirmed or buffered, before it is stopped |
| `resend_first_unconfirmed_idle_timeout` | `10.0` | seconds an entity with unconfirmed messages may be idle before its first unconfirmed message is sent again |
| `producer_controller_settings` | `ProducerController.Settings()` | the settings of each entity's producer controller, and of the durable queue's timeouts and retries |

`ShardingConsumerController.Settings`, with Pekko's defaults:

| Setting | Default | What it does |
|---|---|---|
| `buffer_size` | `1000` | messages stashed until the consumer has sent `Start`; one more fails the entity. Messages waiting for a stopping consumer controller count too, and past it they are dropped and resent |
| `consumer_controller_settings` | `ConsumerController.Settings()` | the settings of each consumer controller |

`ShardingProducerController.apply(producer_id, region, durable_queue_behavior, settings)` and `ShardingConsumerController.apply(consumer_behavior, settings)` take them:

```python
from ohra import ShardingConsumerController, ShardingProducerController

producer_settings = ShardingProducerController.Settings(buffer_size=100, cleanup_unused_after=60.0)
consumer_settings = ShardingConsumerController.Settings(buffer_size=100)
```

---

[← Distributed Data](14-distributed-data.md) · [Contents](README.md) · [Appendix A: Apache Pekko names →](appendix-pekko-names.md)
