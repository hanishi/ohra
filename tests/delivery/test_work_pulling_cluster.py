"""Work pulling across two nodes, which no Apache Pekko spec covers: the work-pulling controller
and its producer on node 1, workers on either node, found through the cluster receptionist."""

from __future__ import annotations

from contextlib import AsyncExitStack
from dataclasses import dataclass
from typing import Any

from ohra import (
    ActorRef,
    ActorSystem,
    Behavior,
    ConsumerController,
    ServiceKey,
    WorkPullingProducerController,
    remotable,
)
from ohra.cluster.core import Cluster, Leave
from ohra.testkit import TestProbe

from ..cluster.receptionist.test_cluster_receptionist_spec import cluster_of_two, probe, spawn


@remotable
@dataclass(frozen=True)
class Job:
    payload: str


type Command = WorkPullingProducerController.Command[Job]
type RequestNext = WorkPullingProducerController.RequestNext[Job]
type Delivery = ConsumerController.Delivery[Job]
type ConsumerCommand = ConsumerController.Command[Job]

WORKER_SERVICE_KEY: ServiceKey[ConsumerCommand] = ServiceKey("worker")


def spawn_controller(system: ActorSystem[Any]) -> ActorRef[Command]:
    behavior: Behavior[Command] = WorkPullingProducerController.apply("p-1", WORKER_SERVICE_KEY)
    return spawn(system, behavior)


def spawn_worker(system: ActorSystem[Any]) -> TestProbe[Delivery]:
    """A worker's consumer controller on ``system``, delivering to the probe returned."""
    consumer: TestProbe[Delivery] = probe(system)
    behavior: Behavior[ConsumerCommand] = ConsumerController.apply(WORKER_SERVICE_KEY)
    spawn(system, behavior).tell(ConsumerController.Start(consumer.ref))
    return consumer


async def await_workers_registered(
    system: ActorSystem[Any], controller: ActorRef[Command], count: int
) -> None:
    stats: TestProbe[WorkPullingProducerController.WorkerStats] = probe(system)

    async def check() -> None:
        controller.tell(WorkPullingProducerController.GetWorkerStats(stats.ref))
        assert (await stats.receive_message()).number_of_workers == count

    await stats.await_assert(check, 10)


async def test_jobs_reach_a_worker_on_another_node() -> None:
    async with AsyncExitStack() as stack:
        node1, node2 = await cluster_of_two(stack)
        controller = spawn_controller(node1)
        producer: TestProbe[RequestNext] = probe(node1)
        controller.tell(WorkPullingProducerController.Start(producer.ref))

        consumer2 = spawn_worker(node2)
        await await_workers_registered(node1, controller, 1)

        for payload in ("a", "b", "c"):
            (await producer.receive_message()).send_next_to.tell(Job(payload))
            delivery = await consumer2.receive_message()
            assert delivery.message == Job(payload)
            delivery.confirm_to.tell(ConsumerController.CONFIRMED)


async def test_the_jobs_of_a_worker_whose_node_leaves_go_to_another_worker() -> None:
    async with AsyncExitStack() as stack:
        node1, node2 = await cluster_of_two(stack)
        controller = spawn_controller(node1)
        producer: TestProbe[RequestNext] = probe(node1)
        controller.tell(WorkPullingProducerController.Start(producer.ref))

        consumer2 = spawn_worker(node2)
        await await_workers_registered(node1, controller, 1)

        # node 2's worker is the only one: it gets every job and confirms none
        for payload in ("a", "b", "c"):
            (await producer.receive_message()).send_next_to.tell(Job(payload))
        assert (await consumer2.receive_message()).message == Job("a")
        await producer.receive_message()

        consumer1 = spawn_worker(node1)
        await await_workers_registered(node1, controller, 2)

        Cluster(node1).manager.tell(Leave(Cluster(node2).self_address))
        await await_workers_registered(node1, controller, 1)

        # the unconfirmed jobs are resent to node 1's worker, in any order
        received: set[Job] = set()
        for _ in range(3):
            delivery = await consumer1.receive_message()
            received.add(delivery.message)
            delivery.confirm_to.tell(ConsumerController.CONFIRMED)
        assert received == {Job("a"), Job("b"), Job("c")}
