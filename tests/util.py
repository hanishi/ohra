import asyncio
import logging
from collections.abc import AsyncGenerator, Callable, Generator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import replace
from logging.handlers import BufferingHandler
from typing import Any

from ohra import ActorContext, ActorRef, ActorSystem, Behavior, Behaviors
from ohra.remote import RemoteSettings, WatchFailureDetectorSettings
from ohra.remote.remoting import with_uid
from ohra.testkit.multi_node_spec import free_port as free_port

# RemoteSettings for many nodes in one process: Pekko's intervals, shortened
FAST_REMOTE = RemoteSettings(
    handshake_timeout=1.0,
    handshake_retry_interval=0.05,
    inject_handshake_interval=0.05,
    stop_quarantined_after_idle=0.2,
    remove_quarantined_association_after=0.5,
    shutdown_flush_timeout=0.5,
)


@asynccontextmanager
async def remote_target[T](
    behavior: Behavior[T],
) -> AsyncGenerator[tuple[ActorSystem[Any], ActorRef[T], Callable[[], None]]]:
    """Two nodes that run remote watch: yields node ``a``, a ref on ``a`` to an actor running
    ``behavior`` on node ``b``, and a function that stops that actor."""
    made: asyncio.Future[ActorRef[T]] = asyncio.get_running_loop().create_future()

    @Behaviors.setup
    def guardian(ctx: ActorContext[object]) -> Behavior[object]:
        target = ctx.spawn(behavior, "target")
        made.set_result(target)

        def stop(_: object) -> Behavior[object]:
            ctx.stop(target)
            return Behaviors.same

        return Behaviors.receive_message(stop)

    watch = replace(
        FAST_REMOTE,
        system_message_resend_interval=0.05,
        use_unsafe_remote_features_outside_cluster=True,
        watch_failure_detector=WatchFailureDetectorSettings(
            heartbeat_interval=0.05, unreachable_nodes_reaper_interval=0.05
        ),
    )
    async with (
        ActorSystem(Behaviors.ignore, "a", address=("127.0.0.1", free_port()), remote=watch) as a,
        ActorSystem(guardian, "b", address=("127.0.0.1", free_port()), remote=watch) as b,
    ):
        target = await made
        yield a, a.resolve(with_uid(target.path, target.uid)), lambda: b.tell("stop")


async def eventually(cond: Callable[[], bool], timeout: float = 1.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not cond():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.002)


def suspending(
    log: list[str], started: asyncio.Event, *first: int
) -> Callable[[], AsyncGenerator[int, None]]:
    """An upstream for ``Source.from_async_iterable``: yields ``first``, sets ``started`` and
    suspends for good inside its pull; closing it appends "closed" to ``log``."""

    async def gen() -> AsyncGenerator[int, None]:
        try:
            for x in first:
                yield x
            started.set()
            await asyncio.Event().wait()  # never set
            yield -1
        finally:
            log.append("closed")

    return gen


@contextmanager
def errors_logged(logger: str = "ohra.actor") -> Generator[list[logging.LogRecord]]:
    """The records at ERROR and above that ``logger`` and its children log inside the block."""
    handler = BufferingHandler(2**31)  # never flushes, so the buffer keeps every record
    handler.setLevel(logging.ERROR)
    logging.getLogger(logger).addHandler(handler)
    try:
        yield handler.buffer
    finally:
        logging.getLogger(logger).removeHandler(handler)


class TestClock:
    """Pekko's ``TestClock.scala``: a controlled clock for recency windows, in seconds."""

    __test__ = False

    def __init__(self) -> None:
        self.now: float = 0.0

    def tick(self) -> None:
        self.now += 1.0

    def __call__(self) -> float:
        return self.now
