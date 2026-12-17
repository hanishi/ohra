"""Apache Pekko's EventSourcedProducerQueueSpec, on ``DurableStateProducerQueue``: Pekko's journal
probe is a store that tells a probe each write, and each test asserts the whole state written
where Pekko asserts the event, and the revision where it asserts the sequence number. ManualTime
drives the cleanup timer and the backoff of a restart. The tests after the port are ohra's: the
cleanup condition (ohra's differs from Pekko's, see appendix B), the initial cleanup, a failing
store, and a state kept in a ``SqliteStore``."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ohra import (
    ActorRef,
    DurableProducerQueue,
    DurableStateProducerQueue,
    InMemoryStore,
    SqliteStore,
)
from ohra.testkit import ActorTestKit, ManualTime, TestProbe

PID = "pid-1"
NO_QUALIFIER = DurableProducerQueue.NO_QUALIFIER
State = DurableProducerQueue.State
MessageSent = DurableProducerQueue.MessageSent
StoreMessageSent = DurableProducerQueue.StoreMessageSent
StoreMessageSentAck = DurableProducerQueue.StoreMessageSentAck
StoreMessageConfirmed = DurableProducerQueue.StoreMessageConfirmed
LoadState = DurableProducerQueue.LoadState

type Command = DurableProducerQueue.Command[str]


@dataclass(frozen=True)
class Write:
    """Pekko's ``InmemJournal.Write``: what a save stored."""

    persistence_id: str
    state: DurableProducerQueue.State[Any]
    revision: int


class ProbedStore(InMemoryStore[DurableProducerQueue.State[Any]]):
    """Tells ``writes`` every committed save. ``fail_loads`` and ``fail_saves`` make that many
    calls raise ``OSError`` first; ``commit_then_fail`` makes that many saves commit and then
    raise."""

    def __init__(
        self,
        writes: ActorRef[Write],
        fail_loads: int = 0,
        fail_saves: int = 0,
        commit_then_fail: int = 0,
    ) -> None:
        super().__init__()
        self.loads = 0
        self.writes = writes
        self.fail_loads = fail_loads
        self.fail_saves = fail_saves
        self.commit_then_fail = commit_then_fail

    async def load(
        self, persistence_id: str
    ) -> tuple[DurableProducerQueue.State[Any], int] | None:
        self.loads += 1
        if self.fail_loads > 0:
            self.fail_loads -= 1
            raise OSError("store down")
        return await super().load(persistence_id)

    async def save(
        self, persistence_id: str, state: DurableProducerQueue.State[Any], revision: int
    ) -> None:
        if self.fail_saves > 0:
            self.fail_saves -= 1
            raise OSError("disk on fire")
        await super().save(persistence_id, state, revision)
        self.writes.tell(Write(persistence_id, state, revision))
        if self.commit_then_fail > 0:
            self.commit_then_fail -= 1
            raise OSError("connection lost after the commit")


@asynccontextmanager
async def kit() -> AsyncGenerator[tuple[ActorTestKit, ManualTime, TestProbe[Write]]]:
    async with ActorTestKit(manual_time=True) as testkit:
        yield testkit, ManualTime(testkit.system), testkit.create_test_probe()


def now_millis() -> int:
    return time.time_ns() // 1_000_000


FAST = DurableStateProducerQueue.Settings(restart_max_backoff=0.01)
QUICK_CLEANUP = DurableStateProducerQueue.Settings(cleanup_unused_after=0.1)


class CountingSqliteStore(SqliteStore[DurableProducerQueue.State[Any]]):
    loads = 0

    async def load(
        self, persistence_id: str
    ) -> tuple[DurableProducerQueue.State[Any], int] | None:
        self.loads += 1
        return await super().load(persistence_id)


async def restarted(
    time: ManualTime, loads: Callable[[], int], n: int, timeout: float = 10.0
) -> None:
    """Move manual time on until the store has been loaded ``n`` times: the restart that a
    backoff timer starts, once the failure has reached the supervisor. The deadline is in real
    time, as a store in a thread (``SqliteStore``) answers in real time: a step of manual time
    returns at once while the actor waits on it."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loads() < n:
        if loop.time() > deadline:
            raise AssertionError(f"{loads()} loads, {n} expected")
        await time.time_passes(0.01)
        await asyncio.sleep(0.005)  # let a store's thread answer


def spawn_queue(
    testkit: ActorTestKit,
    store: ProbedStore,
    settings: DurableStateProducerQueue.Settings | None = None,
) -> ActorRef[Command]:
    return testkit.spawn(DurableStateProducerQueue.apply(PID, store, settings))


async def test_persists_message_sent() -> None:
    async with kit() as (testkit, _time, writes):
        store = ProbedStore(writes.ref)
        ack: TestProbe[StoreMessageSentAck] = testkit.create_test_probe()
        state_probe: TestProbe[State[str]] = testkit.create_test_probe()
        queue = spawn_queue(testkit, store)
        timestamp = now_millis()

        msg1 = MessageSent(1, "a", True, NO_QUALIFIER, timestamp)
        queue.tell(StoreMessageSent(msg1, ack.ref))
        await ack.expect_message(StoreMessageSentAck(1))
        await writes.expect_message(Write(PID, State(2, 0, {}, (msg1,)), 1))

        msg2 = MessageSent(2, "b", True, NO_QUALIFIER, timestamp)
        queue.tell(StoreMessageSent(msg2, ack.ref))
        await ack.expect_message(StoreMessageSentAck(2))
        expected = State(3, 0, {}, (msg1, msg2))
        await writes.expect_message(Write(PID, expected, 2))

        queue.tell(LoadState(state_probe.ref))
        await state_probe.expect_message(expected)

        # replay
        await testkit.stop(queue)
        queue2 = spawn_queue(testkit, store)
        queue2.tell(LoadState(state_probe.ref))
        await state_probe.expect_message(expected)


async def test_does_not_persist_message_sent_if_lower_seq_nr_than_already_stored() -> None:
    async with kit() as (testkit, time, writes):
        store = ProbedStore(writes.ref)
        ack: TestProbe[StoreMessageSentAck] = testkit.create_test_probe()
        queue = spawn_queue(testkit, store)
        timestamp = now_millis()

        msg1 = MessageSent(1, "a", True, NO_QUALIFIER, timestamp)
        queue.tell(StoreMessageSent(msg1, ack.ref))
        await ack.expect_message(StoreMessageSentAck(1))
        await writes.expect_message(Write(PID, State(2, 0, {}, (msg1,)), 1))

        msg2 = MessageSent(2, "b", True, NO_QUALIFIER, timestamp)
        queue.tell(StoreMessageSent(msg2, ack.ref))
        await ack.expect_message(StoreMessageSentAck(2))
        await writes.expect_message(Write(PID, State(3, 0, {}, (msg1, msg2)), 2))

        # duplicate msg2
        queue.tell(StoreMessageSent(msg2, ack.ref))
        await ack.expect_message(StoreMessageSentAck(2))
        await time.expect_no_message_for(0.1, writes)

        # further back is ignored
        queue.tell(StoreMessageSent(msg1, ack.ref))
        await time.expect_no_message_for(0.1, ack, writes)


async def test_persists_confirmed() -> None:
    async with kit() as (testkit, _time, writes):
        store = ProbedStore(writes.ref)
        ack: TestProbe[StoreMessageSentAck] = testkit.create_test_probe()
        state_probe: TestProbe[State[str]] = testkit.create_test_probe()
        queue = spawn_queue(testkit, store)
        timestamp = now_millis()

        msg1 = MessageSent(1, "a", True, NO_QUALIFIER, timestamp)
        msg2 = MessageSent(2, "b", True, NO_QUALIFIER, timestamp)
        msg3 = MessageSent(3, "c", True, NO_QUALIFIER, timestamp)
        for n, msg in enumerate((msg1, msg2, msg3), start=1):
            queue.tell(StoreMessageSent(msg, ack.ref))
            assert (await writes.receive_message()).revision == n

        timestamp2 = now_millis()
        queue.tell(StoreMessageConfirmed(2, NO_QUALIFIER, timestamp2))
        # note that msg1 is also confirmed (removed) by the confirmation of msg2
        expected = State(4, 2, {NO_QUALIFIER: (2, timestamp2)}, (msg3,))
        await writes.expect_message(Write(PID, expected, 4))

        queue.tell(LoadState(state_probe.ref))
        await state_probe.expect_message(expected)

        # replay
        await testkit.stop(queue)
        queue2 = spawn_queue(testkit, store)
        queue2.tell(LoadState(state_probe.ref))
        await state_probe.expect_message(expected)


async def test_does_not_persist_confirmed_with_lower_seq_nr_than_already_confirmed() -> None:
    async with kit() as (testkit, time, writes):
        store = ProbedStore(writes.ref)
        ack: TestProbe[StoreMessageSentAck] = testkit.create_test_probe()
        queue = spawn_queue(testkit, store)
        timestamp = now_millis()

        msg1 = MessageSent(1, "a", True, NO_QUALIFIER, timestamp)
        msg2 = MessageSent(2, "b", True, NO_QUALIFIER, timestamp)
        for n, msg in enumerate((msg1, msg2), start=1):
            queue.tell(StoreMessageSent(msg, ack.ref))
            assert (await writes.receive_message()).revision == n

        timestamp2 = now_millis()
        queue.tell(StoreMessageConfirmed(2, NO_QUALIFIER, timestamp2))
        await writes.expect_message(
            Write(PID, State(3, 2, {NO_QUALIFIER: (2, timestamp2)}, ()), 3)
        )

        # lower
        queue.tell(StoreMessageConfirmed(1, NO_QUALIFIER, timestamp2))
        await time.expect_no_message_for(0.1, writes)

        # duplicate
        queue.tell(StoreMessageConfirmed(2, NO_QUALIFIER, timestamp2))
        await time.expect_no_message_for(0.1, writes)


async def test_keeps_track_of_confirmations_per_confirmation_qualifier() -> None:
    async with kit() as (testkit, _time, writes):
        store = ProbedStore(writes.ref)
        ack: TestProbe[StoreMessageSentAck] = testkit.create_test_probe()
        state_probe: TestProbe[State[str]] = testkit.create_test_probe()
        queue = spawn_queue(testkit, store)
        timestamp = now_millis()

        msg1 = MessageSent(1, "a", True, "q1", timestamp)
        msg2 = MessageSent(2, "b", True, "q1", timestamp)
        msg3 = MessageSent(3, "c", True, "q2", timestamp)
        msg4 = MessageSent(4, "d", True, "q2", timestamp)
        msg5 = MessageSent(5, "e", True, "q2", timestamp)
        for n, msg in enumerate((msg1, msg2, msg3, msg4, msg5), start=1):
            queue.tell(StoreMessageSent(msg, ack.ref))
            assert (await writes.receive_message()).revision == n

        timestamp2 = now_millis()
        queue.tell(StoreMessageConfirmed(4, "q2", timestamp2))
        # note that msg3 is also confirmed (removed) by the confirmation of msg4, same qualifier
        # but msg1 and msg2 are still unconfirmed
        expected = State(6, 4, {"q2": (4, timestamp2)}, (msg1, msg2, msg5))
        await writes.expect_message(Write(PID, expected, 6))

        queue.tell(LoadState(state_probe.ref))
        await state_probe.expect_message(expected)

        # replay
        await testkit.stop(queue)
        queue2 = spawn_queue(testkit, store)
        queue2.tell(LoadState(state_probe.ref))
        await state_probe.expect_message(expected)


async def test_cleans_up_old_confirmation_qualifier_entries() -> None:
    async with kit() as (testkit, time, writes):
        store = ProbedStore(writes.ref)
        ack: TestProbe[StoreMessageSentAck] = testkit.create_test_probe()
        state_probe: TestProbe[State[str]] = testkit.create_test_probe()
        settings = DurableStateProducerQueue.Settings(cleanup_unused_after=0.1)
        queue = spawn_queue(testkit, store, settings)
        now = now_millis()
        timestamp0 = now - 70000

        msg1 = MessageSent(1, "a", True, "q1", timestamp0)
        msg2 = MessageSent(2, "b", True, "q1", timestamp0)
        msg3 = MessageSent(3, "c", True, "q2", timestamp0)
        msg4 = MessageSent(4, "d", True, "q2", timestamp0)
        for msg in (msg1, msg2, msg3, msg4):
            queue.tell(StoreMessageSent(msg, ack.ref))

        timestamp1 = now - 60000
        queue.tell(StoreMessageConfirmed(1, "q1", timestamp1))

        # cleanup tick
        await time.time_passes(0.05)

        # q1, seqNr 2 is not confirmed yet, so q1 entries shouldn't be cleaned yet
        queue.tell(LoadState(state_probe.ref))
        await state_probe.expect_message(State(5, 1, {"q1": (1, timestamp1)}, (msg2, msg3, msg4)))

        timestamp2 = now - 50000
        queue.tell(StoreMessageConfirmed(2, "q1", timestamp2))

        timestamp3 = now + 10000  # not old
        queue.tell(StoreMessageConfirmed(4, "q2", timestamp3))

        # cleanup tick
        await time.time_passes(0.05)

        # all q1 confirmed and old timestamp, so q1 entries should be cleaned
        queue.tell(LoadState(state_probe.ref))
        await state_probe.expect_message(State(5, 4, {"q2": (4, timestamp3)}, ()))


# --- ohra's own ----------------------------------------------------------------------------------


async def test_an_old_qualifier_is_cleaned_up_while_another_has_unconfirmed_messages() -> None:
    async with kit() as (testkit, time, writes):
        store = ProbedStore(writes.ref)
        ack: TestProbe[StoreMessageSentAck] = testkit.create_test_probe()
        state_probe: TestProbe[State[str]] = testkit.create_test_probe()
        settings = DurableStateProducerQueue.Settings(cleanup_unused_after=0.1)
        queue = spawn_queue(testkit, store, settings)
        old = now_millis() - 70000

        msg_q1 = MessageSent(1, "a", True, "q1", old)
        msg_q2 = MessageSent(2, "b", True, "q2", old)
        queue.tell(StoreMessageSent(msg_q1, ack.ref))
        queue.tell(StoreMessageSent(msg_q2, ack.ref))
        queue.tell(StoreMessageConfirmed(1, "q1", old))

        await time.time_passes(0.05)

        queue.tell(LoadState(state_probe.ref))
        await state_probe.expect_message(State(3, 1, {}, (msg_q2,)))


async def test_the_initial_cleanup_comes_before_the_first_command() -> None:
    async with kit() as (testkit, _time, writes):
        store = ProbedStore(writes.ref)
        old = now_millis() - 70000
        store.states[PID] = (State(1, 1, {"q1": (1, old)}, ()), 1)
        state_probe: TestProbe[State[str]] = testkit.create_test_probe()

        queue = spawn_queue(testkit, store, QUICK_CLEANUP)
        queue.tell(LoadState(state_probe.ref))

        cleaned = State(1, 1, {}, ())
        await state_probe.expect_message(cleaned)
        await writes.expect_message(Write(PID, cleaned, 2))


async def test_commands_before_the_initial_cleanup_are_handled_in_order() -> None:
    async with kit() as (testkit, _time, writes):
        store = ProbedStore(writes.ref)
        old = now_millis() - 70000
        store.states[PID] = (State(1, 1, {"q1": (1, old)}, ()), 1)
        ack: TestProbe[StoreMessageSentAck] = testkit.create_test_probe()
        state_probe: TestProbe[State[str]] = testkit.create_test_probe()
        msgs = [MessageSent(n, f"m{n}", True, NO_QUALIFIER, old) for n in (1, 2, 3)]

        queue = spawn_queue(testkit, store, QUICK_CLEANUP)
        for msg in msgs:
            queue.tell(StoreMessageSent(msg, ack.ref))
        queue.tell(LoadState(state_probe.ref))

        for n in (1, 2, 3):
            await ack.expect_message(StoreMessageSentAck(n))
        await state_probe.expect_message(State(4, 1, {}, tuple(msgs)))


async def test_commands_before_a_failed_initial_cleanup_are_handled_after_the_restart() -> None:
    async with kit() as (testkit, time, writes):
        store = ProbedStore(writes.ref, fail_saves=1)
        old = now_millis() - 70000
        store.states[PID] = (State(1, 1, {"q1": (1, old)}, ()), 1)
        ack: TestProbe[StoreMessageSentAck] = testkit.create_test_probe()
        state_probe: TestProbe[State[str]] = testkit.create_test_probe()
        msgs = [MessageSent(n, f"m{n}", True, NO_QUALIFIER, old) for n in (1, 2, 3)]
        settings = DurableStateProducerQueue.Settings(
            restart_max_backoff=0.01, cleanup_unused_after=0.1
        )

        queue = spawn_queue(testkit, store, settings)
        queue.tell(LoadState(state_probe.ref))
        for msg in msgs:
            queue.tell(StoreMessageSent(msg, ack.ref))
        queue.tell(LoadState(state_probe.ref))
        await restarted(time, lambda: store.loads, 2)  # the cleanup's write failed

        await state_probe.expect_message(State(1, 1, {}, ()))
        for n in (1, 2, 3):
            await ack.expect_message(StoreMessageSentAck(n))
        await state_probe.expect_message(State(4, 1, {}, tuple(msgs)))


async def test_a_failed_save_is_retried_after_a_restart() -> None:
    async with kit() as (testkit, time, writes):
        store = ProbedStore(writes.ref, fail_saves=1)
        ack: TestProbe[StoreMessageSentAck] = testkit.create_test_probe()
        state_probe: TestProbe[State[str]] = testkit.create_test_probe()
        queue = spawn_queue(testkit, store, FAST)
        msg1 = MessageSent(1, "a", True, NO_QUALIFIER, now_millis())

        queue.tell(StoreMessageSent(msg1, ack.ref))
        await restarted(time, lambda: store.loads, 2)
        await time.expect_no_message_for(0.1, ack)

        queue.tell(StoreMessageSent(msg1, ack.ref))
        await ack.expect_message(StoreMessageSentAck(1))
        queue.tell(LoadState(state_probe.ref))
        await state_probe.expect_message(State(2, 0, {}, (msg1,)))


async def test_a_save_that_committed_but_failed_stores_the_message_once() -> None:
    async with kit() as (testkit, time, writes):
        store = ProbedStore(writes.ref, commit_then_fail=1)
        ack: TestProbe[StoreMessageSentAck] = testkit.create_test_probe()
        state_probe: TestProbe[State[str]] = testkit.create_test_probe()
        queue = spawn_queue(testkit, store, FAST)
        msg1 = MessageSent(1, "a", True, NO_QUALIFIER, now_millis())

        queue.tell(StoreMessageSent(msg1, ack.ref))
        await restarted(time, lambda: store.loads, 2)
        await time.expect_no_message_for(0.1, ack)

        queue.tell(StoreMessageSent(msg1, ack.ref))  # the producer controller's retry
        await ack.expect_message(StoreMessageSentAck(1))
        queue.tell(LoadState(state_probe.ref))
        await state_probe.expect_message(State(2, 0, {}, (msg1,)))
        assert store.states[PID][1] == 1


async def test_a_store_down_at_the_start_is_retried() -> None:
    async with kit() as (testkit, time, writes):
        store = ProbedStore(writes.ref, fail_loads=2)
        state_probe: TestProbe[State[str]] = testkit.create_test_probe()

        queue = spawn_queue(testkit, store, FAST)
        queue.tell(LoadState(state_probe.ref))
        await restarted(time, lambda: store.loads, 3)

        await state_probe.expect_message(State.empty())


async def test_the_periodic_cleanup_goes_on_after_a_restart() -> None:
    async with kit() as (testkit, time, writes):
        store = ProbedStore(writes.ref, fail_saves=1)
        ack: TestProbe[StoreMessageSentAck] = testkit.create_test_probe()
        state_probe: TestProbe[State[str]] = testkit.create_test_probe()
        settings = DurableStateProducerQueue.Settings(
            restart_max_backoff=0.01, cleanup_unused_after=0.1
        )
        queue = spawn_queue(testkit, store, settings)
        old = now_millis() - 70000
        msg1 = MessageSent(1, "a", True, "q1", old)

        queue.tell(StoreMessageSent(msg1, ack.ref))
        await restarted(time, lambda: store.loads, 2)
        await time.expect_no_message_for(0.02, ack)

        queue.tell(StoreMessageSent(msg1, ack.ref))
        await ack.expect_message(StoreMessageSentAck(1))
        queue.tell(StoreMessageConfirmed(1, "q1", old))  # after the restart's initial cleanup
        queue.tell(LoadState(state_probe.ref))
        await state_probe.expect_message(State(2, 1, {"q1": (1, old)}, ()))

        await time.time_passes(0.05)

        queue.tell(LoadState(state_probe.ref))
        await state_probe.expect_message(State(2, 1, {}, ()))


async def test_a_message_the_codec_cannot_serialize_is_not_acked(tmp_path: Path) -> None:
    async with kit() as (testkit, time, _writes):
        store = CountingSqliteStore(tmp_path / "queue.db")
        ack: TestProbe[StoreMessageSentAck] = testkit.create_test_probe()
        queue: ActorRef[DurableProducerQueue.Command[Any]] = testkit.spawn(
            DurableStateProducerQueue.apply(PID, store, FAST)
        )
        timestamp = now_millis()

        queue.tell(StoreMessageSent(MessageSent(1, lambda: None, True, "", timestamp), ack.ref))
        await restarted(time, lambda: store.loads, 2)
        await time.expect_no_message_for(0.1, ack)

        queue.tell(StoreMessageSent(MessageSent(1, "a", True, "", timestamp), ack.ref))
        await ack.expect_message(StoreMessageSentAck(1))


async def test_the_state_survives_in_a_sqlite_store(tmp_path: Path) -> None:
    async with kit() as (testkit, _time, _writes):
        path = tmp_path / "queue.db"
        ack: TestProbe[StoreMessageSentAck] = testkit.create_test_probe()
        state_probe: TestProbe[State[str]] = testkit.create_test_probe()
        store = SqliteStore[DurableProducerQueue.State[str]](path)
        queue = testkit.spawn(DurableStateProducerQueue.apply(PID, store))
        timestamp = now_millis()

        msg1 = MessageSent(1, "a", True, NO_QUALIFIER, timestamp)
        msg2 = MessageSent(2, "b", True, NO_QUALIFIER, timestamp)
        queue.tell(StoreMessageSent(msg1, ack.ref))
        queue.tell(StoreMessageSent(msg2, ack.ref))
        queue.tell(StoreMessageConfirmed(1, NO_QUALIFIER, timestamp))
        expected = State(3, 1, {NO_QUALIFIER: (1, timestamp)}, (msg2,))
        queue.tell(LoadState(state_probe.ref))
        await state_probe.expect_message(expected)
        await testkit.stop(queue)

        store2 = SqliteStore[DurableProducerQueue.State[str]](path)
        queue2 = testkit.spawn(DurableStateProducerQueue.apply(PID, store2))
        queue2.tell(LoadState(state_probe.ref))
        await state_probe.expect_message(expected)
