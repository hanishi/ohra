"""The protocol types of Apache Pekko's reliable delivery, and the State tests of its
DurableProducerQueueSpec ("addMessageSent", "confirm"); "filter partially stored chunked
messages" is not ported, as chunking is not."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

import pytest

from ohra import ActorRef, ConsumerController, DurableProducerQueue, ProducerController
from ohra.delivery.producer_controller import Ack, Request, Resend
from ohra.eventstream import DeadLetterSuppression
from ohra.remote.serialization import Serialization, remotable

NQ = DurableProducerQueue.NO_QUALIFIER
MessageSent = DurableProducerQueue.MessageSent
State = DurableProducerQueue.State
SM = ConsumerController.SequencedMessage


@remotable
@dataclass(frozen=True)
class Payload:
    n: int


class _Ref(ActorRef[Any]):
    def __init__(self, path: str) -> None:
        self._path = path

    @property
    def path(self) -> str:
        return self._path

    def tell(self, msg: Any) -> None:
        raise AssertionError("not used")


def rt(v: object) -> object:
    wire = json.loads(json.dumps(Serialization.encode(v, lambda r: r.path)))
    return Serialization.decode(wire, _Ref)


def test_a_request_confirming_past_its_window_is_refused() -> None:
    with pytest.raises(
        ValueError, match=r"confirmedSeqNr \[3\] should be <= requestUpToSeqNr \[2\]"
    ):
        Request(3, 2, True, False)


def test_flow_control_messages_are_dead_letter_suppressed() -> None:
    assert all(
        isinstance(m, DeadLetterSuppression)
        for m in (
            Request(1, 2, True, False),
            Resend(1),
            Ack(1),
            SM("p", 1, "a", True, False, _Ref("x")),
        )
    )


def test_add_message_sent() -> None:
    state1 = State.empty().add_message_sent(MessageSent(1, "a", False, NQ, 0))
    assert len(state1.unconfirmed) == 1
    assert state1.unconfirmed[0].message == "a"
    assert state1.current_seq_nr == 2
    state2 = state1.add_message_sent(MessageSent(2, "b", False, NQ, 0))
    assert len(state2.unconfirmed) == 2
    assert state2.unconfirmed[-1].message == "b"
    assert state2.current_seq_nr == 3


def test_confirm() -> None:
    state1 = (
        State.empty()
        .add_message_sent(MessageSent(1, "a", False, NQ, 0))
        .add_message_sent(MessageSent(2, "b", False, NQ, 0))
    )
    state2 = state1.confirmed(1, NQ, 0)
    assert len(state2.unconfirmed) == 1
    assert state2.unconfirmed[0].message == "b"
    assert state2.current_seq_nr == 3


def test_state_tracks_sent_and_confirmed_messages() -> None:
    s = State.empty().add_message_sent(MessageSent(1, "a", False, NQ, 0))
    s = s.add_message_sent(MessageSent(2, "b", False, NQ, 0))
    assert s.current_seq_nr == 3 and len(s.unconfirmed) == 2
    s = s.confirmed(1, NQ, 5)
    assert s.highest_confirmed_seq_nr == 1
    assert [u.seq_nr for u in s.unconfirmed] == [2]
    assert s.confirmed_seq_nr == {"": (1, 5)}


def test_confirmed_keeps_other_qualifiers_unconfirmed() -> None:
    s = State.empty()
    for i, q in ((1, "q1"), (2, "q2"), (3, "q1")):
        s = s.add_message_sent(MessageSent(i, "m", False, q, 0))
    s = s.confirmed(2, "q1", 0)
    assert [(u.seq_nr, u.confirmation_qualifier) for u in s.unconfirmed] == [(2, "q2"), (3, "q1")]


def test_cleanup_drops_qualifiers() -> None:
    s = State.empty().confirmed(1, "q1", 1).confirmed(2, "q2", 2).cleanup({"q1"})
    assert s.confirmed_seq_nr == {"q2": (2, 2)}


def test_message_sent_copies_with_a_new_qualifier_or_timestamp() -> None:
    m = MessageSent(1, "a", True, NQ, 0)
    assert m.with_confirmation_qualifier("q") == MessageSent(1, "a", True, "q", 0)
    assert m.with_timestamp_millis(9) == MessageSent(1, "a", True, NQ, 9)


def test_sequenced_message_equality_ignores_the_producer_controller() -> None:
    assert SM("p", 1, "a", True, False, _Ref("x")) == SM("p", 1, "a", True, False, _Ref("y"))


def test_as_first_sets_first() -> None:
    m = SM("p", 4, "a", False, True, _Ref("x"))
    assert m.as_first() == SM("p", 4, "a", True, True, _Ref("x"))


def test_settings_defaults() -> None:
    assert ConsumerController.Settings() == ConsumerController.Settings(50, 2.0, 30.0, False)
    assert ProducerController.Settings() == ProducerController.Settings(3.0, 10, 1.0)


def test_the_wire_messages_round_trip() -> None:
    ref = _Ref("pekko://sys/user/pc")
    sm = ConsumerController.SequencedMessage("p", 3, Payload(1), False, True, ref)
    out = rt(sm)
    assert out == sm
    assert isinstance(out, ConsumerController.SequencedMessage)
    assert out.producer_controller.path == "pekko://sys/user/pc"
    for m in (Request(1, 5, True, False), Resend(2), Ack(3)):
        assert rt(m) == m
    reg: ProducerController.RegisterConsumer[Any] = ProducerController.RegisterConsumer(ref)
    reg_out = rt(reg)
    assert isinstance(reg_out, ProducerController.RegisterConsumer)
    assert reg_out.consumer_controller.path == ref.path  # pyright: ignore[reportUnknownMemberType]
    sent = MessageSent(1, Payload(1), True, "q", 7)
    assert rt(sent) == sent
    state = State(3, 1, {"q": (1, 7)}, (MessageSent(2, Payload(2), False, "q", 8),))
    assert rt(state) == state


def test_wire_manifests_are_pinned() -> None:
    ref = _Ref("pekko://sys/user/pc")
    reg: ProducerController.RegisterConsumer[Any] = ProducerController.RegisterConsumer(ref)
    sent = MessageSent(1, "a", False, NQ, 0)
    expected = {
        "delivery.ConsumerController.SequencedMessage": SM("p", 1, "a", True, False, ref),
        "delivery.Request": Request(1, 2, True, False),
        "delivery.Resend": Resend(1),
        "delivery.Ack": Ack(1),
        "delivery.ProducerController.RegisterConsumer": reg,
        "delivery.DurableProducerQueue.MessageSent": sent,
        "delivery.DurableProducerQueue.State": State.empty(),
    }
    for manifest, value in expected.items():
        wire = Serialization.encode(value, lambda r: r.path)
        assert isinstance(wire, dict)
        assert wire["$type"] == manifest


def test_highest_confirmed_seq_nr_never_decreases() -> None:
    s = State.empty().confirmed(5, "q1", 0).confirmed(2, "q2", 0)
    assert s.highest_confirmed_seq_nr == 5


def test_message_sent_hashes_by_seq_nr_whatever_the_payload() -> None:
    assert hash(MessageSent(1, ["a"], False, NQ, 0)) == hash(MessageSent(1, "b", True, "q", 9))
