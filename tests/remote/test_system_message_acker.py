"""The receiving side of acked system-message delivery: Apache Pekko's
``SystemMessageAckerSpec``."""

import logging

import pytest

from ohra.remote import Address, UniqueAddress
from ohra.remote.system_message_delivery import Ack, Nack, SystemMessageAcker

a = UniqueAddress("127.0.0.1", 2552, 1, "a")
b = UniqueAddress("127.0.0.1", 2553, 2, "b")
c = UniqueAddress("127.0.0.1", 2554, 3, "c")


def acker() -> tuple[SystemMessageAcker, list[tuple[Address, object]]]:
    sent: list[tuple[Address, object]] = []
    return SystemMessageAcker(b, lambda to, m: sent.append((to, m))), sent


def test_ack_for_expected_message():
    ack, sent = acker()
    assert ack.receive(1, a, "a")
    assert sent[-1] == (a.address, Ack(1, b))
    assert ack.receive(2, a, "a")
    assert sent[-1] == (a.address, Ack(2, b))


def test_ack_for_duplicate_message():
    ack, sent = acker()
    ack.receive(1, a, "a")
    ack.receive(2, a, "a")
    assert not ack.receive(1, a, "a")
    assert sent[-1] == (a.address, Ack(2, b))


def test_nack_for_unexpected_message():
    ack, sent = acker()
    ack.receive(1, a, "a")
    assert not ack.receive(3, a, "a")
    assert sent[-1] == (a.address, Nack(1, b))


def test_nack_for_unexpected_first_message():
    ack, sent = acker()
    assert not ack.receive(2, a, "a")
    assert sent[-1] == (a.address, Nack(0, b))


def test_sequence_numbers_are_kept_per_sending_system():
    ack, sent = acker()
    ack.receive(1, a, "a")
    ack.receive(2, a, "a")
    assert ack.receive(1, c, "c")
    assert sent[-1] == (c.address, Ack(1, b))
    assert ack.receive(3, a, "a")
    assert sent[-1] == (a.address, Ack(3, b))


def test_nack_warnings_stop_after_1000(caplog: pytest.LogCaptureFixture):
    ack, _ = acker()
    with caplog.at_level(logging.WARNING):
        for _ in range(1001):
            ack.receive(5, a, "a")
    warnings = [r for r in caplog.records if "negative acknowledgement" in r.getMessage()]
    assert len(warnings) == 1000
    assert warnings[-1].getMessage().endswith("will not be logged more.")
