"""RemoteSettings, the handshake's and quarantine's control messages, and the quarantine events:
Apache Pekko's ``pekko.remote.artery.advanced`` settings, ``Control.scala`` and
``QuarantinedEvent.scala``."""

import pytest

from ohra import ActorSystem, Behaviors
from ohra.remote import RemoteSettings, Serialization, UniqueAddress
from ohra.remote.control import (
    ActorSystemTerminating,
    ActorSystemTerminatingAck,
    HandshakeReq,
    HandshakeRsp,
    Quarantined,
)
from tests.util import free_port


def test_defaults_are_pekkos():
    s = RemoteSettings()
    assert (s.handshake_timeout, s.handshake_retry_interval, s.inject_handshake_interval) == (
        20,
        1,
        1,
    )
    assert (s.stop_quarantined_after_idle, s.remove_quarantined_association_after) == (3, 3600)
    assert s.shutdown_flush_timeout == 1 and s.propagate_harmless_quarantine_events is False
    assert (s.system_message_buffer_size, s.system_message_resend_interval) == (20000, 1)
    assert s.give_up_system_message_after == 21600


@pytest.mark.parametrize(
    "field",
    [
        "handshake_timeout",
        "handshake_retry_interval",
        "inject_handshake_interval",
        "stop_quarantined_after_idle",
        "remove_quarantined_association_after",
        "shutdown_flush_timeout",
        "system_message_buffer_size",
        "system_message_resend_interval",
        "give_up_system_message_after",
    ],
)
def test_a_duration_must_be_positive(field: str):
    with pytest.raises(ValueError):
        RemoteSettings(**{field: 0})  # pyright: ignore[reportArgumentType]


async def test_remote_settings_need_an_address():
    with pytest.raises(ValueError, match="address"):
        ActorSystem(Behaviors.ignore, "s", remote=RemoteSettings())


async def test_the_system_hands_its_remote_settings_to_remoting():
    s = RemoteSettings(handshake_timeout=2)
    async with ActorSystem(
        Behaviors.ignore, "s", address=("127.0.0.1", free_port()), remote=s
    ) as system:
        assert system.remoting is not None and system.remoting.settings is s


def test_control_messages_round_trip():
    a = UniqueAddress("h", 1, 7, "n")
    for msg in (
        HandshakeReq(a, a.address),
        HandshakeRsp(a),
        Quarantined(a, a),
        ActorSystemTerminating(a),
        ActorSystemTerminatingAck(a),
    ):
        assert Serialization.decode(Serialization.encode(msg, str), lambda p: p) == msg  # pyright: ignore[reportArgumentType]
