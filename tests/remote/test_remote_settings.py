"""RemoteSettings, the handshake's and quarantine's control messages, and the quarantine events:
Apache Pekko's ``pekko.remote.artery.advanced`` settings, ``Control.scala`` and
``QuarantinedEvent.scala``."""

import pytest

from ohra import ActorSystem, Behaviors
from ohra.remote import (
    RemoteSettings,
    Serialization,
    UniqueAddress,
    WatchFailureDetectorSettings,
)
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


def test_watch_failure_detector_defaults_are_pekkos():
    s = RemoteSettings()
    assert s.use_unsafe_remote_features_outside_cluster is False
    w = s.watch_failure_detector
    assert (w.heartbeat_interval, w.threshold, w.max_sample_size) == (1, 10.0, 200)
    assert (w.min_std_deviation, w.acceptable_heartbeat_pause) == (0.1, 10)
    assert (w.unreachable_nodes_reaper_interval, w.expected_response_after) == (1, 1)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("heartbeat_interval", 0),
        ("threshold", 0),
        ("max_sample_size", 0),
        ("min_std_deviation", 0),
        ("acceptable_heartbeat_pause", -1),
        ("unreachable_nodes_reaper_interval", 0),
        ("expected_response_after", 0),
    ],
)
def test_watch_failure_detector_rejects_bad_values(field: str, value: float):
    with pytest.raises(ValueError):
        WatchFailureDetectorSettings(**{field: value})  # pyright: ignore[reportArgumentType]


def test_a_zero_acceptable_heartbeat_pause_is_allowed():
    assert (
        WatchFailureDetectorSettings(acceptable_heartbeat_pause=0).acceptable_heartbeat_pause == 0
    )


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
