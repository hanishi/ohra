"""Acked delivery of system messages: Apache Pekko's ``SystemMessageDelivery.scala``.

A system message to a remote node is numbered per association, resent until the receiver's
``SystemMessageAcker`` acks it, and delivered exactly once and in order. The sending side is an
object per association rather than a stream stage, as ohra's transport has no stream graph."""

from __future__ import annotations

import logging
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING

from .remoting import Address, RemoteRef, UniqueAddress, with_uid
from .serialization import remotable

if TYPE_CHECKING:
    from ..scheduler import Cancellable
    from .association import Association

_log = logging.getLogger("ohra.remote")

MAX_NEGATIVE_ACKNOWLEDGEMENT_LOGGING = 1000


class AckedDeliveryMessage:
    """Pekko's marker trait: a ``@remotable`` message that subclasses it is sent with acked
    delivery, as a system message is."""


@remotable
@dataclass(frozen=True)
class Ack:
    seq_no: int
    from_: UniqueAddress


@remotable
@dataclass(frozen=True)
class Nack:
    seq_no: int
    from_: UniqueAddress


class SystemMessageAcker:
    """Pekko's ``SystemMessageAcker``: on the receiving node, acks system messages in order and
    drops the rest, keeping the expected sequence number per sending system."""

    def __init__(
        self, local: UniqueAddress, send_control: Callable[[Address, object], None]
    ) -> None:
        self.local = local
        self.send_control = send_control
        self.sequence_numbers: dict[UniqueAddress, int] = {}
        self.nack_count = 0

    def receive(self, seq_no: int, ack_reply_to: UniqueAddress, from_: str) -> bool:
        """Whether to deliver the system message numbered ``seq_no``."""
        expected = self.sequence_numbers.get(ack_reply_to, 1)
        if seq_no == expected:
            self.send_control(ack_reply_to.address, Ack(seq_no, self.local))
            self.sequence_numbers[ack_reply_to] = seq_no + 1
            return True
        if seq_no < expected:
            _log.debug(
                "Deduplicate system message [%s] from [%s], expected [%s]", seq_no, from_, expected
            )
            self.send_control(ack_reply_to.address, Ack(expected - 1, self.local))
            return False
        if self.nack_count < MAX_NEGATIVE_ACKNOWLEDGEMENT_LOGGING:
            self.nack_count += 1
            max_nack_reached = (
                f". This happened [{MAX_NEGATIVE_ACKNOWLEDGEMENT_LOGGING}] times and will not be"
                " logged more."
                if self.nack_count == MAX_NEGATIVE_ACKNOWLEDGEMENT_LOGGING
                else ""
            )
            _log.warning(
                "Sending negative acknowledgement of system message [%s] from [%s], highest "
                "acknowledged [%s]%s",
                seq_no,
                from_,
                expected - 1,
                max_nack_reached,
            )
        self.send_control(ack_reply_to.address, Nack(expected - 1, self.local))
        return False


@dataclass(frozen=True)
class _Envelope:
    """An unacknowledged system message: path and uid name its dead letter's recipient, and its
    frame is resent as it is."""

    path: str
    uid: int
    message: object
    seq_no: int
    frame: bytes


class SystemMessageDelivery:
    """Pekko's ``SystemMessageDelivery`` stage, as an object per association that outlives its
    connections: numbers each system message, keeps it until acked, and resends the
    unacknowledged ones every ``system_message_resend_interval``."""

    def __init__(self, association: Association) -> None:
        self.association = association
        self.seq_no = 0  # the first message is 1
        self.incarnation = association.state.incarnation
        self.unacknowledged: deque[_Envelope] = deque()
        self.resending: deque[_Envelope] = deque()
        self.ack_timestamp = self._now
        self._tick: Cancellable | None = None

    @property
    def _now(self) -> float:
        return self.association.remoting.system.scheduler.current_time

    def _remote_address_log_param(self) -> object:
        state = self.association.state
        return state.unique_remote_address or self.association.remote_address

    def send(self, path: str, uid: int, message: object, wire: str) -> None:
        """onPush of a system message: numbered, kept until acked, and written at once if
        nothing waits to be resent and the connection is ready."""
        remoting = self.association.remoting
        size = remoting.settings.system_message_buffer_size
        if len(self.unacknowledged) >= size:
            self._quarantine(f"System message delivery buffer overflow, size [{size}]")
            remoting.system.dead_letter(message, RemoteRef(path, remoting, uid))
            return
        current = self.association.state.incarnation
        fresh = self.seq_no == 0 or self.incarnation != current
        # before any state changes: an unsendable message numbers nothing
        frame = remoting.system_frame(with_uid(path, uid), wire, 1 if fresh else self.seq_no + 1)
        if self.seq_no == 0:
            self.incarnation = current
        elif self.incarnation != current:
            _log.debug(
                "Noticed new incarnation of [%s] from onPush, clear state",
                self._remote_address_log_param(),
            )
            self.clear()
        if self.unacknowledged and self.check_give_up():
            # Pekko's failed stage loses the message it was pushing: a dead letter here
            remoting.system.dead_letter(message, RemoteRef(path, remoting, uid))
            return
        if not self.unacknowledged:
            self.ack_timestamp = self._now
        self.seq_no += 1
        envelope = _Envelope(path, uid, message, self.seq_no, frame)
        self.unacknowledged.append(envelope)
        self._schedule_tick()
        if not self.resending and self.association.write_system(frame):
            return
        self.resending.append(envelope)
        self.try_resend()

    def try_resend(self) -> None:
        """Writes the messages waiting to be resent while the connection takes them."""
        if not self.resending:
            return
        if self.incarnation != self.association.state.incarnation:
            _log.debug(
                "Noticed new incarnation of [%s] from tryResend, clear state",
                self._remote_address_log_param(),
            )
            self.clear()
            return
        while self.resending:
            envelope = self.resending[0]
            if not self.association.write_system(envelope.frame):
                return
            self.resending.popleft()
            _log.debug(
                "Resending system message [%s] [%s]",
                type(envelope.message).__name__,
                envelope.seq_no,
            )

    def ack(self, seq_no: int) -> None:
        self.ack_timestamp = self._now
        if seq_no <= self.seq_no:
            while self.unacknowledged and self.unacknowledged[0].seq_no <= seq_no:
                self.unacknowledged.popleft()
            # nor resent: both queues are in seq order
            while self.resending and self.resending[0].seq_no <= seq_no:
                self.resending.popleft()
            if not self.unacknowledged:
                self._cancel_tick()

    def nack(self, seq_no: int) -> None:
        """A nack acks what it covers; the tick resends the rest."""
        if seq_no <= self.seq_no:
            self.ack(seq_no)
            _log.warning(
                "Received negative acknowledgement of system message from [%s], highest "
                "acknowledged [%s]",
                self.association.remote_address,
                seq_no,
            )

    def _on_tick(self) -> None:
        self._tick = None
        if self.check_give_up():
            return
        if not self.resending and self.unacknowledged:
            self.resending = deque(self.unacknowledged)
        # always: Pekko's onPull drives tryResend, and here only a write attempt reopens a
        # connection whose handshake timed out
        self.try_resend()
        if self.unacknowledged:
            self._schedule_tick()

    def check_give_up(self) -> bool:
        """Gives up when nothing was acked for give_up_system_message_after with messages
        unacknowledged: Pekko's GaveUpSystemMessageException fails the stage, whose postStop
        dead-letters them and quarantines, and the restarted stage starts again from 0."""
        after = self.association.remoting.settings.give_up_system_message_after
        if not self.unacknowledged or self._now - self.ack_timestamp <= after:
            return False
        remote = self.association.remote_address
        _log.warning(
            "Outbound control stream to [%s] failed. Restarting it. GaveUpSystemMessageException: "
            "Gave up sending system message to [%s] after %s.",
            remote,
            remote,
            _pretty(after),
        )
        pending = len(self.unacknowledged)
        self._send_unacknowledged_to_dead_letters()
        self.unacknowledged.clear()
        self._quarantine(
            f"SystemMessageDelivery stopped with [{pending}] pending system messages."
        )
        self.clear()
        return True

    def stop(self) -> None:
        """postStop at shutdown: the unacknowledged messages are dead letters. No quarantine,
        as the transport is closing."""
        self._send_unacknowledged_to_dead_letters()
        self.unacknowledged.clear()
        self.resending.clear()
        self._cancel_tick()

    def _quarantine(self, reason: str) -> None:
        """OutboundContext.quarantine: the current uid, if known."""
        peer = self.association.state.unique_remote_address
        self.association.quarantine(reason, None if peer is None else peer.uid, False)

    def clear_system_message_delivery(self, incarnation: int) -> None:
        """Pekko's ``ClearSystemMessageDelivery``, sent when the association is quarantined."""
        if incarnation <= self.incarnation:
            _log.debug("Clear system message delivery of [%s]", self._remote_address_log_param())
            self.clear()

    def clear(self) -> None:
        self._send_unacknowledged_to_dead_letters()
        self.seq_no = 0
        self.incarnation = self.association.state.incarnation
        self.unacknowledged.clear()
        self.resending.clear()
        self._cancel_tick()

    def _send_unacknowledged_to_dead_letters(self) -> None:
        remoting = self.association.remoting
        for envelope in self.unacknowledged:
            remoting.system.dead_letter(
                envelope.message, RemoteRef(envelope.path, remoting, envelope.uid)
            )

    def _schedule_tick(self) -> None:
        self._cancel_tick()
        scheduler = self.association.remoting.system.scheduler
        interval = self.association.remoting.settings.system_message_resend_interval
        self._tick = scheduler.schedule_once(interval, self._on_tick)

    def _cancel_tick(self) -> None:
        if self._tick is not None:
            self._tick.cancel()
            self._tick = None


def _pretty(seconds: float) -> str:
    """Pekko's PrettyDuration.pretty: the largest unit that fits, to 4 significant digits."""
    units = (("d", 86400.0), ("h", 3600.0), ("min", 60.0), ("s", 1.0), ("ms", 1e-3), ("μs", 1e-6))
    for unit, size in units:
        if seconds >= size:
            return f"{seconds / size:#.4g} {unit}"
    return f"{seconds * 1e9:#.4g} ns"
