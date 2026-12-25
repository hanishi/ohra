"""Associations: the state and the outbound connection for one peer address, Apache Pekko's
Artery ``Association`` and ``AssociationState`` with the ``OutboundHandshake`` stage.

An association lives as long as the system, across connections: it holds the peer's incarnation
and uid. Its connection opens on first use, and every connection begins with ``HandshakeReq``.
Frames wait for the handshake, the peer's uid, before they go out."""

from __future__ import annotations

import asyncio
import logging
import ssl
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from ..eventstream import EventStream
from ..mdc import NO_MDC, current_mdc
from ..ref import UNDEFINED_UID
from . import remoting as transport
from .control import HandshakeReq, Quarantined
from .quarantined_event import GracefulShutdownQuarantinedEvent, QuarantinedEvent
from .remoting import (
    OUTBOUND_BUFFER_BOUND,
    QUEUE_BOUND,
    TLS_HANDSHAKE_TIMEOUT,
    TLS_SHUTDOWN_TIMEOUT,
    Address,
    RemoteRef,
    UniqueAddress,
)
from .system_message_delivery import SystemMessageDelivery
from .throttler import Direction

if TYPE_CHECKING:
    from ..scheduler import Cancellable
    from .remoting import Remoting

_log = logging.getLogger("ohra.remote")


@dataclass(frozen=True)
class QuarantinedTimestamp:
    time: float
    harmless: bool = False


@dataclass
class AssociationState:
    """Pekko's AssociationState. A new incarnation or a quarantine is a new state; the uid is
    set in place once, by the first handshake, and ``last_used`` is touched in place, as
    Pekko's ``completeUniqueRemoteAddress`` and ``lastUsedTimestamp``."""

    last_used: float
    incarnation: int = 1
    unique_remote_address: UniqueAddress | None = None
    quarantined: Mapping[int, QuarantinedTimestamp] = field(
        default_factory=dict[int, QuarantinedTimestamp]
    )

    def is_quarantined(self, uid: int | None = None) -> bool:
        """With no uid, whether the current uid is quarantined (False before the handshake)."""
        if uid is None:
            if self.unique_remote_address is None:
                return False
            uid = self.unique_remote_address.uid
        return uid in self.quarantined

    def quarantined_but_harmless(self, uid: int) -> bool:
        q = self.quarantined.get(uid)
        return q is not None and q.harmless

    def new_incarnation(self, peer: UniqueAddress, now: float) -> AssociationState:
        return AssociationState(now, self.incarnation + 1, peer, self.quarantined)

    def new_quarantined(self, now: float, harmless: bool) -> AssociationState:
        a = self.unique_remote_address
        if a is None:
            return self
        quarantined = {**self.quarantined, a.uid: QuarantinedTimestamp(now, harmless)}
        return AssociationState(now, self.incarnation, a, quarantined)

    def __str__(self) -> str:
        a = self.unique_remote_address or "unknown"
        return f"AssociationState({self.incarnation}, {a})"


class _HandshakeTimeoutError(Exception):
    pass


# (path, uid, message, frame, wire): path and uid name the dead letter's recipient; a system
# message has no frame yet, its delivery numbers it from its JSON text, else wire is None
type _Held = tuple[str, int, object, bytes, str | None]


class Association:
    """One per peer address, for the system's lifetime."""

    def __init__(self, remoting: Remoting, remote_address: Address) -> None:
        self.remoting = remoting
        self.remote_address = remote_address
        self.state = AssociationState(remoting.system.scheduler.current_time)
        self._held: deque[_Held] = deque()
        self._settled = asyncio.Event()  # nothing held
        self._settled.set()
        self._task: asyncio.Task[None] | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._ended = asyncio.Event()  # set when the current connection is gone
        # this connection's handshake answered: until then a reconnect does not write system
        # messages, which a restarted peer's fresh acker would take for its own
        self._confirmed = False
        self._last_req = float("-inf")
        self._pacer: asyncio.Task[None] | None = None
        self._throttled: asyncio.Queue[bytes] = asyncio.Queue()
        self._stop_quarantined_timer: Cancellable | None = None
        self.system_delivery = SystemMessageDelivery(self)

    @property
    def connected(self) -> bool:
        """Its outbound connection is open."""
        return self._writer is not None

    @property
    def _now(self) -> float:
        return self.remoting.system.scheduler.current_time

    def full(self) -> bool:
        writer = self._writer
        return (
            writer is not None and writer.transport.get_write_buffer_size() > OUTBOUND_BUFFER_BOUND
        )

    # --- sending ---------------------------------------------------------------------------------

    def send(self, path: str, uid: int, msg: object, frame: bytes) -> None:
        """Association.send: to a quarantined uid only a plain path goes out, ohra's actor
        selection, so a restarted node can be reached; anything else is a dead letter."""
        if self.state.is_quarantined():
            if uid != UNDEFINED_UID:
                _log.debug(
                    "Dropping message [%s] to [%s] due to quarantined system [%s]",
                    type(msg).__name__,
                    path,
                    self.remote_address,
                )
                self.remoting.system.dead_letter(msg, RemoteRef(path, self.remoting, uid))
                return
            _log.debug(
                "Quarantine piercing attempt with message [%s] to [%s]", type(msg).__name__, path
            )
            self._setup_stop_quarantined_timer()
        self._send((path, uid, msg, frame, None))

    def send_system(self, path: str, uid: int, msg: object, wire: str) -> None:
        """A system message: dead letter to a quarantined uid; held with the frames until the
        peer's uid is known, then the delivery's to number and resend until acked."""
        if self.state.is_quarantined():
            _log.debug(
                "Dropping message [%s] to [%s] due to quarantined system [%s]",
                type(msg).__name__,
                path,
                self.remote_address,
            )
            self.remoting.system.dead_letter(msg, RemoteRef(path, self.remoting, uid))
        elif self.state.unique_remote_address is None or self._held:
            # behind what is held, so it keeps its place in the order
            self._hold((path, uid, msg, b"", wire))
        else:
            self.system_delivery.send(path, uid, msg, wire)

    def write_system(self, frame: bytes) -> bool:
        """Writes a system message's frame if the connection is ready and its handshake was
        answered; else makes sure one is being opened and returns False."""
        if (
            self._writer is not None
            and self.state.unique_remote_address is not None
            and self._confirmed
        ):
            self._write(frame)
            return True
        self._ensure_task()
        return False

    def send_control(self, msg: object) -> None:
        """Association.sendControl: control messages go out to a quarantined peer too."""
        if self.state.is_quarantined():
            _log.debug(
                "Send control message [%s] to quarantined [%s]",
                type(msg).__name__,
                self.remote_address,
            )
            self._setup_stop_quarantined_timer()
        self._send((self.remote_address.root, 0, msg, self.remoting.ctl_frame(msg), None))

    def _send(self, held: _Held) -> None:
        if self._writer is not None and self.state.unique_remote_address is not None:
            self._write(held[3])
        else:
            self._hold(held)

    def _hold(self, held: _Held) -> None:
        if len(self._held) < QUEUE_BOUND:
            self._held.append(held)
            self._settled.clear()
            self._ensure_task()
        else:
            self._dead_letter(held)

    def _ensure_task(self) -> None:
        if self._task is None:
            self._task = asyncio.get_running_loop().create_task(self._run())
            self.remoting._track(self._task)  # pyright: ignore[reportPrivateUsage]

    def _write(self, frame: bytes) -> None:
        """OutboundHandshake's onPush: a HandshakeReq first once inject_handshake_interval has
        passed since the last, so a restarted peer answers with its new uid."""
        now = self._now
        if now - self._last_req >= self.remoting.settings.inject_handshake_interval:
            self._write_req()
        self.state.last_used = now
        self._write_raw(frame)

    def _write_req(self) -> None:
        self._last_req = self.state.last_used = self._now
        self._write_raw(
            self.remoting.ctl_frame(HandshakeReq(self.remoting.address, self.remote_address))
        )

    def _write_raw(self, frame: bytes) -> None:
        writer = self._writer
        if writer is None:
            return
        if self.remoting.throttler is None:
            writer.write(frame)
            return
        if self._pacer is None:
            self._pacer = asyncio.get_running_loop().create_task(self._pace(writer))
            self.remoting._track(self._pacer)  # pyright: ignore[reportPrivateUsage]
        self._throttled.put_nowait(frame)

    async def _pace(self, writer: asyncio.StreamWriter) -> None:
        """Writes the queued frames as the throttler admits them; a refused frame is lost
        silently, as Pekko's blackhole."""
        while True:
            frame = await self._throttled.get()
            throttler = self.remoting.throttler
            if throttler is None or await throttler.admit(
                self.remote_address.host, self.remote_address.port, Direction.SEND, len(frame)
            ):
                writer.write(frame)

    def _flush(self) -> None:
        held = list(self._held)
        self._held.clear()
        self._settled.set()
        for path, uid, msg, frame, wire in held:
            if wire is None:
                self._write(frame)
            else:
                self.system_delivery.send(path, uid, msg, wire)
        self.system_delivery.try_resend()

    async def drain(self) -> None:
        """Waits until nothing is held, then for the connection's buffer."""
        await self._settled.wait()
        if self._writer is not None:
            # the connection died under us: the frame is a lost tell, as any
            try:
                await self._writer.drain()
            except OSError:
                pass

    def _dead_letter(self, held: _Held) -> None:
        path, uid, msg, _, _ = held
        self.remoting.system.dead_letter(msg, RemoteRef(path, self.remoting, uid))

    def _dead_letter_held(self) -> None:
        held = list(self._held)
        self._held.clear()
        self._settled.set()
        for item in held:
            self._dead_letter(item)

    # --- the handshake --------------------------------------------------------------------------

    def complete_handshake(self, peer: UniqueAddress) -> None:
        """Association.completeHandshake: the first uid is set in place, a different one starts a
        new incarnation. Held frames go out once the uid is known."""
        if peer.address != self.remote_address:
            raise ValueError(
                f"wrong remote address in completeHandshake, got {peer.address}, "
                f"expected {self.remote_address}"
            )
        current = self.state
        old = current.unique_remote_address
        if old == peer:
            pass
        elif old is None:
            current.unique_remote_address = peer
        else:
            self.state = current.new_incarnation(peer, self._now)
            self._cancel_stop_quarantined_timer()
            _log.debug(
                "Incarnation %s of association to [%s] with new UID [%s] (old UID [%s])",
                self.state.incarnation,
                peer.address,
                peer.uid,
                old.uid,
            )
        if self._writer is not None:
            self._confirmed = True
            self._flush()

    # --- quarantine ----------------------------------------------------------------------------

    def quarantine(self, reason: str, uid: int | None, harmless: bool) -> None:
        """Association.quarantine: only the current uid is quarantined, once. Harmless is a
        graceful shutdown's: the peer is not told."""
        if uid is None:
            _log.warning(
                "Quarantine of [%s] ignored because unknown UID. Reason: %s",
                self.remote_address,
                reason,
            )
            return
        current = self.state
        peer = current.unique_remote_address
        if peer is None:
            _log.info(
                "Quarantine of [%s] ignored because handshake not completed, quarantine request "
                "was for old incarnation. Reason: %s",
                self.remote_address,
                reason,
            )
            return
        if peer.uid != uid:
            _log.info(
                "Quarantine of [%s] ignored due to non-matching UID, quarantine requested for "
                "[%s] but current is [%s]. Reason: %s",
                self.remote_address,
                uid,
                peer.uid,
                reason,
            )
            self.system_delivery.clear_system_message_delivery(current.incarnation - 1)
            return
        if current.is_quarantined(uid):
            return
        self.state = current.new_quarantined(self._now, harmless)
        event: object
        if harmless:
            _log.info(
                "Association to [%s] having UID [%s] has been stopped. All messages to this UID "
                "will be delivered to dead letters. Reason: %s",
                self.remote_address,
                uid,
                reason,
            )
            event = GracefulShutdownQuarantinedEvent(peer, reason)
        else:
            _log.warning(
                "Association to [%s] with UID [%s] is irrecoverably failed. UID is now "
                "quarantined and all messages to this UID will be delivered to dead letters. "
                "Remote ActorSystem must be restarted to recover from this situation. "
                "Reason: %s",
                self.remote_address,
                uid,
                reason,
            )
            event = QuarantinedEvent(peer)
        self.remoting.system.event_stream.tell(EventStream.Publish(event))
        # end delivery of system messages to that incarnation after this point
        self.system_delivery.clear_system_message_delivery(current.incarnation)
        if not harmless:
            # try to tell the other system that we have quarantined it
            self.send_control(Quarantined(self.remoting.address, peer))
        self._setup_stop_quarantined_timer()

    def _setup_stop_quarantined_timer(self) -> None:
        self._cancel_stop_quarantined_timer()

        def stop() -> None:
            if self.state.is_quarantined():
                self._abort_quarantined()

        self._stop_quarantined_timer = self.remoting.system.scheduler.schedule_once(
            self.remoting.settings.stop_quarantined_after_idle, stop
        )

    def _cancel_stop_quarantined_timer(self) -> None:
        if self._stop_quarantined_timer is not None:
            self._stop_quarantined_timer.cancel()
            self._stop_quarantined_timer = None

    def _abort_quarantined(self) -> None:
        """Stops the outbound connection; the next send opens a new one."""
        if self._task is not None:
            self._task.cancel()

    def removed_after_quarantined(self) -> None:
        """The registry forgot this association: its timers and connection stop."""
        self.cancel_timers()
        self._abort_quarantined()
        _log.info("Unused association to [%s] removed after quarantine", self.remote_address)

    def cancel_timers(self) -> None:
        self._cancel_stop_quarantined_timer()

    # --- the connection -------------------------------------------------------------------------

    async def _run(self) -> None:
        """Opens the connection and handshakes, retrying within handshake_timeout while frames
        are held or system messages wait to be resent; ends when the connection ends with
        neither."""
        current_mdc.set(NO_MDC)  # not the one of the message whose tell opened the connection
        settings = self.remoting.settings
        loop = asyncio.get_running_loop()
        deadline = loop.time() + settings.handshake_timeout
        try:
            while True:
                connection = await self._connect(deadline)
                await self._handshake_then_read(*connection, deadline)
                if not self._held and not self.system_delivery.resending:
                    return
                if self.state.unique_remote_address is not None:
                    # a handshaken connection ended: the next handshake gets its own timeout
                    deadline = loop.time() + settings.handshake_timeout
                # the connection ended before the handshake: try again within the deadline
                if loop.time() + settings.handshake_retry_interval >= deadline:
                    raise _HandshakeTimeoutError
                await asyncio.sleep(settings.handshake_retry_interval)
        except _HandshakeTimeoutError:
            _log.debug(
                "Handshake with [%s] did not complete within %d ms",
                self.remote_address,
                settings.handshake_timeout * 1000,
            )
            # sendQueuePostStop: held system messages are dead letters, and they may not all
            # have been delivered
            count = sum(1 for item in self._held if item[4] is not None)
            self._dead_letter_held()
            if count:
                peer = self.state.unique_remote_address
                self.quarantine(
                    f"SendQueue stopped with [{count}] pending system messages.",
                    None if peer is None else peer.uid,
                    False,
                )
        finally:
            self._task = None
            self._dead_letter_held()

    async def _connect(self, deadline: float) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        loop = asyncio.get_running_loop()
        host, port = self.remote_address.host, self.remote_address.port
        tls = self.remoting.tls
        while True:
            self.state.last_used = self._now  # as each HandshakeReq Pekko pushes while connecting
            try:
                # a host that drops SYNs would hold the connect for the OS's timeout
                async with asyncio.timeout(max(0.0, deadline - loop.time())):
                    if tls is None:
                        return await asyncio.open_connection(host, port)
                    reader, writer = await asyncio.open_connection(
                        host,
                        port,
                        ssl=tls.client_context(),
                        server_hostname=host,
                        ssl_handshake_timeout=TLS_HANDSHAKE_TIMEOUT,
                        ssl_shutdown_timeout=TLS_SHUTDOWN_TIMEOUT,
                    )
                reason = tls.verify_session(writer.get_extra_info("peercert"))
                if reason is None:
                    return reader, writer
                writer.transport.abort()
                raise ssl.SSLCertVerificationError(None, reason)
            except OSError as e:
                if isinstance(e, ssl.SSLError):
                    _log.warning("TLS connection to %s:%s failed: %s", host, port, e)
                else:
                    # every tick to a dead peer: keep it quiet
                    _log.debug("cannot connect to %s:%s: %r", host, port, e)
            retry = self.remoting.settings.handshake_retry_interval
            if loop.time() + retry >= deadline:
                raise _HandshakeTimeoutError
            await asyncio.sleep(retry)

    async def _handshake_then_read(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, deadline: float
    ) -> None:
        """OutboundHandshake: HandshakeReq first, again every handshake_retry_interval until the
        uid is known, failing at the deadline; then reads until the peer closes."""
        loop = asyncio.get_running_loop()
        retry = self.remoting.settings.handshake_retry_interval
        self._writer = writer
        self._confirmed = False
        self._ended = ended = asyncio.Event()
        self._throttled = asyncio.Queue()
        try:
            self._write_req()
            if self.state.unique_remote_address is not None:
                self._flush()
            while True:
                timeout: float | None = None
                if self.state.unique_remote_address is None:
                    left = deadline - loop.time()
                    if left <= 0:
                        raise _HandshakeTimeoutError
                    timeout = min(retry, left)
                try:
                    async with asyncio.timeout(timeout):
                        # the peer writes nothing on this connection: this waits for its end
                        if not await reader.read(65536):
                            return
                except TimeoutError:
                    if self.state.unique_remote_address is None:
                        self._write_req()
        except OSError as e:
            _log.debug("connection to %s ended: %s", self.remote_address, e)
        finally:
            self._writer = None
            if self._pacer is not None:
                self._pacer.cancel()
                self._pacer = None
            await transport.close_writer(writer, self.remoting.settings.shutdown_flush_timeout)
            ended.set()

    async def close_connection(self, abort: bool) -> None:
        """Closes the outbound connection, by abort or gracefully, or stops a connect in
        progress; returns once it is gone. The association and its state stay."""
        task = self._task
        if task is None:
            return
        writer = self._writer
        if writer is None:
            task.cancel()  # still connecting
            await asyncio.wait([task])  # not await: that would eat our cancellation
            return
        # the connection, not the task: one still handshaking connects again
        ended = self._ended
        if abort:
            writer.transport.abort()
        writer.close()
        try:
            async with asyncio.timeout(self.remoting.settings.shutdown_flush_timeout):
                await ended.wait()
        except TimeoutError:
            writer.transport.abort()
            await ended.wait()
