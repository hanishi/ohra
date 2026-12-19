"""Remoting: actors on other ohra nodes, addressed by path, over TCP.

    async with ActorSystem(guardian, "a", address=("10.0.0.1", 2552)) as system:
        greeter = system.resolve("ohra://b@10.0.0.2:2552/user/greeter")
        greeter.tell(Greet("pekko", reply_to))        # Greet is @remotable

Modelled on Apache Pekko's Artery, with its handshake, quarantine and acked system-message
delivery, and Pekko's remote watch; membership is the cluster's. A node has a UniqueAddress
(host, port, and a uid per incarnation). Frames are length-prefixed JSON, gzipped over 32 KiB.
A message for a path nobody owns is a dead letter on the receiving node.
"""

from __future__ import annotations

import asyncio
import contextlib
import gzip
import json
import logging
import re
import secrets
import struct
import weakref
import zlib
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from ..eventstream import EventStream
from ..ref import UNDEFINED_UID, ActorRef, FunctionRef, LocalRef
from .serialization import (
    Json,
    OversizedPayloadError,
    Serialization,
    SerializationError,
    remotable,
)
from .settings import RemoteSettings
from .throttler import Direction, Throttler
from .tls import RotatingKeysSSLEngineProvider

_log = logging.getLogger("ohra.remote")
MAX_FRAME = 16 * 2**20
# a frame body over this goes gzipped, as Pekko's ddata serializer gzips its large payloads
COMPRESS_ABOVE = 32 * 1024
QUEUE_BOUND = 1000  # frames held for a peer while its connection is being opened
# bytes a connected peer may leave unread before tells to it are dead letters, as Pekko's
# outbound-message-queue-size: a peer that stopped reading must not grow memory without end
OUTBOUND_BUFFER_BOUND = MAX_FRAME
# how long closing a TLS connection waits for the peer's close_notify, as Pekko's
# shutdown-flush-timeout: a frozen or partitioned peer must not hold up termination
TLS_SHUTDOWN_TIMEOUT = 1.0
# how long a TLS handshake may take, as Pekko's tcp.connection-timeout: a peer that connects and
# says nothing must not hold a socket and a task
TLS_HANDSHAKE_TIMEOUT = 5.0

if TYPE_CHECKING:
    from ..behavior import Behavior
    from ..cell import ActorCell
    from ..cluster.core import Cluster
    from ..scheduler import Cancellable
    from ..system import ActorSystem
    from .association import Association
    from .control import HandshakeReq
    from .sysmsg import SystemMessage


@remotable
@dataclass(frozen=True)
class Address:
    """A system's name and listening address. Ordered by (host, port), as Pekko's
    addressOrdering."""

    name: str
    host: str
    port: int

    @staticmethod
    def parse(text: str) -> Address:
        """``ohra://name@host:port``."""
        if not text.startswith("ohra://") or "@" not in text or ":" not in text.rpartition("@")[2]:
            raise ValueError(f"not an address: {text!r}")
        name, _, hostport = text[len("ohra://") :].rstrip("/").rpartition("@")
        host, _, port = hostport.rpartition(":")
        return Address(name, host, int(port))

    @property
    def root(self) -> str:
        return f"ohra://{self.name}@{self.host}:{self.port}"

    def __lt__(self, other: Address) -> bool:
        return (self.host, self.port) < (other.host, other.port)


@remotable
@dataclass(frozen=True)
class UniqueAddress:
    """Where a system listens, plus a uid that changes every time the process restarts."""

    host: str
    port: int
    uid: int
    name: str

    @property
    def address(self) -> Address:
        return Address(self.name, self.host, self.port)

    @property
    def authority(self) -> str:
        return f"{self.name}@{self.host}:{self.port}"

    @property
    def root(self) -> str:
        return f"ohra://{self.authority}"

    def __lt__(self, other: UniqueAddress) -> bool:
        return (self.host, self.port, self.uid) < (other.host, other.port, other.uid)


class RemoteRef[T](ActorRef[T]):
    """A ref to an actor on another node. tell serializes and sends; offer awaits the connection's
    backpressure."""

    __slots__ = ("_path", "_remoting", "_uid")

    def __init__(self, path: str, remoting: Remoting, uid: int = UNDEFINED_UID) -> None:
        self._path = path
        self._remoting = remoting
        self._uid = uid

    @property
    def path(self) -> str:
        return self._path

    @property
    def uid(self) -> int:
        return self._uid

    @property
    def address(self) -> Address:
        """Pekko's ``path.address``: the node the actor lives on."""
        return _address_of(self._path)

    def tell(self, msg: T) -> None:
        self._remoting.send(self._path, msg, self._uid)

    async def offer(self, msg: T) -> None:
        await self._remoting.offer(self._path, msg, self._uid)

    def is_watch_intercepted(self, watchee: ActorRef[Any], watcher: ActorRef[Any]) -> bool:
        """Pekko's ``isWatchIntercepted``: a watch of this ref by anyone but the remote watcher
        goes to the remote watcher, which watches on the watcher's behalf; only the remote
        watcher's own watches go on the wire."""
        remote_watcher = self._remoting.remote_watcher
        return remote_watcher is not None and watcher != remote_watcher and watchee == self

    def send_system_message(self, message: SystemMessage) -> None:
        """Pekko's ``RemoteActorRef.sendSystemMessage``: to the node, with acked delivery, unless
        it is a watch the remote watcher intercepts."""
        from .remote_watcher import UnwatchRemote, WatchRemote
        from .sysmsg import Unwatch, Watch

        remoting = self._remoting
        remote_watcher = remoting.remote_watcher
        match message:
            case Watch(watchee, watcher):
                if self.is_watch_intercepted(watchee, watcher):
                    assert remote_watcher is not None
                    remote_watcher.tell(WatchRemote(watchee, watcher))
                elif remote_watcher is not None:
                    remoting.send(self._path, message, self._uid)
                else:
                    remoting.warn_if_unsafe_deathwatch_without_cluster(watchee, watcher, "Watch")
            case Unwatch(watchee, watcher):
                if self.is_watch_intercepted(watchee, watcher):
                    assert remote_watcher is not None
                    remote_watcher.tell(UnwatchRemote(watchee, watcher))
                elif remote_watcher is not None:
                    remoting.send(self._path, message, self._uid)
            case _:
                remoting.send(self._path, message, self._uid)

    def _identity(self) -> tuple[str, int] | None:
        return (self._path, self._uid)


class EmptyLocalActorRef[T](ActorRef[T]):
    """Pekko's EmptyLocalActorRef: what a payload ref to a local path with no actor decodes to.
    It keeps the path and sends what it receives to dead letters."""

    __slots__ = ("_path", "_system", "_uid")

    def __init__(self, system: ActorSystem[Any], path: str, uid: int = UNDEFINED_UID) -> None:
        self._system = system
        self._path = path
        self._uid = uid

    @property
    def path(self) -> str:
        return self._path

    @property
    def uid(self) -> int:
        return self._uid

    def tell(self, msg: T) -> None:
        self._system.dead_letter(msg, self)

    def _identity(self) -> tuple[str, int] | None:
        return (self._path, self._uid)


class TempRefs:
    """Paths for refs that have no actor behind them: ask reply refs and adapters.
    Weakly held, so an entry lives exactly as long as the ref it stands for."""

    def __init__(self, root: str) -> None:
        self._root = root
        self._by_path: weakref.WeakValueDictionary[str, ActorRef[Any]] = (
            weakref.WeakValueDictionary()
        )
        self._paths: weakref.WeakKeyDictionary[ActorRef[Any], str] = weakref.WeakKeyDictionary()
        self._n = 0

    def register(self, ref: ActorRef[Any]) -> str:
        path = self._paths.get(ref)
        if path is None:
            self._n += 1
            path = f"{self._root}/temp/${self._n}"
            self._by_path[path] = ref
            self._paths[ref] = path
        return path

    def get(self, path: str) -> ActorRef[Any] | None:
        return self._by_path.get(path)


_UID = re.compile(r"-?[0-9]+")


def split_uid(text: str) -> tuple[str, int]:
    """``path#uid`` → (path, uid), and a plain path → (path, ``UNDEFINED_UID``): Pekko's
    ``ActorPathExtractor`` reading the uid fragment, a 32-bit Int in decimal digits. ValueError
    on any other fragment."""
    path, sep, uid = text.partition("#")
    if not sep:
        return path, UNDEFINED_UID
    if _UID.fullmatch(uid) is None or not -(2**31) <= (n := int(uid)) < 2**31:
        raise ValueError(f"not a uid in {text!r}")
    return path, n


def with_uid(path: str, uid: int) -> str:
    """Pekko's ``toSerializationFormat``: the path, then ``#uid`` unless the uid is undefined."""
    return path if uid == UNDEFINED_UID else f"{path}#{uid}"


def tell_or_drop(
    log: logging.Logger, system: ActorSystem[Any], recipient: ActorRef[Any], message: Any
) -> None:
    """Tell ``recipient`` ``message``. Pekko's tell never throws: a message that cannot be
    serialized for a remote recipient is logged and dropped by Artery's Encoder (Codecs.scala),
    naming the top-level message, where ohra's remote tell raises; the topic and the sharding
    region call this to do the same and go on."""
    try:
        recipient.tell(message)
    except OversizedPayloadError as e:  # as Artery's Encoder
        name = type(message).__qualname__
        reason = (
            f"Discarding oversized payload sent to {recipient}: max allowed size {e.limit} "
            f"bytes. Message type [{name}]."
        )
        log.error("Failed to serialize oversized message [%s].", name, exc_info=True)
        system.dropped(message, reason, recipient)
    except SerializationError:  # Artery logs and drops it
        log.error("Failed to serialize message [%s].", type(message).__qualname__, exc_info=True)


def resolve_local(system: ActorSystem[Any], path: str) -> ActorRef[Any]:
    """The local ref at path, walking the actor tree from the root; a ``#uid`` suffix must match
    the actor's uid (Pekko's ``getChild(name, uid)``). LookupError if there is none."""
    try:
        path, uid = split_uid(path)
    except ValueError as e:
        raise LookupError(str(e)) from None
    root = system.address.root if system.address is not None else f"ohra://{system.name}"
    if not path.startswith(root + "/"):
        raise LookupError(f"{path} is not on this system ({root})")
    segments = path[len(root) + 1 :].split("/")
    cell: ActorCell[Any]
    match segments[0]:
        case "user":
            cell = system._root  # pyright: ignore[reportPrivateUsage]
        case "system":
            cell = system._system_root  # pyright: ignore[reportPrivateUsage]
        case _:
            raise LookupError(f"{path}: only /user and /system paths resolve")
    names = segments[1:]
    for i, name in enumerate(names):
        if name.startswith("$$") and i == len(names) - 1:  # Pekko's getFunctionRefOrNobody
            ref = cell.function_refs.get(name)
            if ref is None or (uid != UNDEFINED_UID and ref.uid != uid):
                raise LookupError(f"no actor at {path}")
            return ref
        child = cell.children.get(name)
        if child is None:
            raise LookupError(f"no actor at {path}")
        cell = child
    if uid != UNDEFINED_UID and cell.uid != uid:
        raise LookupError(f"no actor at {path} with uid {uid}")
    return cell.ref


def pack(obj: Json) -> bytes:
    return _framed(json.dumps(obj, separators=(",", ":")).encode())


def _checked(body: bytes) -> bytes:
    # before compression: the receiver bounds the inflated body by the same limit
    if len(body) > MAX_FRAME:
        raise OversizedPayloadError(len(body), MAX_FRAME)
    return _framed(body)


def _framed(body: bytes) -> bytes:
    """The length, then the body: gzipped when over COMPRESS_ABOVE, with mtime=0 so the same
    body is the same bytes. JSON never starts with 0x1f, so gzip's magic marks it."""
    if len(body) > COMPRESS_ABOVE:
        body = gzip.compress(body, compresslevel=6, mtime=0)  # Java's GZIPOutputStream level
    return struct.pack(">I", len(body)) + body


async def read_frame(reader: asyncio.StreamReader) -> Json | None:
    """The next frame, or None at a clean end of stream. Raises ValueError for an oversized
    frame, compressed or inflated: MAX_FRAME bounds the uncompressed body too, and inflation
    stops one byte past it, so a small frame cannot inflate without end."""
    try:
        (n,) = struct.unpack(">I", await reader.readexactly(4))
        if n > MAX_FRAME:
            raise ValueError(f"frame of {n} bytes exceeds {MAX_FRAME}")
        body = await reader.readexactly(n)
    except asyncio.IncompleteReadError:
        return None
    if body[:2] == b"\x1f\x8b":
        inflater = zlib.decompressobj(wbits=31)
        try:
            body = inflater.decompress(body, MAX_FRAME + 1)
        except zlib.error as e:
            raise ValueError(f"bad compressed frame: {e}") from None
        if len(body) > MAX_FRAME:
            raise ValueError(f"frame inflates past {MAX_FRAME} bytes, which exceeds the limit")
        if not inflater.eof:
            raise ValueError("truncated compressed frame")
        if inflater.unused_data:  # bytes or a second gzip member after the first
            raise ValueError("trailing data after a compressed frame")
    return json.loads(body)


def _address_of(path: str) -> Address:
    """The Address of ohra://name@host:port/...; LookupError if the path is not shaped like
    that."""
    parts = path.split("/", 3)
    if len(parts) < 4 or not path.startswith("ohra://") or "@" not in parts[2]:
        raise LookupError(f"{path} is not a remote path (ohra://name@host:port/...)")
    name, _, hostport = parts[2].rpartition("@")
    host, _, port = hostport.rpartition(":")
    if not host or not port.isdigit():
        raise LookupError(f"{path} has no host:port")
    return Address(name, host, int(port))


def _reject(writer: asyncio.StreamWriter, reason: str) -> None:
    _log.warning("rejecting TLS connection from %s: %s", writer.get_extra_info("peername"), reason)


async def close_writer(writer: asyncio.StreamWriter, timeout: float) -> None:
    """Close, waiting at most ``timeout`` (Pekko's shutdown-flush-timeout) for the unsent bytes to
    go out; past it the connection is dropped. A close waits for its buffer to empty, which a
    peer that stopped reading never lets happen."""
    writer.close()
    try:
        async with asyncio.timeout(timeout):
            await writer.wait_closed()
    except TimeoutError:
        writer.transport.abort()
    except asyncio.CancelledError:
        writer.transport.abort()
        raise
    except OSError:
        pass


class Remoting:
    """One per system with an address. Owns the temp table, the listener and the connections."""

    def __init__(
        self,
        system: ActorSystem[Any],
        address: UniqueAddress,
        tls: RotatingKeysSSLEngineProvider | None = None,
        settings: RemoteSettings | None = None,
    ) -> None:
        self.system = system
        self.settings = settings or RemoteSettings()
        self.address = address
        self.tls = tls
        """Set when connections run over TLS, both ways."""
        self.throttler: Throttler | None = None
        """The test transport: set by the multi-node testkit's `test_transport(on=True)`."""
        self.temp = TempRefs(address.root)
        self._associations: dict[Address, Association] = {}
        self._inbound: dict[tuple[str, int], set[asyncio.StreamWriter]] = {}
        self._server: asyncio.Server | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        self._closed = False
        self._flushing = False
        self._flush_remaining: set[UniqueAddress] = set()
        self._flushed = asyncio.Event()
        self._termination_hints: set[Cancellable] = set()
        self._remove_quarantined: Cancellable | None = None
        from .system_message_delivery import SystemMessageAcker

        self._acker = SystemMessageAcker(address, self.send_control)
        self._ack_reply_to = json.dumps(Serialization.encode(address, str), separators=(",", ":"))
        self.remote_watcher: ActorRef[Any] | None = None
        """Pekko's ``provider.remoteWatcher``: ``/system/remote-watcher`` when it runs."""
        self.listening = asyncio.Event()
        """Set once listen() has run, however it went: the cluster waits for it before joining."""

    def ref_path(self, ref: ActorRef[Any]) -> str:
        """The path another node can send to: a local or remote ref's own path, else a temp path
        here."""
        # a function ref with an owner (an adapter, a stage actor) travels as its own path
        if (
            isinstance(ref, LocalRef | RemoteRef | EmptyLocalActorRef)
            or (isinstance(ref, FunctionRef) and ref.owner is not None)
            or ref is self.system
            or ref is self.system.ignore_ref
        ):
            # the system itself is its guardian's path, which resolves on this node
            return with_uid(ref.path, ref.uid)
        return self.temp.register(ref)

    def resolve(self, path: str) -> ActorRef[Any]:
        """A local ref, a temp ref or a RemoteRef for ``path`` or ``path#uid``; a plain path names
        any incarnation."""
        if path.startswith(self.address.root + "/temp/"):
            ref = self.temp.get(path)
            if ref is None:
                raise LookupError(f"{path} has expired")
            return ref
        if path == self.system.ignore_ref.path:
            return self.system.ignore_ref
        if path.startswith(self.address.root + "/"):
            return resolve_local(self.system, path)
        _address_of(path)  # validates host:port
        try:
            base, uid = split_uid(path)
        except ValueError as e:
            raise LookupError(str(e)) from None
        return RemoteRef(base, self, uid)

    def resolve_payload(self, path: str) -> ActorRef[Any]:
        """Pekko's resolveActorRef for a ref inside a message: decoding never fails on a local
        /user, /system or /temp path, an unknown one is an EmptyLocalActorRef."""
        try:
            return self.resolve(path)
        except LookupError:
            try:
                base, uid = split_uid(path)
            except ValueError:
                raise LookupError(f"{path}: not a path") from None
            root = self.address.root
            if base[len(root) :].split("/")[1:2] not in (["user"], ["system"], ["temp"]):
                raise
            _log.debug(
                "Resolve (deserialization) of path [%s] doesn't match an active actor. "
                "It has probably been stopped, using dead letters.",
                path,
            )
            return EmptyLocalActorRef(self.system, base, uid)

    # --- outbound -------------------------------------------------------------------------------

    def send(self, path: str, msg: object, uid: int = UNDEFINED_UID) -> None:
        """Never blocks and never raises for network reasons; raises SerializationError for an
        unsendable message. A uid pins the recipient's incarnation, as Pekko's recipient ref."""
        from .sysmsg import SystemMessage
        from .system_message_delivery import AckedDeliveryMessage

        if isinstance(msg, SystemMessage | AckedDeliveryMessage):
            self._send_system(path, msg, uid)
            return
        # before touching the network: an unsendable message opens nothing
        frame = self._frame(with_uid(path, uid), msg)
        if self._closed:
            self.system.dead_letter(msg, RemoteRef(path, self, uid))
            return
        association = self.association(_address_of(path))
        if association.full():  # an offer waits for room instead
            self.system.dead_letter(msg, RemoteRef(path, self, uid))
            return
        association.send(path, uid, msg, frame)

    async def offer(self, path: str, msg: object, uid: int = UNDEFINED_UID) -> None:
        from .sysmsg import SystemMessage
        from .system_message_delivery import AckedDeliveryMessage

        if isinstance(msg, SystemMessage | AckedDeliveryMessage):
            self._send_system(path, msg, uid)  # its delivery holds it until acked
            return
        frame = self._frame(with_uid(path, uid), msg)
        if self._closed:
            self.system.dead_letter(msg, RemoteRef(path, self, uid))
            return
        association = self.association(_address_of(path))
        association.send(path, uid, msg, frame)
        await association.drain()

    def _send_system(self, path: str, msg: object, uid: int) -> None:
        """Pekko's send of a system message: through the association's acked delivery. The
        message is encoded to JSON text once; each numbering splices it into a frame."""
        wire = self._json(msg)
        # before touching the network, with a seq longer than any real one: an unsendable
        # message opens nothing and numbers nothing
        self.system_frame(with_uid(path, uid), wire, 2**63)
        if self._closed:
            self.system.dead_letter(msg, RemoteRef(path, self, uid))
            return
        self.association(_address_of(path)).send_system(path, uid, msg, wire)

    def _frame(self, path: str, msg: object) -> bytes:
        message = self._json(msg)
        return _checked(
            f'{{"kind":"msg","to":{json.dumps(path)},"from":null,"message":{message}}}'.encode()
        )

    def _json(self, msg: object) -> str:
        """``msg`` as JSON text. A value nested too deep for the encoder is unsendable, as one the
        receiver's ``json.loads`` would refuse."""
        try:
            return json.dumps(Serialization.encode(msg, self.ref_path), separators=(",", ":"))
        except RecursionError as e:
            raise SerializationError("message nested too deep to encode") from e

    def system_frame(self, to: str, wire: str, seq_no: int) -> bytes:
        """A system message's frame, numbered for acked delivery; acks go to ``ack_reply_to``.
        ``wire`` is the message's JSON text."""
        body = (
            f'{{"kind":"sys","to":{json.dumps(to)},"seq":{seq_no},'
            f'"ack_reply_to":{self._ack_reply_to},"message":{wire}}}'
        ).encode()
        return _checked(body)

    def ctl_frame(self, msg: object) -> bytes:
        """A control message's frame: the handshake, quarantine and termination messages."""
        return pack({"kind": "ctl", "message": Serialization.encode(msg, self.ref_path)})

    def association(self, address: Address) -> Association:
        """Pekko's ``association(remoteAddress)``: the one association to ``address``, created
        on first use. ValueError for this system's own address."""
        association = self._associations.get(address)
        if association is None:
            if address == self.address.address:
                raise ValueError(f"Unexpected association to local address {address}")
            from .association import Association

            association = self._associations[address] = Association(self, address)
        return association

    @property
    def remote_addresses(self) -> frozenset[Address]:
        """Pekko's ``remoteAddresses``: the addresses with an association."""
        return frozenset(self._associations)

    def start_remote_watcher(self, system_root: ActorCell[Any], cluster: Cluster | None) -> None:
        """Pekko's ``createOrNone(createRemoteWatcher)``: a cluster node runs the cluster's
        remote watcher at ``/system/remote-watcher``, as ``ClusterActorRefProvider`` chooses; any
        other system logs ``warnIfUseUnsafeWithoutCluster``'s line and runs ``RemoteWatcher``
        only when ``use_unsafe_remote_features_outside_cluster`` is on."""
        from .remote_watcher import remote_watcher, watch_failure_detector

        s = self.settings.watch_failure_detector
        scheduler = self.system.scheduler
        intervals = (s.heartbeat_interval, s.unreachable_nodes_reaper_interval)
        behavior: Behavior[Any]
        if cluster is not None:
            from ..cluster.remote_watcher import cluster_remote_watcher

            behavior = cluster_remote_watcher(
                watch_failure_detector(s, lambda: scheduler.current_time),
                *intervals,
                s.expected_response_after,
                cluster,
            )
        else:
            if self.settings.use_unsafe_remote_features_outside_cluster:
                _log.info(
                    "Cluster not in use - enabling unsafe features anyway because "
                    "'use_unsafe_remote_features_outside_cluster' has been enabled."
                )
            else:
                _log.warning(
                    "Cluster not in use - Using the cluster is recommended if you need remote "
                    "watch."
                )
                return
            behavior = remote_watcher(
                watch_failure_detector(s, lambda: scheduler.current_time),
                *intervals,
                s.expected_response_after,
            )
        self.remote_watcher = system_root.spawn_child(behavior, "remote-watcher", None).ref

    def warn_if_unsafe_deathwatch_without_cluster(
        self, watchee: ActorRef[Any], watcher: ActorRef[Any], action: str
    ) -> None:
        """Pekko's ``warnIfUnsafeDeathwatchWithoutCluster``: a remote watch dropped, because no
        remote watcher runs or the one that runs does not watch that node."""
        _log.warning("Dropped remote %s: disabled for [%s -> %s]", action, watcher, watchee)

    def complete_handshake(self, peer: UniqueAddress) -> None:
        self.association(peer.address).complete_handshake(peer)

    def send_control(self, to: Address, msg: object) -> None:
        """Pekko's ``sendControl``: through this node's own association to ``to``."""
        if not self._closed:
            self.association(to).send_control(msg)

    # --- inbound --------------------------------------------------------------------------------

    async def listen(self) -> None:
        try:
            if self.tls is not None:
                self.tls.server_context()  # bad files fail startup, not the first connection
            if self._server is None:
                self._server = await asyncio.start_server(
                    self._accept, self.address.host, self.address.port
                )
                self._start_remove_quarantined_association_task()
        finally:
            self.listening.set()

    def _start_remove_quarantined_association_task(self) -> None:
        after = self.settings.remove_quarantined_association_after
        self._remove_quarantined = self.system.scheduler.schedule_with_fixed_delay(
            after, after / 2, lambda: self._remove_unused_quarantined(after)
        )

    def _remove_unused_quarantined(self, after: float) -> None:
        """AssociationRegistry.removeUnusedQuarantined: an association unused for ``after``
        whose uid is quarantined or unknown is forgotten."""
        if self._closed:
            return
        now = self.system.scheduler.current_time
        for address, association in list(self._associations.items()):
            state = association.state
            if now - state.last_used >= after and (
                state.unique_remote_address is None or state.is_quarantined()
            ):
                del self._associations[address]
                association.removed_after_quarantined()

    def quarantine(
        self, address: Address, uid: int | None, reason: str, harmless: bool = False
    ) -> None:
        """ArteryTransport.quarantine: nothing more is delivered to or from ``uid`` at
        ``address``; ignored unless ``uid`` is the association's current one."""
        self.association(address).quarantine(reason, uid, harmless)

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._track(asyncio.current_task())
        if self.tls is not None:
            # per connection, with the current context, so rotated files reach new connections
            try:
                await writer.start_tls(
                    self.tls.server_context(),
                    ssl_handshake_timeout=TLS_HANDSHAKE_TIMEOUT,
                    ssl_shutdown_timeout=TLS_SHUTDOWN_TIMEOUT,
                )
            except BaseException as e:
                # start_tls gave the socket to an SSL protocol that never tells this stream it
                # closed, so wait_closed would wait forever: drop the socket instead
                writer.transport.abort()
                if not isinstance(e, OSError):  # cancelled by close()
                    raise
                # a failed handshake, or files that do not load mid-rotation
                _reject(writer, str(e))
                return
        try:
            if self.tls is not None:
                reason = self.tls.verify_session(writer.get_extra_info("peercert"))
                if reason is not None:
                    _reject(writer, reason)
                    return
            await self.read_loop(reader, writer)
        finally:
            await close_writer(writer, self.settings.shutdown_flush_timeout)

    async def read_loop(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """One inbound connection. Every frame passes the throttler, then Pekko's
        InboundHandshake: the connection's origin is the peer of its first HandshakeReq to this
        node, and frames before it are dropped."""
        from .control import HandshakeReq, HandshakeRsp

        origin: UniqueAddress | None = None
        claimed: UniqueAddress | None = None  # who the first HandshakeReq says it is from
        try:
            while (frame := await read_frame(reader)) is not None:
                control = self._control_of(frame)
                if claimed is None and isinstance(control, HandshakeReq):
                    claimed = control.from_
                    self._inbound.setdefault((claimed.host, claimed.port), set()).add(writer)
                if (
                    self.throttler is not None
                    and claimed is not None
                    # ponytail: re-packs the frame for its size; the test transport only
                    and not await self.throttler.admit(
                        claimed.host, claimed.port, Direction.RECEIVE, len(pack(frame))
                    )
                ):
                    continue
                if isinstance(control, HandshakeReq):
                    if self._on_handshake_req(control) and origin is None:
                        origin = control.from_
                elif isinstance(control, HandshakeRsp):
                    # InboundHandshake, before the quarantine check, as in Pekko's control stream
                    association = self.association(control.from_.address)
                    association.state.last_used = self.system.scheduler.current_time
                    association.complete_handshake(control.from_)
                elif origin is None:
                    self._drop_unknown(frame, claimed)
                elif self._dropped_as_quarantined(frame, control, origin):
                    pass
                elif control is not None:
                    self._handle_control(control)
                else:
                    self._handle(frame)
        # json.loads raises RecursionError, not ValueError, on a frame nested too deep
        except (ValueError, RecursionError, OSError) as e:
            _log.warning("closing connection: %s", e)
        finally:
            if claimed is not None:
                key = (claimed.host, claimed.port)
                writers = self._inbound.get(key)
                if writers is not None:
                    writers.discard(writer)
                    if not writers:
                        del self._inbound[key]

    def _control_of(self, frame: Json) -> object:
        """The decoded message of a ``ctl`` frame, else None."""
        if not isinstance(frame, dict) or frame.get("kind") != "ctl":
            return None
        try:
            return Serialization.decode(frame.get("message"), self.resolve_payload)
        except Exception as e:
            _log.debug("malformed control frame: %r", e)
            return None

    def _on_handshake_req(self, req: HandshakeReq) -> bool:
        """InboundHandshake's onHandshakeReq: True if it was for this node."""
        from .control import HandshakeRsp

        if req.to != self.address.address:
            _log.warning(
                "Dropping Handshake Request from [%s] addressed to unknown local address [%s]. "
                "Local address is [%s]. Check that the sending system uses the same address to "
                "contact recipient system as defined in the 'address=' of the recipient system. "
                "The name of the ActorSystem must also match.",
                req.from_,
                req.to,
                self.address.address,
            )
            return False
        self.complete_handshake(req.from_)
        self.send_control(req.from_.address, HandshakeRsp(self.address))
        return True

    def _dropped_as_quarantined(self, frame: Json, control: object, origin: UniqueAddress) -> bool:
        """InboundQuarantineCheck: a frame from a quarantined incarnation is dropped, and the
        sender is told, unless the quarantine is harmless or the frame is a heartbeat or a
        Quarantined."""
        from .control import HeartbeatMessage, Quarantined

        association = self.association(origin.address)
        if not association.state.is_quarantined(origin.uid):
            return False
        message = control
        if message is None and isinstance(frame, dict):
            try:
                message = Serialization.decode(frame.get("message"), self.resolve_payload)
            except Exception:
                message = frame.get("message")
        name = type(message).__name__
        if (
            not self.settings.propagate_harmless_quarantine_events
            and association.state.quarantined_but_harmless(origin.uid)
        ):
            _log.info(
                "Message [%s] from [%s#%s] was dropped. "
                "The system is quarantined but the UID is known to be harmless.",
                name,
                origin.address,
                origin.uid,
            )
            return True
        _log.debug(
            "Dropping message [%s] from [%s#%s] because the system is quarantined",
            name,
            origin.address,
            origin.uid,
        )
        # avoid starting outbound stream for heartbeats
        if not isinstance(message, Quarantined | HeartbeatMessage):
            self.send_control(origin.address, Quarantined(self.address, origin))
        return True

    def _drop_unknown(self, frame: Json, claimed: UniqueAddress | None) -> None:
        uid = claimed.uid if claimed is not None else "unknown"
        message = frame.get("message") if isinstance(frame, dict) else frame
        to = frame.get("to") if isinstance(frame, dict) else None
        self.system.dropped(
            message,
            f"Unknown system with UID [{uid}]. This system with UID [{self.address.uid}] was "
            "probably restarted. Messages will be accepted when new handshake has been completed.",
            self._recipient_of(to),
        )

    async def disconnect(self, host: str, port: int, abort: bool = False) -> None:
        """Closes the connections of every association at (host, port) and every connection
        accepted from it, by abort or gracefully. It returns once the connections it closed are
        gone; a new connection the peer opens afterwards is allowed. The associations keep their
        state, and the next send opens a new connection."""
        key = (host, port)
        associations = [a for k, a in self._associations.items() if (k.host, k.port) == key]
        writers = list(self._inbound.get(key, ()))
        for writer in writers:
            if abort:
                writer.transport.abort()
            writer.close()
        await asyncio.gather(*(a.close_connection(abort) for a in associations))
        try:
            async with asyncio.timeout(self.settings.shutdown_flush_timeout):
                await self._await_gone(key, writers)
        except TimeoutError:
            for writer in writers:  # a slow reader never takes the unflushed bytes
                if writer in self._inbound.get(key, ()):
                    writer.transport.abort()
            await self._await_gone(key, writers)

    async def _await_gone(self, key: tuple[str, int], writers: list[asyncio.StreamWriter]) -> None:
        while any(w in self._inbound.get(key, ()) for w in writers):
            await asyncio.sleep(0.001)

    def _handle_control(self, control: object) -> None:
        from .control import ActorSystemTerminating, ActorSystemTerminatingAck, Quarantined
        from .quarantined_event import ThisActorSystemQuarantinedEvent
        from .system_message_delivery import Ack, Nack

        match control:
            case Quarantined(from_, to) if to == self.address:
                _log.warning("Other node [%s#%s] quarantined this node.", from_.address, from_.uid)
                # Don't quarantine the other system here, since that will result cluster member
                # removal and can result in forming two separate clusters. The downing strategy
                # acts on ThisActorSystemQuarantinedEvent instead.
                self.system.event_stream.tell(
                    EventStream.Publish(ThisActorSystemQuarantinedEvent(self.address, from_))
                )
            case Quarantined():
                pass  # not interesting
            case ActorSystemTerminating(from_):
                self._termination_hint(from_)
            case ActorSystemTerminatingAck(from_):
                _log.debug("ActorSystemTerminatingAck from [%s]", from_)
                self._flush_remaining.discard(from_)
                if self._flushing and not self._flush_remaining:
                    _log.debug("Flushing completed")
                    self._flushed.set()
            case Ack(seq_no, from_):
                association = self._associations.get(from_.address)
                if association is not None:
                    association.system_delivery.ack(seq_no)
            case Nack(seq_no, from_):
                association = self._associations.get(from_.address)
                if association is not None:
                    association.system_delivery.nack(seq_no)
            case _:
                _log.debug("unknown control message %r", control)

    def _handle(self, frame: Json) -> None:
        if not isinstance(frame, dict):
            _log.debug("malformed frame %r", frame)
            return
        match frame.get("kind"):
            case "msg":
                self._deliver(frame)
            case "sys":
                # SystemMessageAcker: acked before the message is decoded, as Pekko's
                seq, reply = frame.get("seq"), frame.get("ack_reply_to")
                try:
                    ack_reply_to = Serialization.decode(reply, self.resolve_payload)
                except Exception as e:
                    ack_reply_to = e
                if (
                    not isinstance(seq, int)
                    or not isinstance(ack_reply_to, UniqueAddress)
                    or ack_reply_to.address == self.address.address
                ):
                    _log.debug("malformed system message frame %r", frame)
                elif self._acker.receive(seq, ack_reply_to, str(ack_reply_to.address)):
                    self._deliver(frame)
            case other:
                _log.debug("unknown frame kind %r", other)

    def _deliver(self, frame: dict[str, Json]) -> None:
        from ..cell import send_system_message
        from .sysmsg import SystemMessage

        to, wire = frame.get("to"), frame.get("message")
        message: object = wire  # the dead letter's message, if decoding fails
        try:
            message = Serialization.decode(wire, self.resolve_payload)
            if not isinstance(to, str):
                raise LookupError("frame has no recipient")
            if isinstance(message, SystemMessage):
                # to the recipient's cell; a stopped or unknown local path is an
                # EmptyLocalActorRef, which answers a Watch, as Pekko's
                recipient = self.resolve_payload(to)
                if isinstance(recipient, RemoteRef):
                    raise LookupError(f"{to} is not on this node")
                # the recipient by the name the sender used, path#uid or plain
                name = EmptyLocalActorRef[Any](self.system, *split_uid(to))
                send_system_message(recipient, message, name)
                return
            target = self.resolve(to)
            if isinstance(target, RemoteRef):
                raise LookupError(f"{to} is not on this node")
            target.tell(message)
        # one bad message must not take the connection and the frames behind it
        except Exception as e:
            _log.debug("dead letter: %r", e)
            self.system.dead_letter(message, self._recipient_of(to))

    def _recipient_of(self, to: Json) -> ActorRef[Any]:
        """The dead letter's recipient for a frame's ``to``: the ref it names, else the system."""
        if isinstance(to, str):
            with contextlib.suppress(ValueError):
                path, uid = split_uid(to)
                return RemoteRef(path, self, uid)
        return self.system

    # --- lifecycle ------------------------------------------------------------------------------

    def _track(self, task: asyncio.Task[Any] | None) -> None:
        if task is not None:
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    def _termination_hint(self, peer: UniqueAddress) -> None:
        """Pekko's terminationHintReplier: acks, and once shutdown_flush_timeout has passed
        quarantines the terminating peer as harmless."""
        from .control import ActorSystemTerminatingAck

        self.send_control(peer.address, ActorSystemTerminatingAck(self.address))

        def quarantine() -> None:
            self._termination_hints.discard(job)
            if not self._closed:
                self.quarantine(peer.address, peer.uid, "ActorSystem terminated", harmless=True)

        job = self.system.scheduler.schedule_once(self.settings.shutdown_flush_timeout, quarantine)
        self._termination_hints.add(job)

    async def _flush_on_shutdown(self) -> None:
        """Pekko's FlushOnShutdown: ActorSystemTerminating to every peer this node has an open,
        handshaken and unquarantined connection to, then their acks, for at most
        shutdown_flush_timeout. What was sent before it is through when they ack."""
        from .control import ActorSystemTerminating

        if not self._associations:
            return
        _log.debug(
            "Flushing associations [%s]",
            ", ".join(str(a) for a in self._associations),
        )
        for association in self._associations.values():
            peer = association.state.unique_remote_address
            if (
                association.connected
                and peer is not None
                and not association.state.is_quarantined()
            ):
                association.send_control(ActorSystemTerminating(self.address))
                self._flush_remaining.add(peer)
        if not self._flush_remaining:
            return
        timeout = self.settings.shutdown_flush_timeout
        try:
            async with asyncio.timeout(timeout):
                await self._flushed.wait()
        except TimeoutError:
            _log.debug(
                "Flush of remote transport timed out after [%s s]. Remaining [%s] associations.",
                timeout,
                len(self._flush_remaining),
            )

    async def close(self, flush: bool = True) -> None:
        """Close every connection, after Pekko's flush on shutdown unless `flush` is off, as
        multi_node_spec's crash, a process exit, does."""
        if flush and not self._flushing and not self._closed:
            self._flushing = True
            await self._flush_on_shutdown()
        self._closed = True
        for job in self._termination_hints:
            job.cancel()
        self._termination_hints.clear()
        if self._remove_quarantined is not None:
            self._remove_quarantined.cancel()
        for association in self._associations.values():
            association.cancel_timers()
            association.system_delivery.stop()
        if self._server is not None:
            self._server.close()
        for task in list(self._tasks):
            task.cancel()
        for task in list(self._tasks):
            with contextlib.suppress(asyncio.CancelledError):
                await task
        if self._server is not None:
            await self._server.wait_closed()
            self._server = None


def unique_address(host: str, port: int, name: str) -> UniqueAddress:
    return UniqueAddress(host, port, secrets.randbits(63), name)
