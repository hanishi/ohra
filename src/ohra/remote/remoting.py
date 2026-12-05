"""Remoting: actors on other ohra nodes, addressed by path, over TCP.

    async with ActorSystem(guardian, "a", address=("10.0.0.1", 2552)) as system:
        greeter = system.resolve("ohra://b@10.0.0.2:2552/user/greeter")
        greeter.tell(Greet("pekko", reply_to))        # Greet is @remotable

Modelled on Apache Pekko's Artery and narrowed: no membership, no remote watch, no quarantine. A
node has a UniqueAddress (host, port, and a uid per incarnation). Frames are length-prefixed JSON,
gzipped over 32 KiB.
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
import ssl
import struct
import weakref
import zlib
from collections import deque
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from ..ref import UNDEFINED_UID, ActorRef, FunctionRef, LocalRef
from .serialization import Json, Serialization, SerializationError, remotable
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
# how long closing a connection waits for its unsent bytes and the peer's close, as Pekko's
# shutdown-flush-timeout: a frozen or partitioned peer must not hold up termination
SHUTDOWN_FLUSH_TIMEOUT = 1.0
# how long closing a TLS connection waits for the peer's close_notify, as Pekko's
# shutdown-flush-timeout: a frozen or partitioned peer must not hold up termination
TLS_SHUTDOWN_TIMEOUT = 1.0
# how long a TLS handshake may take, as Pekko's tcp.connection-timeout: a peer that connects and
# says nothing must not hold a socket and a task
TLS_HANDSHAKE_TIMEOUT = 5.0

if TYPE_CHECKING:
    from ..cell import ActorCell
    from ..system import ActorSystem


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

    def tell(self, msg: T) -> None:
        self._remoting.send(self._path, msg, self._uid)

    async def offer(self, msg: T) -> None:
        await self._remoting.offer(self._path, msg, self._uid)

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


def _authority_of(path: str) -> tuple[str, int]:
    """(host, port) from ohra://name@host:port/...; LookupError if the path is not shaped like
    that."""
    parts = path.split("/", 3)
    if len(parts) < 4 or not path.startswith("ohra://") or "@" not in parts[2]:
        raise LookupError(f"{path} is not a remote path (ohra://name@host:port/...)")
    _, _, hostport = parts[2].rpartition("@")
    host, _, port = hostport.rpartition(":")
    if not host or not port.isdigit():
        raise LookupError(f"{path} has no host:port")
    return host, int(port)


class _Association:
    """The outbound connection to one peer address, opened on first use."""

    def __init__(self, remoting: Remoting, host: str, port: int) -> None:
        self.remoting = remoting
        self.host, self.port = host, port
        self.writer: asyncio.StreamWriter | None = None
        self.pending: deque[tuple[str, int, object, bytes]] = deque()
        self.connected = asyncio.Event()
        self.throttled: asyncio.Queue[bytes] = asyncio.Queue()
        self._pacer: asyncio.Task[None] | None = None
        self.task = asyncio.get_running_loop().create_task(self._run())

    def full(self) -> bool:
        writer = self.writer
        return (
            writer is not None and writer.transport.get_write_buffer_size() > OUTBOUND_BUFFER_BOUND
        )

    def send(self, path: str, uid: int, msg: object, frame: bytes) -> None:
        if self.remoting.throttler is not None:
            if self._pacer is None:
                self._pacer = asyncio.get_running_loop().create_task(self._pace())
                self.remoting._track(self._pacer)  # pyright: ignore[reportPrivateUsage]
            self.throttled.put_nowait(frame)
        elif self.writer is not None:
            self.writer.write(frame)
        elif len(self.pending) < QUEUE_BOUND:
            self.pending.append((path, uid, msg, frame))
        else:
            self.remoting.system.dead_letter(msg, RemoteRef(path, self.remoting, uid))

    async def _pace(self) -> None:
        """Writes the queued frames as the throttler admits them; a refused frame is lost
        silently, as Pekko's blackhole."""
        await self.connected.wait()
        while True:
            frame = await self.throttled.get()
            throttler = self.remoting.throttler
            if throttler is None or await throttler.admit(
                self.host, self.port, Direction.SEND, len(frame)
            ):
                if self.writer is not None:
                    self.writer.write(frame)

    async def drain(self) -> None:
        await self.connected.wait()
        if self.writer is not None:
            # the connection died under us: the frame is a lost tell, as any
            with contextlib.suppress(OSError):
                await self.writer.drain()

    async def _run(self) -> None:
        tls = self.remoting.tls
        writer: asyncio.StreamWriter | None = None
        # every way out, a cancelled connect included, releases the offers waiting on connected
        try:
            try:
                if tls is None:
                    reader, writer = await asyncio.open_connection(self.host, self.port)
                else:
                    reader, writer = await asyncio.open_connection(
                        self.host,
                        self.port,
                        ssl=tls.client_context(),
                        server_hostname=self.host,
                        ssl_handshake_timeout=TLS_HANDSHAKE_TIMEOUT,
                        ssl_shutdown_timeout=TLS_SHUTDOWN_TIMEOUT,
                    )
                    reason = tls.verify_session(writer.get_extra_info("peercert"))
                    if reason is not None:
                        raise ssl.SSLCertVerificationError(None, reason)
            except OSError as e:
                if isinstance(e, ssl.SSLError):
                    _log.warning("TLS connection to %s:%s failed: %s", self.host, self.port, e)
                else:
                    # every tick to a dead peer: keep it quiet
                    _log.debug("cannot connect to %s:%s: %s", self.host, self.port, e)
                return
            writer.write(self.remoting.hello())
            # only the bytes: keep no message alive
            frames = [frame for _path, _uid, _msg, frame in self.pending]
            self.pending.clear()
            for frame in frames:
                writer.write(frame)
            self.writer = writer
            self.connected.set()
            await self.remoting.read_loop(reader)
        finally:
            if self._pacer is not None:
                self._pacer.cancel()
            self.remoting.drop(self)
            self.connected.set()
            for path, uid, msg, _ in self.pending:
                self.remoting.system.dead_letter(msg, RemoteRef(path, self.remoting, uid))
            self.pending.clear()
            if writer is not None:
                await _close(writer)


def _reject(writer: asyncio.StreamWriter, reason: str) -> None:
    _log.warning("rejecting TLS connection from %s: %s", writer.get_extra_info("peername"), reason)


async def _close(writer: asyncio.StreamWriter) -> None:
    """Close, waiting at most SHUTDOWN_FLUSH_TIMEOUT for the unsent bytes to go out; past it the
    connection is dropped. A close waits for its buffer to empty, which a peer that stopped
    reading never lets happen."""
    writer.close()
    try:
        async with asyncio.timeout(SHUTDOWN_FLUSH_TIMEOUT):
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
    ) -> None:
        self.system = system
        self.address = address
        self.tls = tls
        """Set when connections run over TLS, both ways."""
        self.throttler: Throttler | None = None
        """The test transport: set by the multi-node testkit's `test_transport(on=True)`."""
        self.temp = TempRefs(address.root)
        self._associations: dict[tuple[str, int], _Association] = {}
        self._inbound: dict[tuple[str, int], set[asyncio.StreamWriter]] = {}
        self._peers: dict[tuple[str, int], int] = {}  # last uid seen per peer address
        self._server: asyncio.Server | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        self._closed = False
        self.listening = asyncio.Event()
        """Set once listen() has run, however it went: the cluster waits for it before joining."""

    def ref_path(self, ref: ActorRef[Any]) -> str:
        """The path another node can send to: a local or remote ref's own path, else a temp path
        here."""
        if (
            isinstance(ref, LocalRef | RemoteRef | EmptyLocalActorRef)
            or (isinstance(ref, FunctionRef) and ref.owner is not None)  # a message adapter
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
        _authority_of(path)  # validates host:port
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
        # before touching the network: an unsendable message opens nothing
        frame = self._frame(with_uid(path, uid), msg)
        if self._closed:
            self.system.dead_letter(msg, RemoteRef(path, self, uid))
            return
        association = self._association(path)
        if association.full():  # an offer waits for room instead
            self.system.dead_letter(msg, RemoteRef(path, self, uid))
            return
        association.send(path, uid, msg, frame)

    async def offer(self, path: str, msg: object, uid: int = UNDEFINED_UID) -> None:
        frame = self._frame(with_uid(path, uid), msg)
        if self._closed:
            self.system.dead_letter(msg, RemoteRef(path, self, uid))
            return
        association = self._association(path)
        association.send(path, uid, msg, frame)
        await association.drain()

    def _frame(self, path: str, msg: object) -> bytes:
        body = json.dumps(
            {
                "kind": "msg",
                "to": path,
                "from": None,
                "message": Serialization.encode(msg, self.ref_path),
            },
            separators=(",", ":"),
        ).encode()
        # before compression: the receiver bounds the inflated body by the same limit
        if len(body) > MAX_FRAME:
            raise SerializationError(
                f"message of {len(body)} bytes exceeds the {MAX_FRAME} byte frame limit"
            )
        return _framed(body)

    def _association(self, path: str) -> _Association:
        key = _authority_of(path)
        association = self._associations.get(key)
        if association is None:
            association = self._associations[key] = _Association(self, *key)
            self._track(association.task)
        return association

    def drop(self, association: _Association) -> None:
        if self._associations.get((association.host, association.port)) is association:
            del self._associations[(association.host, association.port)]

    def hello(self) -> bytes:
        a = self.address
        return pack(
            {
                "kind": "hello",
                "address": {"host": a.host, "port": a.port, "uid": a.uid, "name": a.name},
            }
        )

    # --- inbound --------------------------------------------------------------------------------

    async def listen(self) -> None:
        try:
            if self.tls is not None:
                self.tls.server_context()  # bad files fail startup, not the first connection
            if self._server is None:
                self._server = await asyncio.start_server(
                    self._accept, self.address.host, self.address.port
                )
        finally:
            self.listening.set()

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
            writer.write(self.hello())
            await self.read_loop(reader, writer)
        finally:
            await _close(writer)

    async def read_loop(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter | None = None
    ) -> None:
        peer: tuple[str, int] | None = None
        try:
            while (frame := await read_frame(reader)) is not None:
                if isinstance(frame, dict) and frame.get("kind") == "hello":
                    address = frame.get("address")
                    if isinstance(address, dict):
                        host, port = address.get("host"), address.get("port")
                        if isinstance(host, str) and isinstance(port, int):
                            peer = (host, port)
                            if writer is not None:
                                self._inbound.setdefault(peer, set()).add(writer)
                elif (
                    self.throttler is not None
                    and peer is not None
                    # ponytail: re-packs the frame for its size; the test transport only
                    and not await self.throttler.admit(*peer, Direction.RECEIVE, len(pack(frame)))
                ):
                    continue
                self._handle(frame)
        # json.loads raises RecursionError, not ValueError, on a frame nested too deep
        except (ValueError, RecursionError, OSError) as e:
            _log.warning("closing connection: %s", e)
        finally:
            if peer is not None and writer is not None:
                writers = self._inbound.get(peer)
                if writers is not None:
                    writers.discard(writer)
                    if not writers:
                        del self._inbound[peer]

    async def disconnect(self, host: str, port: int, abort: bool = False) -> None:
        """Closes the association to (host, port) and every connection accepted from it, by
        abort or gracefully. It returns once the connections it closed are gone; a new connection
        the peer opens afterwards is allowed. The next send to the peer opens a new association."""
        key = (host, port)
        association = self._associations.get(key)
        writers = list(self._inbound.get(key, ()))
        if association is not None and association.writer is None:
            association.task.cancel()  # still connecting
        for writer in [
            *writers,
            *([association.writer] if association and association.writer else []),
        ]:
            if abort:
                writer.transport.abort()
            writer.close()
        try:
            async with asyncio.timeout(SHUTDOWN_FLUSH_TIMEOUT):
                await self._await_gone(key, association, writers)
        except TimeoutError:
            for writer in writers:  # a slow reader never takes the unflushed bytes
                if writer in self._inbound.get(key, ()):
                    writer.transport.abort()
            if association is not None and association.writer is not None:
                association.writer.transport.abort()
            await self._await_gone(key, association, writers)

    async def _await_gone(
        self,
        key: tuple[str, int],
        association: _Association | None,
        writers: list[asyncio.StreamWriter],
    ) -> None:
        if association is not None:
            await asyncio.wait([association.task])  # not await: that would eat our cancellation
        while any(w in self._inbound.get(key, ()) for w in writers):
            await asyncio.sleep(0.001)

    def _handle(self, frame: Json) -> None:
        if not isinstance(frame, dict):
            _log.debug("malformed frame %r", frame)
            return
        match frame.get("kind"):
            case "hello":
                self._hello(frame.get("address"))
            case "msg":
                to, wire = frame.get("to"), frame.get("message")
                message: object = wire  # the dead letter's message, if decoding fails
                try:
                    message = Serialization.decode(wire, self.resolve_payload)
                    if not isinstance(to, str):
                        raise LookupError("frame has no recipient")
                    target = self.resolve(to)
                    if isinstance(target, RemoteRef):
                        raise LookupError(f"{to} is not on this node")
                    target.tell(message)
                # one bad message must not take the connection and the frames behind it
                except Exception as e:
                    _log.debug("dead letter: %r", e)
                    self.system.dead_letter(message, self._recipient_of(to))
            case other:
                _log.debug("unknown frame kind %r", other)

    def _recipient_of(self, to: Json) -> ActorRef[Any]:
        """The dead letter's recipient for a frame's ``to``: the ref it names, else the system."""
        if isinstance(to, str):
            with contextlib.suppress(ValueError):
                path, uid = split_uid(to)
                return RemoteRef(path, self, uid)
        return self.system

    def _hello(self, address: Json) -> None:
        if not isinstance(address, dict):
            return
        host, port, uid = address.get("host"), address.get("port"), address.get("uid")
        if not (isinstance(host, str) and isinstance(port, int) and isinstance(uid, int)):
            return
        previous = self._peers.get((host, port))
        if previous is not None and previous != uid:
            _log.info("peer %s:%s restarted (uid %s -> %s)", host, port, previous, uid)
        self._peers[(host, port)] = uid

    # --- lifecycle ------------------------------------------------------------------------------

    def _track(self, task: asyncio.Task[Any] | None) -> None:
        if task is not None:
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def close(self) -> None:
        self._closed = True
        if self._server is not None:
            self._server.close()
        for association in list(self._associations.values()):
            if association.writer is not None:
                association.writer.close()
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
