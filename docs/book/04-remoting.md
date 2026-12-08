# 4. Remoting

## The problem

The shop has outgrown one machine: the web server runs on one and the carts on another. In plain Python, talking to the other machine means choosing a protocol, writing a client and a server, turning objects into bytes and back, and deciding what happens when the network fails halfway. And code that talks to a remote cart ends up looking nothing like code that talks to a local one.

## The idea

A ref is an address, and an address can name a machine. Give a system a network address and the paths of its actors gain a host and a port: `ohra://shop@127.0.0.1:2552/user`. Another system turns that path into a ref, and `tell` and `ask` on it work as before. The message is packed into JSON, sent over a TCP connection that opens on first use, and unpacked on the other side, where the actor handles it like any other message. The one thing you add is a mark on each message type that may travel, `@remotable`, so that ohra knows how to pack it.

```mermaid
sequenceDiagram
  participant Web as web, port 2553
  participant Shop as shop, port 2552
  Web->>Shop: AddItem as JSON, reply_to as a path
  Note over Shop: the cart handles it like any message
  Shop-->>Web: the reply, on the shop's own connection
```

## A first example

Chapter 1's cart, reached from another system. The two systems run in one process so that one command starts both. On two machines each would run one of them, with real host names in place of `127.0.0.1`, and nothing else would change.

```python
import asyncio

from cart import AddItem, CartCmd, GetCart, cart
from ohra import ActorRef, ActorSystem, Behaviors, ask, remotable

remotable(AddItem)  # these two may now cross the network
remotable(GetCart)


async def main() -> None:
    shop = ActorSystem(cart({}), "shop", address=("127.0.0.1", 2552))
    web = ActorSystem(Behaviors.ignore, "web", address=("127.0.0.1", 2553))
    async with shop, web:
        the_cart: ActorRef[CartCmd] = web.resolve("ohra://shop@127.0.0.1:2552/user")
        print(type(the_cart).__name__)
        print(await ask(the_cart, lambda r: AddItem("book", 1, r), timeout=3))
        print(await ask(the_cart, GetCart, timeout=3))


if __name__ == "__main__":
    asyncio.run(main())
```

It prints:

```
RemoteRef
{'book': 1}
{'book': 1}
```

- **`remotable(AddItem)`** registers chapter 1's messages for the network. It is the `@remotable` decorator called as a function, because these classes are already defined in `cart.py`; a new message type carries `@remotable` on its definition, as in [chapter 6](06-singleton.md).
- **`address=`** puts a system on the network. It is both where the system listens and the address others use to reach it.
- **`web.resolve(path)`** turns a path into a ref. This path names the system `shop` at `127.0.0.1:2552` and its guardian, `/user`, which is the cart. The path is on another node, so the ref is a `RemoteRef`.
- **`ask` works unchanged.** The temporary reply ref travels as a path, and the answer comes back on a connection from the shop to the web system, which is why `web` needs an address too.
- **The cart did not change.** It cannot tell whether a message came from its own process or from another machine.

Remoting only connects processes. Knowing which processes are there, and noticing when one dies, is the cluster's job, in the [next chapter](05-cluster.md).

> **Coming from Apache Pekko**
>
> - `ActorSystem(..., address=(host, port))` replaces `pekko.remote.artery.canonical.hostname` and `port`, and `system.resolve(path)` is `ActorRefResolver.resolveActorRef`.
> - `@remotable` on a frozen dataclass replaces serializer bindings: the encoding is JSON, and the manifest is the class name.
> - The transport is Artery narrowed to TCP with JSON frames, so ohra nodes talk only to ohra nodes. A message that cannot be serialized raises at `tell`, where Pekko logs and drops it.
> - Every connection opens with Artery's handshake, and a node judged dead is quarantined, as in Artery. Remote `watch` is Pekko's remote watcher, behind the same flag as in Pekko. [Appendix B](appendix-deviations.md) has the details.

## How it works

Give a system `address=(host, port)` and its actor paths become `ohra://name@host:port/user/...`. `system.resolve(path)` returns a `LocalRef` when the path is on this node and a `RemoteRef` otherwise. Code that tells a ref cannot see the difference, which is the whole point.

- **Identity.** A node is a `UniqueAddress`: host, port and a random uid minted per incarnation. A restarted node on the same port has a new uid, which is how the cluster tells a new process from the old one.
- **Messages.** A type crosses the wire once it carries `@remotable`, on a frozen dataclass. It is encoded as JSON with a `$type` manifest. A ref inside a message is encoded as its path and its actor's uid, `path#uid`, and resolved on arrival. A `dict` whose keys are not all strings, or that has a key reserved below, is encoded as `$map`, a list of key and value pairs. A list is a JSON list. A tuple, frozenset or set is a plain JSON list too where the annotation names its container and no other, such as `tuple[int, ...]`, `set[str]` or `frozenset[str] | None`, and arrives as the annotation's type. Everywhere else it is tagged `$tuple` or `$frozenset`, so it arrives as a tuple or frozenset and still hashes. That covers a field typed `Any`, a type parameter, an alias, a `NewType`, an abc such as `Sequence`, a union of several collections, and every dict key. A list under a union of a type parameter and a tuple, such as `A | tuple[int, ...]`, arrives as a tuple. The keys `$ref`, `$type`, `$entity`, `$region`, `$map`, `$tuple` and `$frozenset` are reserved for these. A field declared `= transient()`, from `ohra.remote.serialization`, stays on the sending node: it is not encoded, and it arrives as its default. A field declared `field(init=False)` is not encoded either: the arriving instance computes it again. A message adapter travels as its own path under its actor, `<actor>/$$<n>-adapter`, and an `ActorSource.actor_ref` ref as its own path under the stream supervisor. Any other function ref, such as an `ask` reply address, is registered under `/temp/` so the other side can answer it.
- **Connections.** The first send to a peer opens one outbound TCP connection. Its first frame is a handshake request, and up to 1000 frames wait until the peer answers with its uid. The association to a peer outlives its connections: it keeps the peer's uid and its incarnation, the count of uids it has seen there. Each frame is a length-prefixed JSON object, gzipped when it is over 32 KiB. The receiving side resolves the `to` path and tells the local actor. A path nobody owns becomes a dead letter on the receiver.
- **Failure.** `tell` never blocks and never raises for network reasons. A connection that cannot be opened, or a handshake that goes unanswered, is retried every `handshake_retry_interval` for up to `handshake_timeout` (20 s); after that the waiting messages are dead letters, and the next send starts again. A message that cannot be serialized raises at the sender, before anything touches the network.
- **A peer that stops reading.** A frozen process or a half-open connection leaves what is sent to it in the sender's buffer. Once more than 16 MiB are unsent, a `tell` to that peer is a dead letter, and `offer` waits for room instead. Closing a connection, on `terminate()` too, waits at most a second for the unsent bytes, Pekko's `shutdown-flush-timeout`, and then drops the connection, so a frozen peer cannot hold up shutdown.

Remoting alone has no membership. That belongs to the cluster, which builds it out of heartbeats over these same connections.

### Using it

Give a system an address and its actors are reachable from other ohra processes by path. `system.resolve(path)` returns a `RemoteRef`, an `ActorRef` whose `tell` serializes the message and sends it over a TCP connection opened on first use. `ask` works unchanged, because the reply ref crosses the wire as a path too. A message type is sendable once it is marked `@remotable`, which derives a JSON codec from the frozen dataclass; an `ActorRef` field becomes a path, and nested or union-typed fields work because the encoding is self-describing.

```python
from ohra import remotable


@remotable
@dataclass(frozen=True)
class Greeted:
    text: str


@remotable
@dataclass(frozen=True)
class Greet:
    name: str
    reply_to: ActorRef[Greeted]


async def client() -> None:
    async with ActorSystem(Behaviors.ignore, "client", address=("127.0.0.1", 2553)) as system:
        greeter: ActorRef[Greet] = system.resolve("ohra://greeter@127.0.0.1:2552/user")
        print(await ask(greeter, lambda r: Greet("pekko", r), timeout=3))
```

A `tell` to a node that is down never blocks or raises; once the handshake times out the message is a dead letter, as in Pekko. Sending an unregistered type, or a message nested too deep to encode, raises `SerializationError` at `tell`; a message over 16 MiB raises its subclass `OversizedPayloadError`, Pekko's `OversizedPayloadException`. A message for a path nobody owns, or one that fails to decode, is a dead letter on the receiving node and the connection stays up. A ref travels with its actor's uid, as `path#uid`, so a message sent to an actor that has since stopped is a dead letter even if a new actor now lives at the same path; a ref from `system.resolve` on a plain path reaches whichever actor lives there. Replies travel on the replying node's own connection back, so the asking side must be listening too (`async with` does that) and `address=` must be a host its peers can reach: it is both the bind and the advertised address, and `127.0.0.1` and `localhost` are different authorities. Message adapters are kept for the actor's lifetime, so create them in `setup` rather than per message. Remoting alone has no membership; that is the [next chapter](05-cluster.md), and remote `watch` is [below](#watching-remote-actors). Without TLS the listener accepts any peer, so run it on a private network or turn on TLS, below.

### Quarantine

Each connection opens with Artery's handshake. The sender's first frame is `HandshakeReq(from, to)`, and frames to the peer wait until it answers `HandshakeRsp` with its `UniqueAddress`. The answer travels on the peer's own connection back. A request whose `to` is not the receiver's address, a wrong system name included, is dropped with Pekko's warning, and the sender's messages become dead letters at `handshake_timeout`. While a sender keeps sending, it repeats the request every `inject_handshake_interval`, so a peer that restarted on the same port answers with its new uid and the association starts a new incarnation. The intervals are `RemoteSettings`, given as `ActorSystem(..., remote=RemoteSettings(...))`, in seconds with Pekko's defaults.

Quarantine is how a node stops hearing from another node's incarnation for good. `system.remoting.quarantine(address, uid, reason)` quarantines the association's current uid; a stale or unknown uid is ignored. From then on a `tell` through a ref that carries that uid is a dead letter, and every frame from that uid is dropped. The quarantining node publishes `QuarantinedEvent` on its event stream and tells the other node, which publishes `ThisActorSystemQuarantinedEvent`. The split-brain resolver downs a node that a member quarantined, Pekko's `DownSelfQuarantinedByRemote`. A ref from `system.resolve` on a plain path still goes through, as Pekko's actor selection does, so a node can reach the process that replaced a quarantined one. Its connection closes after `stop_quarantined_after_idle`, and the association is forgotten once unused for `remove_quarantined_association_after`.

A node that terminates tells its peers first and waits up to `shutdown_flush_timeout` for their acks, Pekko's flush on shutdown, so what it sent before is through. Each peer then quarantines it as harmless and publishes `GracefulShutdownQuarantinedEvent` instead; a harmless quarantine tells nobody.

```python
from ohra import EventStream, QuarantinedEvent
from ohra.ref import FunctionRef


async def watch_quarantines() -> None:
    async with ActorSystem(Behaviors.ignore, "watcher", address=("127.0.0.1", 2554)) as system:
        system.event_stream.tell(
            EventStream.Subscribe(QuarantinedEvent, FunctionRef("log", print))
        )
```

### System messages

System messages, such as those remote `watch` will send, get Artery's acked delivery. Each association numbers them, keeps each one until the receiver acks it, and resends the unacknowledged ones every `system_message_resend_interval`, so they arrive exactly once and in order. A dropped connection loses none of them: they are resent on the next one, and the peer is not quarantined. A peer that restarts gets a new incarnation, and the messages still unacknowledged by the old one are dead letters. Delivery gives up when nothing has been acked for `give_up_system_message_after` (six hours), or when more than `system_message_buffer_size` messages are unacknowledged. Either way the association is quarantined, because the peer may have missed a message it can never get again.

### Watching remote actors

`ctx.watch` works on a `RemoteRef` once the system runs Pekko's remote watcher. Every cluster node runs one, and [chapter 5](05-cluster.md) covers watching across a cluster. Without a cluster it runs only when you set `use_unsafe_remote_features_outside_cluster`, as in Pekko, because a node judged dead by remoting alone may come back: the flag says you accept that. Without it, a watch of a remote ref logs `Dropped remote Watch: disabled for [...]` and sends nothing, and the system logs once at startup that the cluster is recommended for remote watch.

The watch is a `Watch` system message to the watched node, delivered as above, and that node answers with a `DeathWatchNotification` when the actor stops, or at once if no such actor lives there, so the watcher gets `Terminated` either way. A node that crashes sends nothing, so the remote watcher at `/system/remote-watcher` also heartbeats every node that holds a watched actor, every `heartbeat_interval`, and feeds the answers to a phi accrual failure detector. A node it finds unreachable, checked every `unreachable_nodes_reaper_interval`, is quarantined, and the system publishes `AddressTerminated` for it: every actor watching an actor there gets `Terminated`. A node that never answers the first heartbeat is judged the same way, `expected_response_after` later. The settings are `RemoteSettings.watch_failure_detector`, a `WatchFailureDetectorSettings` with Pekko's defaults, in seconds.

Set the flag on the watched node too: its own remote watcher is what answers the heartbeats. A cluster node always runs one, but any other node without the flag never answers, so after `acceptable_heartbeat_pause` the watching node takes its actors for dead, as Pekko does. The `mourner` below watches the guardian of a `greeter` node at port 2552, which has to run with the same `RemoteSettings`.

```python
from typing import Any

from ohra import ActorContext, Behavior, Signal, Terminated
from ohra.remote import RemoteSettings


def mourner(path: str) -> Behavior[Any]:
    @Behaviors.setup
    def setup(ctx: ActorContext[Any]) -> Behavior[Any]:
        ctx.watch(ctx.system.resolve(path))

        def on_signal(ctx: ActorContext[Any], sig: Signal) -> Behavior[Any]:
            if isinstance(sig, Terminated):
                print(f"{sig.ref} is gone")
            return Behaviors.same

        return Behaviors.receive_message(lambda _: Behaviors.same).receive_signal(on_signal)

    return setup


async def watch_remotely() -> None:
    remote = RemoteSettings(use_unsafe_remote_features_outside_cluster=True)
    greeter = "ohra://greeter@127.0.0.1:2552/user"
    async with ActorSystem(
        mourner(greeter), "mourner", address=("127.0.0.1", 2555), remote=remote
    ):
        await asyncio.sleep(60)
```

### TLS

Plain remoting trusts the network: any host that reaches the port can send any `@remotable` message to any actor, join a cluster, or send gossip in a member's name. `ssl=RotatingKeysSSLEngineProvider()` closes that. It is Apache Pekko's `RotatingKeysSSLEngineProvider`: both sides of every connection present a certificate, both certificates must chain to the cluster's CA, and the peer's certificate must share a subject name (its common name or a DNS alternative name) with this node's own. The connection runs TLS 1.3.

```python
from ohra import ActorSystem, Behaviors, RotatingKeysSSLEngineProvider


async def node() -> None:
    tls = RotatingKeysSSLEngineProvider()  # /var/run/secrets/ohra-tls/rotating-keys-engine
    async with ActorSystem(Behaviors.ignore, "a", address=("10.0.0.1", 2552), ssl=tls):
        ...
```

The provider reads three PEM files under `secret_mount_point`: `tls.key`, `tls.crt` and `ca.crt`, the names a Kubernetes TLS secret mounts (`key_file`, `cert_file` and `ca_cert_file` override them one by one). Give every node a certificate from one CA carrying one shared name, such as the service's DNS name. The files are read again for new connections once `ssl_context_cache_ttl` (five minutes) has passed, so rotated certificates take effect without a restart; open connections keep the context they started with. A key, certificate or CA that does not load fails `async with ActorSystem(...)` at startup.

A peer that fails the handshake or the name check is closed before it receives anything, and the node logs a warning naming it. When the sender is the one that refuses, or the handshake fails, the sender's connection fails like any other: its messages become dead letters, with a warning. When only the receiver refuses, as can happen while a new CA reaches the nodes one by one, TLS 1.3 lets the sender finish its side of the handshake first, so what it sent is lost without a dead letter, and the receiver's warning is the one to watch. TLS covers remoting and so the cluster, sharding and singletons on top of it; the management endpoint of [chapter 8](08-management-and-kubernetes.md) stays plain HTTP.

---

[← Persistence](03-persistence.md) · [Contents](README.md) · [Cluster membership →](05-cluster.md)
