"""Serialization for messages that cross a node boundary.

A message type is sendable once registered, with ``@remotable`` on a frozen dataclass or
``Serialization.register(cls)``, as Pekko's serialization bindings. Encoding is self-describing
JSON: a dataclass is ``{"$type": manifest, ...fields}``, an ``ActorRef`` is ``{"$ref": path}``,
scalars pass through, lists become lists, string-keyed dicts become objects. A dict with any
other key becomes ``{"$map": [[key, value], ...]}``.

A tuple, frozenset or set becomes a plain list where its static hint names its container and
no other: a field annotated ``tuple[...]``, ``frozenset[...]`` or ``set[...]`` (or a union
with exactly one collection in it), or an element or value of a container hinted so. Decoding
rebuilds it from the hint. Everywhere else the value says it itself, as ``{"$tuple": [...]}``
or ``{"$frozenset": [...]}``: under a TypeVar, ``Any``, ``object``, an alias, a NewType or an
abc such as ``Sequence``, in a union of several collections, at the top level, and in a dict
key. So ``LWWRegister[A]`` with a tuple value round-trips equal and hashable. A field declared
with ``transient()`` is not encoded and decodes to its default, as Pekko's ``delta``, and a
field outside ``__init__`` (``field(init=False)``) is not encoded and is computed again by the
decoded instance. Decoding needs no other type hints, so union-typed fields and nested
messages work.
"""

from __future__ import annotations

import dataclasses
import json
import types
import typing
from collections.abc import Callable, Iterable
from typing import Any, cast

from ..ref import ActorRef

type Json = None | bool | int | float | str | list["Json"] | dict[str, "Json"]


class SerializationError(Exception):
    """A value cannot cross the wire: unregistered type, unsupported value, or unknown manifest."""


class OversizedPayloadError(SerializationError):
    """Pekko's ``OversizedPayloadException``: a message of ``size`` bytes, over the ``limit`` of
    one frame."""

    def __init__(self, size: int, limit: int) -> None:
        super().__init__(f"message of {size} bytes exceeds the {limit} byte frame limit")
        self.size = size
        self.limit = limit


_registry: dict[str, type] = {}
_manifests: dict[type, str] = {}
_RESERVED = frozenset(("$ref", "$type", "$entity", "$region", "$map", "$tuple", "$frozenset"))
_hints: dict[type, dict[str, Any]] = {}


def transient(default: Any = None) -> Any:
    """A dataclass field that never goes on the wire and decodes to ``default``, as Pekko's
    ``delta``. It is left out of equality and repr too."""
    return dataclasses.field(
        default=default, compare=False, repr=False, metadata={"ohra.transient": True}
    )


def remotable[C](cls: C) -> C:
    """Register a frozen dataclass under its class name."""
    Serialization.register(cast(type[Any], cls))
    return cls


class Serialization:
    @staticmethod
    def register(klass: type[Any], name: str | None = None) -> None:
        if not dataclasses.is_dataclass(klass):
            raise SerializationError(f"{klass.__qualname__} is not a dataclass")
        manifest = name or klass.__name__
        existing = _registry.get(manifest)
        if existing is not None and existing is not klass:
            raise SerializationError(
                f"manifest {manifest!r} is already taken by {existing.__qualname__}"
            )
        _registry[manifest] = klass
        _manifests[klass] = manifest

    @staticmethod
    def encode(
        value: object, ref_path: Callable[[ActorRef[Any]], str], canonical: bool = False
    ) -> Json:
        """``ref_path`` turns a ref into the path another node can send to. ``canonical`` sorts
        every set's elements and every ``$map``'s entries by their canonical JSON, at any depth,
        so equal values encode equal whatever order built them: the Replicator's digests."""
        return _encode(value, ref_path, None, canonical)

    @staticmethod
    def decode(data: Json, resolve: Callable[[str], ActorRef[Any]]) -> object:
        """``resolve`` turns a path back into a ref: a local one, or a RemoteRef."""
        if isinstance(data, list):
            return [Serialization.decode(v, resolve) for v in data]
        if not isinstance(data, dict):
            return data
        if len(data) == 1:
            pairs, items = data.get("$map"), data.get("$tuple")
            if isinstance(pairs, list):
                return {
                    _hashable(Serialization.decode(k, resolve)): Serialization.decode(v, resolve)
                    for k, v in cast(list[list[Json]], pairs)
                }
            if isinstance(items, list):
                return tuple(Serialization.decode(v, resolve) for v in items)
            items = data.get("$frozenset")
            if isinstance(items, list):
                return frozenset(_hashable(Serialization.decode(v, resolve)) for v in items)
        ref = data.get("$ref")
        if isinstance(ref, str):
            return resolve(ref)
        entity_id, region = data.get("$entity"), data.get("$region")
        if isinstance(entity_id, str) and isinstance(region, str):
            from ..cluster.sharding.shard import EntityRef

            return cast(object, EntityRef[Any](resolve(region), entity_id))
        manifest = data.get("$type")
        if manifest is None:
            return {k: Serialization.decode(v, resolve) for k, v in data.items()}
        if not isinstance(manifest, str) or manifest not in _registry:
            raise SerializationError(f"unknown manifest {manifest!r}")
        klass = _registry[manifest]
        hints = _class_hints(klass)
        computed = {f.name for f in dataclasses.fields(klass) if not f.init}
        kwargs: dict[str, object] = {}
        for k, v in data.items():
            if k == "$type" or k in computed:  # an older node sent what the instance computes
                continue
            kwargs[k] = _rebuild(Serialization.decode(v, resolve), hints.get(k))
        return klass(**kwargs)


def canonical_json(value: Json) -> str:
    """The JSON text of an encoded value with object keys sorted, as canonical mode sorts by."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _encode(
    value: object, ref_path: Callable[[ActorRef[Any]], str], hint: Any, canonical: bool
) -> Json:
    """``hint`` is the static type of the position ``value`` sits in: a field's annotation, or
    the element or value type of a hinted container. ``None`` is a position with no hint."""
    if value is None or isinstance(value, bool | int | float | str):
        return value
    if isinstance(value, ActorRef):
        # an EntityRef is a region plus an id; the other node rebuilds it
        from ..cluster.sharding.shard import EntityRef

        if isinstance(value, EntityRef):
            entity = cast(EntityRef[Any], value)
            return {"$entity": entity.entity_id, "$region": ref_path(entity.region)}
        return {"$ref": ref_path(cast(ActorRef[Any], value))}
    if isinstance(value, list | tuple | frozenset | set):
        elements = list(cast(Iterable[object], value))
        kind = _collection_kind(hint)
        # the hint names this container and no other: the decoder rebuilds it from the hint
        pinned = kind is not None and isinstance(value, _pinned_by(kind))
        hints = _element_hints(kind, len(elements)) if pinned else [None] * len(elements)
        encoded_list: list[Json] = [
            _encode(v, ref_path, h, canonical) for v, h in zip(elements, hints, strict=True)
        ]
        if canonical and isinstance(value, frozenset | set):
            encoded_list.sort(key=canonical_json)
        if isinstance(value, list) or pinned:
            return encoded_list
        # JSON has no tuples or sets: where no hint says so, the value says it
        return {"$tuple" if isinstance(value, tuple) else "$frozenset": encoded_list}
    if isinstance(value, dict):
        items = list(cast(dict[object, object], value).items())
        vh = _value_hint(hint)
        # a reserved key as a JSON object would decode as a ref, a dataclass or a tag: use $map
        if all(isinstance(k, str) and k not in _RESERVED for k, _ in items):
            return {cast(str, k): _encode(v, ref_path, vh, canonical) for k, v in items}
        pairs: list[Json] = [
            # a key says what it is: decoding makes it hashable before any hint is read
            [_encode(k, ref_path, None, canonical), _encode(v, ref_path, vh, canonical)]
            for k, v in items
        ]
        if canonical:
            pairs.sort(key=lambda kv: canonical_json(cast(list[Json], kv)[0]))
        return {"$map": pairs}
    manifest = _manifests.get(type(value))
    if manifest is None or not dataclasses.is_dataclass(value):
        raise SerializationError(
            f"{type(value).__qualname__} is not registered; decorate it with @remotable"
        )
    hints = _class_hints(type(value))
    encoded: dict[str, Json] = {"$type": manifest}
    for f in dataclasses.fields(value):
        # as Pekko's delta: never on the wire; and the decoded instance computes a non-init field
        if f.metadata.get("ohra.transient") or not f.init:
            continue
        encoded[f.name] = _encode(getattr(value, f.name), ref_path, hints.get(f.name), canonical)
    return encoded


def _is_union(hint: Any) -> bool:
    return typing.get_origin(hint) in (types.UnionType, typing.Union)


def _origin(hint: Any) -> Any:
    return typing.get_origin(hint) or hint


def _is_collection(hint: Any) -> bool:
    return _origin(hint) in (list, tuple, frozenset, set)


def _collection_kind(hint: Any) -> Any:
    """The one collection a hint names: the hint itself, or a union's only collection member.
    ``None`` where it names none (a TypeVar, an alias, an abc) or several."""
    if _is_union(hint):
        members = [a for a in typing.get_args(hint) if _is_collection(a)]
        return members[0] if len(members) == 1 else None
    return hint if _is_collection(hint) else None


def _element_hints(kind: Any, n: int) -> list[Any]:
    """The hints of the elements of a collection hinted ``kind``; ``None`` where it gives none."""
    args = typing.get_args(kind)
    if _origin(kind) is tuple and args and not (len(args) == 2 and args[1] is Ellipsis):
        return list(args) if len(args) == n else [None] * n
    return [args[0] if args else None] * n


def _pinned_by(kind: Any) -> type | tuple[type, ...]:
    """The values a collection hint sends as a plain list: a set where a frozenset is declared
    too, so equal values encode equal (the Replicator's digests); the decoder builds the hint's."""
    origin = _origin(kind)
    return (frozenset, set) if origin in (frozenset, set) else origin


def _open(hint: Any) -> bool:
    return hint is Any or hint is object or isinstance(hint, typing.TypeVar)


def _dict_kind(hint: Any) -> Any:
    """The one dict a hint names: the hint itself, or a union's only dict member when no other
    member could be a dict too (a TypeVar, ``Any``, ``object``)."""
    if _is_union(hint):
        args = typing.get_args(hint)
        members = [a for a in args if _is_dict(a)]
        return members[0] if len(members) == 1 and not any(_open(a) for a in args) else None
    return hint if _is_dict(hint) else None


def _value_hint(hint: Any) -> Any:
    """The hint of a dict's values, from the dict the hint names."""
    args = typing.get_args(_dict_kind(hint))
    return args[1] if len(args) == 2 else None


def _is_dict(hint: Any) -> bool:
    return hint is dict or typing.get_origin(hint) is dict


def _class_hints(klass: type[Any]) -> dict[str, Any]:
    # resolved on first use, not by the decorator: a self-referential annotation
    # (``delta: GSet[A]``) names the class, which does not exist yet when the decorator runs
    if klass not in _hints:
        _hints[klass] = _hints_of(klass)
    return _hints[klass]


def _hints_of(klass: type[Any]) -> dict[str, Any]:
    try:
        try:
            return typing.get_type_hints(klass)
        except NameError:
            # Python 3.12.2 does not resolve a PEP 695 class's own type parameters (``class X[A]``)
            # in string annotations; later 3.12 and 3.13 do. Passing any localns would stop
            # get_type_hints from looking in the class's own namespace (nested classes), so
            # this is only the retry.
            params = {
                p.__name__: p for c in klass.__mro__ for p in getattr(c, "__type_params__", ())
            }
            return typing.get_type_hints(klass, localns=params)
    # a locally defined class whose annotations cannot be evaluated: every tuple and set in it
    # goes tagged
    except Exception:
        return {}


def _hashable(x: object) -> object:
    """JSON has no tuples: a decoded key or set element is hashable only with lists as tuples."""
    if isinstance(x, list):
        return tuple(_hashable(v) for v in cast(list[object], x))
    return x


def _is_tuple(hint: Any) -> bool:
    return hint is tuple or typing.get_origin(hint) is tuple


def _is_frozenset(hint: Any) -> bool:
    return hint is frozenset or typing.get_origin(hint) is frozenset


def _rebuild(value: object, hint: Any) -> object:
    """JSON has no tuples or sets: rebuild them where the field annotation names them, inside
    unions, lists and dict values too, so a decoded message equals and hashes like the original."""
    if hint is None:
        return value
    origin, args = typing.get_origin(hint), typing.get_args(hint)
    if origin in (types.UnionType, typing.Union):
        member: Any = None
        if isinstance(value, list):
            # with several collections in the union, tuples and sets came tagged: a list is a list,
            # and with no list member it came untagged from an older node, as the first collection
            member = (
                _collection_kind(hint)
                or next((a for a in args if _origin(a) is list), None)
                or next((a for a in args if _is_collection(a)), None)
            )
        elif isinstance(value, dict):
            member = _dict_kind(hint)
        value = cast(object, value)  # isinstance narrowed it to list[Unknown]
        return value if member is None else _rebuild(value, member)
    if isinstance(value, list):
        items: list[object] = cast(list[object], value)
        if _is_frozenset(hint):
            return frozenset(_hashable(_rebuild(v, args[0]) if args else v) for v in items)
        if _origin(hint) is set:
            return {_hashable(_rebuild(v, args[0]) if args else v) for v in items}
        if _is_tuple(hint):
            if args and args[-1] is Ellipsis:
                return tuple(_rebuild(v, args[0]) for v in items)
            if args and len(args) == len(items):
                return tuple(_rebuild(v, a) for v, a in zip(items, args, strict=True))
            return tuple(items)
        if origin is list and args:
            rebuilt: list[object] = [_rebuild(v, args[0]) for v in items]
            return rebuilt
        return items
    if isinstance(value, dict) and origin is dict and len(args) == 2:
        mapping: dict[object, object] = {
            k: _rebuild(v, args[1]) for k, v in cast(dict[object, object], value).items()
        }
        return mapping
    return cast(object, value)
