"""Serialization: registered dataclasses to self-describing JSON, refs as paths."""

from __future__ import annotations

import json
from collections import deque
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, NewType, Optional, cast

import pytest

from ohra import ActorRef
from ohra.ref import FunctionRef
from ohra.remote.serialization import Serialization, SerializationError, remotable, transient


def path(r: Any) -> str:
    return r.path


def _never(*_a: Any) -> Any:
    raise AssertionError("resolver called")


def rt(v: object) -> object:
    return Serialization.decode(json.loads(json.dumps(Serialization.encode(v, path))), _never)


@remotable
@dataclass(frozen=True)
class Cached:
    n: int
    memo: int | None = transient()


@remotable
@dataclass(frozen=True)
class Annotated:
    n: int
    note: str = field(default="", compare=False)


@remotable
@dataclass(frozen=True)
class A:
    n: int


@remotable
@dataclass(frozen=True)
class B:
    s: str


@remotable
@dataclass(frozen=True)
class Outer:
    inner: A | B
    items: tuple[int, ...]
    tags: dict[str, str]
    maybe: A | None = None
    many: list[A | B] = ()  # type: ignore[assignment]  # a list default is fine in a frozen dataclass test fixture


@remotable
@dataclass(frozen=True)
class WithRef:
    reply_to: ActorRef[str]
    label: str


@dataclass(frozen=True)
class Unregistered:
    x: int


def test_round_trip_nested_dataclasses_with_union_fields():
    value = Outer(inner=B("x"), items=(1, 2), tags={"k": "v"}, maybe=A(3), many=[A(1), B("y")])
    data = Serialization.encode(value, lambda _r: "unused")
    assert data == {
        "$type": "Outer",
        "inner": {"$type": "B", "s": "x"},
        "items": [1, 2],
        "tags": {"k": "v"},
        "maybe": {"$type": "A", "n": 3},
        "many": [{"$type": "A", "n": 1}, {"$type": "B", "s": "y"}],
    }
    # tuple field comes back as a tuple
    assert Serialization.decode(data, lambda _p: _never()) == value


def _never() -> ActorRef[Any]:
    raise AssertionError("no refs in this message")


def test_refs_encode_as_paths_and_decode_through_resolve():
    ref: ActorRef[str] = FunctionRef("ohra://a/user/x", lambda _m: None)
    data = Serialization.encode(WithRef(ref, "hi"), lambda r: r.path)
    assert data == {"$type": "WithRef", "reply_to": {"$ref": "ohra://a/user/x"}, "label": "hi"}
    resolved: dict[str, ActorRef[Any]] = {"ohra://a/user/x": ref}
    back = Serialization.decode(data, lambda p: resolved[p])
    assert back == WithRef(ref, "hi")
    assert isinstance(back, WithRef) and back.reply_to is ref


def test_unregistered_dataclass_raises():
    with pytest.raises(SerializationError):
        Serialization.encode(Unregistered(1), lambda r: r.path)
    with pytest.raises(SerializationError):
        Serialization.decode({"$type": "Unregistered", "x": 1}, lambda _p: _never())


def test_a_dict_with_a_reserved_key_is_sent_as_a_map():
    # as a JSON object, decode would read it as a ref, a dataclass, an entity ref or a tag
    for key in ("$ref", "$type", "$entity", "$region", "$map", "$tuple", "$frozenset"):
        encoded = Serialization.encode({key: "x", "plain": "y"}, lambda r: r.path)
        assert encoded == {"$map": [[key, "x"], ["plain", "y"]]}
        assert Serialization.decode(encoded, lambda _p: _never()) == {key: "x", "plain": "y"}


def test_manifest_collision_raises_unless_same_class():
    Serialization.register(A)  # same class again: fine

    @dataclass(frozen=True)
    class Other:
        pass

    with pytest.raises(SerializationError):
        Serialization.register(Other, name="A")
    Serialization.register(Other, name="OtherName")  # an explicit name avoids the collision


def test_unsupported_value_raises():
    with pytest.raises(SerializationError):
        Serialization.encode(object(), lambda r: r.path)


@remotable
@dataclass(frozen=True)
class WithFrozenset:
    names: frozenset[str]
    pairs: frozenset[tuple[str, int]]


def test_frozensets_round_trip():
    original = WithFrozenset(frozenset({"a", "b"}), frozenset({("x", 1), ("y", 2)}))
    encoded = Serialization.encode(original, lambda r: r.path)
    assert Serialization.decode(encoded, lambda _p: None) == original  # pyright: ignore[reportArgumentType]


@remotable
@dataclass(frozen=True)
class MaybeTuple:
    xs: tuple[int, ...] | None
    nested: list[tuple[str, int]]


def test_tuples_inside_unions_and_lists_are_rebuilt():
    value = MaybeTuple(xs=(1, 2), nested=[("a", 1)])
    back = Serialization.decode(Serialization.encode(value, lambda r: r.path), lambda _p: _never())
    assert back == value
    assert (
        isinstance(back, MaybeTuple)
        and isinstance(back.xs, tuple)
        and isinstance(back.nested[0], tuple)
    )


def test_a_dict_with_non_string_keys_encodes_as_map_and_round_trips():
    value = {1: "a", ("cart", 42): "b", A(3): "c"}
    # a top-level dict has no hint, so its tuple key says it is one
    assert Serialization.encode(value, path) == {
        "$map": [[1, "a"], [{"$tuple": ["cart", 42]}, "b"], [{"$type": "A", "n": 3}, "c"]]
    }
    assert rt(value) == value


def test_a_dict_with_only_string_keys_encodes_as_before():
    assert Serialization.encode({"x": 1}, path) == {"x": 1}


def test_tuple_keys_and_frozenset_elements_decode_hashable():
    assert rt({("a", (1, 2)): {("b", 3): 4}}) == {("a", (1, 2)): {("b", 3): 4}}
    back = rt(WithFrozenset(frozenset(), frozenset({("x", 1)})))
    assert isinstance(back, WithFrozenset) and back.pairs == frozenset({("x", 1)})


def test_a_transient_field_is_not_encoded_and_decodes_to_its_default():
    assert Serialization.encode(Cached(1, 99), path) == {"$type": "Cached", "n": 1}
    back = rt(Cached(1, 99))
    assert back == Cached(1) and isinstance(back, Cached) and back.memo is None


def test_a_plain_compare_false_field_is_encoded_and_round_trips():
    assert Serialization.encode(Annotated(1, "hi"), path) == {
        "$type": "Annotated",
        "n": 1,
        "note": "hi",
    }
    back = rt(Annotated(1, "hi"))
    assert isinstance(back, Annotated) and back.note == "hi"


@remotable
@dataclass(frozen=True)
class Chain[A]:
    items: frozenset[A]
    next: Chain[A] | None = None


def test_a_generic_class_naming_itself_rebuilds_its_frozenset():
    # the annotation names the class, which does not exist when the decorator runs
    c = Chain(frozenset({(1, 2), (3, 4)}), Chain(frozenset({"x"})))
    assert rt(c) == c


@remotable
@dataclass(frozen=True)
class Order:
    class Side(Enum):
        BUY = 1

    side: Side | None
    legs: tuple[int, ...]


def test_an_annotation_naming_a_nested_class_still_rebuilds_tuples():
    o = Order(None, (1, 2))
    assert rt(o) == o


@remotable
@dataclass(frozen=True)
class Concrete:
    xs: tuple[int, ...]
    names: frozenset[str]
    pairs: list[tuple[str, int]]


def test_concretely_hinted_tuples_and_frozensets_encode_as_plain_lists():
    value = Concrete((1, 2), frozenset({"a"}), [("b", 3)])
    assert Serialization.encode(value, path) == {
        "$type": "Concrete",
        "xs": [1, 2],
        "names": ["a"],
        "pairs": [["b", 3]],
    }
    assert rt(value) == value


@remotable
@dataclass(frozen=True)
class Box[K, V]:
    loose: object
    mapping: dict[K, V]


def test_hint_less_tuples_and_frozensets_are_tagged_and_round_trip():
    value = Box(((1, 2), frozenset({3})), {frozenset({"k"}): (4, 5), (6, 7): {8}})
    assert Serialization.encode(value, path) == {
        "$type": "Box",
        "loose": {"$tuple": [{"$tuple": [1, 2]}, {"$frozenset": [3]}]},
        "mapping": {
            "$map": [
                [{"$frozenset": ["k"]}, {"$tuple": [4, 5]}],
                [{"$tuple": [6, 7]}, {"$frozenset": [8]}],
            ]
        },
    }
    back = rt(value)
    assert back == value and hash(next(iter(back.mapping))) == hash(frozenset({"k"}))  # pyright: ignore


def test_a_top_level_tuple_round_trips_as_a_tuple():
    assert Serialization.encode((1, "a"), path) == {"$tuple": [1, "a"]}
    assert rt((1, ("a", frozenset({2})))) == (1, ("a", frozenset({2})))


type Grid = list[tuple[int, int]]
Legs = NewType("Legs", tuple[tuple[str, int], ...])


@remotable
@dataclass(frozen=True)
class Opaque:
    grid: Grid
    grids: list[Grid]
    legs: Legs
    seq: Sequence[tuple[int, int]] | None
    it: Iterable[tuple[int, int]] | None
    dq: Optional[deque[tuple[int, int]]]  # a list sent where a deque is declared


def test_tuples_under_hints_that_hide_their_container_round_trip():
    # an alias, a NewType or an abc does not say which container: the value says it itself
    value = Opaque([(1, 2)], [[(3, 4)]], Legs((("a", 1),)), ((5, 6),), [(7, 8)], [(9, 10)])
    assert rt(value) == value


@remotable
@dataclass(frozen=True)
class MaybeMap:
    m: dict[str, tuple[int, int]] | None


def test_a_dict_inside_a_union_rebuilds_its_values():
    value = MaybeMap({"a": (1, 2)})
    assert rt(value) == value


@remotable
@dataclass(frozen=True)
class SetKeys:
    by_set: dict[frozenset[str], int]
    by_pair: dict[tuple[frozenset[str], int], str]


def test_frozenset_keys_round_trip_as_frozensets():
    value = SetKeys({frozenset({"a", "b"}): 1}, {(frozenset({"c"}), 2): "x"})
    assert rt(value) == value


@remotable
@dataclass(frozen=True)
class AnyCollection:
    xs: tuple[int, ...] | frozenset[int] | list[int]


@pytest.mark.parametrize("xs", [(1, 2), frozenset({1, 2}), [1, 2]])
def test_a_union_of_collections_keeps_each_kind(xs: Any):
    value = AnyCollection(xs)
    decoded = rt(value)
    assert decoded == value and type(cast(AnyCollection, decoded).xs) is type(xs)


@remotable
@dataclass(frozen=True)
class WithSet:
    s: set[int]


def test_a_set_field_round_trips_as_a_set():
    decoded = cast(WithSet, rt(WithSet({1, 2})))
    assert decoded.s == {1, 2} and type(decoded.s) is set


@remotable
@dataclass(frozen=True)
class Derived:
    n: int
    double: int = field(init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "double", self.n * 2)


def test_a_field_outside_init_is_recomputed_on_decode():
    assert rt(Derived(3)) == Derived(3)


@remotable
@dataclass(frozen=True)
class FrozenInts:
    s: frozenset[int]


def test_a_set_where_a_frozenset_is_declared_encodes_as_the_frozenset_would():
    as_set = FrozenInts(cast(frozenset[int], {2, 1}))
    as_frozen = FrozenInts(frozenset({1, 2}))
    assert Serialization.encode(as_set, path, canonical=True) == Serialization.encode(
        as_frozen, path, canonical=True
    )
    assert rt(as_set) == as_frozen


@remotable
@dataclass(frozen=True)
class DictOrAny[T]:  # not A: this module has a class A, which the hint would name
    v: T | dict[str, tuple[int, ...]]


@remotable
@dataclass(frozen=True)
class TwoDicts:
    v: dict[str, tuple[int, int]] | dict[str, list[int]]


def test_a_dict_in_a_union_that_names_no_single_dict_keeps_its_lists():
    assert rt(DictOrAny[Any]({"a": [1, 2]})) == DictOrAny[Any]({"a": [1, 2]})
    assert rt(TwoDicts({"a": [1, 2]})) == TwoDicts({"a": [1, 2]})


@remotable
@dataclass(frozen=True)
class TupleOrSet:
    v: tuple[int, ...] | frozenset[int]


def test_an_untagged_list_from_an_older_node_under_several_collections_is_the_first():
    # an older node sent a tuple under this union as a plain list
    decoded = Serialization.decode({"$type": "TupleOrSet", "v": [1, 2]}, _never)
    assert decoded == TupleOrSet((1, 2))


def test_a_non_init_field_from_an_older_node_is_ignored():
    # an older node encoded the field the decoded instance computes
    decoded = Serialization.decode({"$type": "Derived", "n": 3, "double": 6}, _never)
    assert decoded == Derived(3)
