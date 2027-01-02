// The page's own functions in src/ohra/ext/cluster_view.html, run by tests/test_cluster_view.py.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const html = readFileSync(new URL("../src/ohra/ext/cluster_view.html", import.meta.url), "utf8");
const pure = html.split("<script>")[1].split("// --- page ---")[0];
const { arrange, diff, dotUnit, hollow, homes, moves, parts } = new Function(
  `${pure}; return { arrange, diff, dotUnit, hollow, homes, moves, parts };`,
)();

// how many entities a dot stands for: a bounded number of dots, however many entities
assert.deepEqual([0, 800, 801, 8000, 8001].map(dotUnit), [1, 1, 10, 10, 20]);
for (const n of [1e5, 1e6, 123456789]) assert.ok(n / dotUnit(n) <= 800 && n / dotUnit(n) > 300);

// each shard's home. A shard no node has is being moved: it keeps its last home for 30 s from when it
// was first missing, however long the counts were unknown before that
const first = homes({}, { A: { 1: 5, 2: 1 }, B: { 3: 0 } }, 1000);
assert.deepEqual(first, { 1: { node: "A", n: 5 }, 2: { node: "A", n: 1 }, 3: { node: "B", n: 0 } });
const during = homes(first, { A: { 2: 1 }, B: { 3: 0 } }, 99000);
assert.deepEqual(during[1], { node: "A", n: 5, missing: 99000 });
const still = homes(during, { A: { 2: 1 }, B: { 3: 0 } }, 128000);
assert.deepEqual(still[1], { node: "A", n: 5, missing: 99000 });
assert.equal(homes(still, { A: { 2: 1 }, B: { 3: 0 } }, 129000)[1], undefined);

// a moved shard's entities are hollow on its new node until they run again, for 30 s at most
const after = homes(during, { A: { 2: 1 }, B: { 1: 2, 3: 0 } }, 3000);
const empty = hollow({}, during, after, 3000);
assert.deepEqual(empty, { 1: { n: 5, until: 33000 } });
const later = homes(after, { A: { 2: 1 }, B: { 1: 4, 3: 0 } }, 4000);
assert.deepEqual(hollow(empty, after, later, 4000), empty); // one is still missing
const full = homes(after, { A: { 2: 1 }, B: { 1: 5, 3: 0 } }, 4000);
assert.deepEqual(hollow(empty, after, full, 4000), {});
assert.deepEqual(hollow(empty, after, later, 33000), {});
assert.deepEqual(hollow({}, first, first, 1000), {});

// what changed between two answers
const state = (members, more = {}) => ({
  members: members.map(([node, status]) => ({ node, status })), unreachable: [], leader: "A", ...more,
});
const one = state([["A", "Up"], ["B", "Up"]]);
assert.deepEqual(diff(one, one, first, first), []);
assert.deepEqual(diff(one, one, during, after), [{ kind: "moved", node: "B", count: 5 }]);
assert.deepEqual(diff(one, state([["A", "Up"], ["B", "Up"], ["C", "Joining"]]), {}, {}), [{ kind: "joined", node: "C" }]);
assert.deepEqual(diff(state([["A", "Up"], ["C", "Joining"]]), state([["A", "Up"], ["C", "Up"]]), {}, {}), [{ kind: "up", node: "C" }]);
assert.deepEqual(diff(state([["A", "Up"]]), state([["A", "Up"], ["C", "Up"]]), {}, {}), [{ kind: "up", node: "C" }]); // between two polls
assert.deepEqual(diff(one, state([["A", "Up"], ["B", "Leaving"]]), {}, {}), [{ kind: "leaving", node: "B" }]);
const cut = state([["A", "Up"], ["B", "Up"]], { unreachable: [{ node: "B", observedBy: ["A"] }] });
assert.deepEqual(diff(one, cut, {}, {}), [{ kind: "unreachable", node: "B" }]);
assert.deepEqual(diff(cut, one, {}, {}), [{ kind: "reachable", node: "B" }]);
// a node removed with shards on it took their entities with it; one that left gracefully had none
assert.deepEqual(diff(cut, state([["A", "Up"]]), first, first), [{ kind: "removed", node: "B", count: 0 }]);
assert.deepEqual(diff(cut, state([["A", "Up"]]), after, after), [{ kind: "removed", node: "B", count: 2 }]);
assert.deepEqual(diff(one, { ...one, leader: "B" }, {}, {}), [{ kind: "leader", node: "B" }]);

// a crash whose counts were unknown for 35 s: the log still says what stopped, and then what moved
const seen = homes({}, { A: { 1: 4 }, B: { 2: 7 } }, 0);
const gone = homes(seen, { A: { 1: 4 } }, 35000);
assert.deepEqual(diff(cut, state([["A", "Up"]]), seen, gone), [{ kind: "removed", node: "B", count: 7 }]);
const again = homes(gone, { A: { 1: 4, 2: 1 } }, 40000);
assert.deepEqual([...moves(gone, again)], [["A", 7]]);
assert.deepEqual(hollow({}, gone, again, 40000), { 2: { n: 7, until: 70000 } });

// the dots: a shard's dots stay where it was while no node has it, then go where it went
const nodes = (dots) => [...dots.values()].reduce((c, d) => ({ ...c, [d.node]: (c[d.node] ?? 0) + 1 }), {});
for (const [unit, n] of [[1, 20], [50, 1000]]) {
  const was = homes({}, { A: { 1: n, 2: n }, B: { 3: n } }, 0);
  const between = homes(was, { A: { 2: n }, B: { 3: n } }, 1000);
  const moved = homes(between, { A: { 2: n }, B: { 3: n, 1: 0 } }, 2000);
  const one = arrange(new Map(), was, {}, unit, new Map());
  assert.deepEqual(nodes(one), { A: 40, B: 20 });
  const two = arrange(one, between, {}, unit, moves(was, between));
  assert.deepEqual([...two.keys()].sort(), [...one.keys()].sort());
  assert.deepEqual(nodes(two), { A: 40, B: 20 });
  assert.equal([...two.values()].filter((d) => d.hollow).length, 20);
  const three = arrange(two, moved, hollow({}, between, moved, 2000), unit, moves(between, moved));
  assert.deepEqual(nodes(three), { A: 20, B: 40 });
  assert.equal([...three].filter(([k, d]) => two.has(k) && two.get(k).node !== d.node).length, 20, `unit ${unit}`);
  // entities that come and go by themselves do not travel
  const churn = arrange(one, homes(was, { A: { 1: n, 2: 0 }, B: { 3: 2 * n } }, 1000), {}, unit, new Map());
  assert.ok([...churn].every(([k, d]) => !one.has(k) || one.get(k).node === d.node));
}

// a pod's name is known by its end, a host's only by the whole of it
assert.deepEqual(parts("shop-7d9f6c9b8-xk2p4", true), ["shop-7d9f6c9b8-", "xk2p4"]);
assert.deepEqual(parts("shop", true), ["", "shop"]);
assert.deepEqual(parts("web-1.example.com:2551", false), ["", "web-1.example.com:2551"]);
