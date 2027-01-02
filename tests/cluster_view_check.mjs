// The page's own functions in src/ohra/ext/cluster_view.html, run by tests/test_cluster_view.py.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const html = readFileSync(new URL("../src/ohra/ext/cluster_view.html", import.meta.url), "utf8");
const pure = html.split("<script>")[1].split("// --- page ---")[0];
const { dotUnit, homes, hollow, diff } = new Function(`${pure}; return { dotUnit, homes, hollow, diff };`)();

// how many entities a dot stands for: a bounded number of dots, however many entities
assert.deepEqual([0, 800, 801, 8000, 8001].map(dotUnit), [1, 1, 10, 10, 20]);
for (const n of [1e5, 1e6, 123456789]) assert.ok(n / dotUnit(n) <= 800 && n / dotUnit(n) > 300);

const at = (node, n, time) => ({ node, n, at: time });

// each shard's home, and for 30 s the last one of a shard that no node has: it is being moved
const first = homes({}, { A: { 1: 5, 2: 1 }, B: { 3: 0 } }, 1000);
assert.deepEqual(first, { 1: at("A", 5, 1000), 2: at("A", 1, 1000), 3: at("B", 0, 1000) });
const during = homes(first, { A: { 2: 1 }, B: { 3: 0 } }, 2000);
assert.deepEqual(during[1], at("A", 5, 1000));
assert.equal(homes(first, { A: { 2: 1 }, B: { 3: 0 } }, 31000)[1], undefined);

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
